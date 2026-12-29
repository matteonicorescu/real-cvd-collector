"""Buying and selling counted from every trade (Alpaca SIP, regular hours) by hour AND price level, saved to a private R2 bucket.

The bucket says what to do, so nothing here names a stock:
  requests/<any>.json  {"symbol": "...", "from": "YYYY-MM-DD"}   one-off, deleted when done
  daily.json           {"symbols": [...], "from": "YYYY-MM-DD"}  kept up to date on every run
Result, per symbol:
  data/<symbol>/index.json.gz     {"step", "tiers", "days": {date: quoted 0/1}, "pending"}
  data/<symbol>/<YYYY-MM>.json.gz {date: {"q", "all", "n", "h": {hour: [level, cell, volume, net, ...]}, "big": [...]}}
  data/<symbol>/<YYYY-MM>.ext.json.gz  the same for pre-market (from 4:00) and after-hours (to 20:00); listed in the index
                                  under "ext". The overnight session (20:00-4:00) is not in this feed.
    level: price = (1 + STEP) ** level, the same grid every day, so days add up into a volume profile
    cell:  venue (0 exchange, 1 off) * 10 + place (0 at / beyond the bid or ask, 1 between) * 5 + dollar size 0-4
           20-24: no side (net always 0): the opening and closing auctions, and agreed blocks
    big:   every trade of BIG dollars or more: [second, price, shares, side, cell]
    all, n: every share and trade seen apart from the closing cross, to check a day against its candles
Prices and shares are as traded (a later split is for the reader to apply).
Newest days come first, judged by up / down ticks; a second pass redoes them against the bid and ask. A day is listed in
the index only after its figures are saved, so a stopped run repeats work and never skips it.
This runs in a public log, so it NEVER prints a symbol, a web address or an error message.

Env: APCA_API_KEY_ID, APCA_API_SECRET_KEY, and R2_ACCOUNT_ID, R2_ACCESS_KEY_ID, R2_SECRET_ACCESS_KEY, R2_BUCKET
(or STORE_DIR, a local folder, for testing)."""
import gzip, hashlib, hmac, json, math, os, pathlib, re, threading, time, urllib.error, urllib.parse, urllib.request
from xml.etree import ElementTree
from bisect import bisect_right
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

NY = ZoneInfo("America/New_York")
TIERS = [0, 100_000, 250_000, 500_000, 1_000_000]  # dollars a trade
STEP, BIG = 0.001, 1_000_000
NO_SIDE = set("ZUW4")       # out of sequence, averaged or derived prices: no side, and no true price either
                            # ("B" means averaged too, but only on tapes A and B; on C it is an ordinary print)
AGREED = set("P7V")         # blocks agreed elsewhere or priced at an earlier moment (contingent, closing price): volume, no side
AUCTION = set("O6")       # the opening and closing crosses: real volume at a price, bought by one as much as sold
COPIES = set("QM9")       # "official open / close" lines repeat the cross, so they are not volume
CHUNK, BUDGET = 5, float(os.environ.get("BUDGET_MIN", 290)) * 60
SYMBOL = re.compile(r"^[A-Z]{1,6}(\.[A-Z]{1,2})?$")
DATE = re.compile(r"^\d{4}-\d\d-\d\d$")


class Folder:
    def __init__(self, root): self.root = pathlib.Path(root)
    def keys(self, prefix):
        return sorted(str(p.relative_to(self.root)) for p in self.root.glob(prefix + "*") if p.is_file())
    def get(self, key):
        p = self.root / key
        return p.read_bytes() if p.exists() else None
    def put(self, key, body, zipped=False):
        p = self.root / key; p.parent.mkdir(parents=True, exist_ok=True); p.write_bytes(body)
    def delete(self, key): (self.root / key).unlink(missing_ok=True)


class R2:
    """the bucket over its S3 address, signed by hand (AWS SigV4) so the job needs nothing installed"""
    def __init__(self):
        e = os.environ
        self.host = f"{e['R2_ACCOUNT_ID']}.r2.cloudflarestorage.com"
        self.bucket, self.id, self.secret = e["R2_BUCKET"], e["R2_ACCESS_KEY_ID"], e["R2_SECRET_ACCESS_KEY"]

    def call(self, method, key="", query=None, body=b"", headers=None):
        now = datetime.now(timezone.utc)
        stamp, day = now.strftime("%Y%m%dT%H%M%SZ"), now.strftime("%Y%m%d")
        path = urllib.parse.quote(f"/{self.bucket}" + (f"/{key}" if key else ""), safe="/-_.~")
        q = "&".join(f"{urllib.parse.quote(k, safe='-_.~')}={urllib.parse.quote(v, safe='-_.~')}" for k, v in sorted((query or {}).items()))
        digest = hashlib.sha256(body).hexdigest()
        signed = {"host": self.host, "x-amz-content-sha256": digest, "x-amz-date": stamp}
        names = ";".join(signed)
        request = "\n".join([method, path, q, "".join(f"{k}:{v}\n" for k, v in signed.items()), names, digest])
        scope = f"{day}/auto/s3/aws4_request"
        k = f"AWS4{self.secret}".encode()
        for part in (day, "auto", "s3", "aws4_request"): k = hmac.new(k, part.encode(), hashlib.sha256).digest()
        sig = hmac.new(k, "\n".join(["AWS4-HMAC-SHA256", stamp, scope, hashlib.sha256(request.encode()).hexdigest()]).encode(), hashlib.sha256).hexdigest()
        send = {**signed, **(headers or {}), "Authorization": f"AWS4-HMAC-SHA256 Credential={self.id}/{scope}, SignedHeaders={names}, Signature={sig}"}
        url = f"https://{self.host}{path}" + (f"?{q}" if q else "")
        for attempt in range(4):
            try:
                with urllib.request.urlopen(urllib.request.Request(url, data=body if method == "PUT" else None, headers=send, method=method), timeout=60) as r:
                    return r.read()
            except urllib.error.HTTPError as e:
                if e.code == 404 and method == "GET": return None
                if e.code < 500 or attempt == 3: raise
            except Exception:
                if attempt == 3: raise
            time.sleep(3)

    def keys(self, prefix):
        out, more = [], {}
        while True:
            x = ElementTree.fromstring(self.call("GET", query={"list-type": "2", "prefix": prefix, **more}))
            ns_ = x.tag.split("}")[0] + "}" if x.tag.startswith("{") else ""
            out += [c.findtext(f"{ns_}Key") for c in x.findall(f"{ns_}Contents")]
            token = x.findtext(f"{ns_}NextContinuationToken")
            if not token: return sorted(out)
            more = {"continuation-token": token}
    def get(self, key): return self.call("GET", key)
    def put(self, key, body, zipped=False):
        self.call("PUT", key, body=body, headers={"Content-Type": "application/json", **({"Content-Encoding": "gzip"} if zipped else {})})
    def delete(self, key): self.call("DELETE", key)


lock, last_call = threading.Lock(), [0.0]

def api(url):
    head = {"APCA-API-KEY-ID": os.environ["APCA_API_KEY_ID"], "APCA-API-SECRET-KEY": os.environ["APCA_API_SECRET_KEY"]}
    for _ in range(6):
        with lock:  # 150 a minute, leaving room under the free plan's 200 for the app's own charts
            wait = last_call[0] + 0.4 - time.time()
            if wait > 0: time.sleep(wait)
            last_call[0] = time.time()
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=head), timeout=60) as r: return json.load(r)
        except urllib.error.HTTPError as e:
            if e.code != 429 and e.code < 500: break
            time.sleep(20)
        except Exception:
            time.sleep(5)
    raise IOError("data request failed")

def pages(sym, kind, **q):
    q |= {"limit": 10000, "feed": "sip"}
    while True:
        j = api(f"https://data.alpaca.markets/v2/stocks/{urllib.parse.quote(sym)}/{kind}?{urllib.parse.urlencode(q)}")
        yield from j.get(kind) or []
        if not j.get("next_page_token"): return
        q["page_token"] = j["next_page_token"]


_seconds = {}
def ns(t):
    """RFC 3339 with up to nine decimals -> nanoseconds since 1970"""
    head = t[:19]
    b = _seconds.get(head)
    if b is None: b = _seconds[head] = int(datetime.fromisoformat(head).replace(tzinfo=timezone.utc).timestamp())
    frac = t[20:-1] if t[19] == "." else ""
    return b * 1_000_000_000 + (int(frac.ljust(9, "0")) if frac else 0)

def count(trades, quotes=None, closed=None):
    """One day: (hour -> {(level, cell): [volume, bought minus sold]}, big trades, all shares, all trades).
    `quotes` None: sides come from up / down ticks, and everything counts as "at / beyond". `closed`: 16:00 in seconds."""
    hours, big, shares, n = {}, [], 0, 0
    quotes = iter(quotes or ())
    nxt = next(quotes, None)
    bid = ask = None
    last, way, per = None, 0, math.log1p(STEP)
    for tr in trades:
        t = ns(tr["t"])
        while nxt is not None and ns(nxt["t"]) < t:
            if nxt["bp"] > 0 and nxt["ap"] >= nxt["bp"]: bid, ask = nxt["bp"], nxt["ap"]  # a crossed quote is skipped
            nxt = next(quotes, None)
        size, price = tr["s"], tr["p"]
        codes = set(tr.get("c") or [])
        if COPIES & codes: continue
        sec = t // 1_000_000_000
        if closed and sec >= closed and "6" not in codes: continue  # after the close only the closing cross belongs to the day
        if "6" not in codes: shares += size; n += 1
        if price <= 0 or NO_SIDE & codes or ("B" in codes and tr.get("z") in ("A", "B")): continue
        tier = bisect_right(TIERS, price * size) - 1
        if (AUCTION | AGREED) & codes:
            side, cell = 0, 20 + tier
        else:
            if last is not None and price != last: way = 1 if price > last else -1
            last = price
            side, between = way, 0
            if bid is not None:
                mid = (bid + ask) / 2
                if abs(price - mid) > 1e-9: side = 1 if price > mid else -1
                between = int(bid + 1e-9 < price < ask - 1e-9)
            cell = (tr.get("x") == "D") * 10 + between * 5 + tier
        start = (min(sec, closed - 1 if closed else sec) - 1800) // 3600 * 3600 + 1800  # hours start at :30, like the chart's
        row = hours.get(start)
        if row is None: row = hours[start] = {}
        key = (math.floor(math.log(price) / per), cell)
        at = row.get(key)
        if at is None: at = row[key] = [0, 0]
        at[0] += size
        at[1] += side * size
        if price * size >= BIG: big.append([sec, price, size, side, cell])
    return hours, big, shares, n

def packed(day, quoted):
    hours, big, shares, n = day
    return {"q": int(quoted), "all": shares, "n": n, "big": big,
            "h": {str(h): [v for (level, cell), (vol, net) in sorted(hours[h].items()) for v in (level, cell, vol, net)] for h in sorted(hours)}}

_closes = {}

def close_of(date):
    """(hour, minute) the exchange closed that day: 13:00 on half days"""
    if date not in _closes:
        q = urllib.parse.urlencode({"start": f"{date[:4]}-01-01", "end": f"{date[:4]}-12-31"})
        try: rows = api(f"https://paper-api.alpaca.markets/v2/calendar?{q}")
        except IOError: rows = api(f"https://api.alpaca.markets/v2/calendar?{q}")  # live keys use this address
        _closes.update({r["date"]: tuple(map(int, r["close"].split(":"))) for r in rows})
    return _closes[date]

def session(date):
    d = datetime.fromisoformat(date).replace(tzinfo=NY)
    z = lambda h, m: d.replace(hour=h, minute=m).astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    h, m = close_of(date)
    return z(9, 29), z(9, 30), z(h, m), z(h, m + 10)

def extended(sym, date, quoted):
    """pre-market and after-hours together; the closing cross stays with the regular day. A quiet stock may have none."""
    d = datetime.fromisoformat(date).replace(tzinfo=NY)
    z = lambda h, m: d.replace(hour=h, minute=m).astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    close = close_of(date)
    hours, big, shares, n = {}, [], 0, 0
    for first, start, end in (((3, 59), (4, 0), (9, 30)), (close, close, (20, 0))):
        quotes = pages(sym, "quotes", start=z(*first), end=z(*end)) if quoted else None
        edge = z(*end)[:19]  # the end is asked for inclusively: a trade on the dot belongs to the next part
        trades = (t for t in pages(sym, "trades", start=z(*start), end=z(*end))
                  if "6" not in (t.get("c") or []) and t["t"][:19] < edge)
        h, b, sh, k = count(trades, quotes)
        hours.update(h); big += b; shares += sh; n += k
    return hours, big, shares, n

def one_day(sym, date, quoted):
    early, opened, closed, late = session(date)
    quotes = pages(sym, "quotes", start=early, end=closed) if quoted else None
    at_close = int(datetime.fromisoformat(closed.replace("Z", "+00:00")).timestamp())
    day = count(pages(sym, "trades", start=opened, end=late), quotes, at_close)  # the closing cross prints just after 16:00
    if not day[0]: raise IOError("an empty day")  # the stock has a daily candle, so trades are missing: ask again later
    return day

def trading_days(sym, start):
    now = datetime.now(NY)
    done_today = now.date() if (now.hour, now.minute) >= (16, 20) else now.date() - timedelta(days=1)
    bars = pages(sym, "bars", timeframe="1Day", start=start, end=(now - timedelta(minutes=20)).astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"))
    return [d for d in (b["t"][:10] for b in bars) if start <= d <= done_today.isoformat()]


def read(store, key):
    raw = store.get(key)  # None only when it isn't there; a failed read raises, so nothing gets written over
    if raw is None: return None
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

def write(store, key, doc):
    store.put(key, gzip.compress(json.dumps(doc, separators=(",", ":")).encode(), 6), zipped=True)

def load(store, sym):
    return read(store, f"data/{sym}/index.json.gz") or {"v": 2, "step": STEP, "big": BIG, "tiers": TIERS, "days": {}}

def save(store, sym, index, got, left, ext=False):
    """the month files first, the index last: a day is listed only once its figures are in"""
    for month in sorted({d[:7] for d in got}):
        key = f"data/{sym}/{month}{'.ext' if ext else ''}.json.gz"
        doc = read(store, key) or {}
        doc.update({d: v for d, v in got.items() if d[:7] == month})
        write(store, key, doc)
    index.setdefault("ext" if ext else "days", {}).update({d: v["q"] for d, v in got.items()})
    index["pending"] = left
    write(store, f"data/{sym}/index.json.gz", index)

def jobs(store):
    """(request key or None, symbol, first day) — one-offs first, then the daily list, then its older history"""
    out = []
    def add(key, sym, start):
        if isinstance(sym, str) and SYMBOL.match(sym) and isinstance(start, str) and DATE.match(start): out.append((key, sym, start))
    for key in store.keys("requests/"):
        before = len(out)
        try:
            r = json.loads(store.get(key))
            add(key, r.get("symbol"), r.get("from"))
        except Exception:
            pass
        if len(out) == before:  # unreadable, or not a symbol and a date: it would be refused for ever
            store.delete(key)
            print("a bad request was removed", flush=True)
    raw = store.get("daily.json")
    if raw:
        d = json.loads(raw)
        for sym in d.get("symbols", []):
            add(None, sym, d.get("from"))
            if d.get("then"): add(None, sym, d.get("then"))  # older history, attached once everything from "from" is in
    return out

def run(store):
    t0, days_of, broken, done = time.time(), {}, set(), 0
    docs, retries = {}, 0  # only this job writes the indexes, so each is read once: reads are billed by the call
    while time.time() - t0 < BUDGET:
        queue = list(enumerate(jobs(store)))  # read afresh each time, so a new request jumps the line
        pick = None
        firsts = sorted({start for _, (key, _, start) in queue if not key}, reverse=True)  # the recent range, then "then"
        # asked for by hand, then the daily list range by range; within each, market hours before the hours around them,
        # and ticks first, then again with quotes
        for asked, first in [(True, None)] + [(False, f) for f in firsts]:
            for ext, quoted in ((False, False), (False, True), (True, False), (True, True)):
                for n, (key, sym, start) in queue:
                    if bool(key) != asked or (not asked and start != first) or (sym, quoted, ext) in broken: continue
                    try:
                        if (sym, start) not in days_of: days_of[sym, start] = trading_days(sym, start)
                        if sym not in docs: docs[sym] = load(store, sym)
                        doc = docs[sym]
                    except Exception as e:
                        broken |= {(sym, q, x) for q in (False, True) for x in (False, True)}
                        print(f"item {n}: could not start ({type(e).__name__})", flush=True); continue
                    table = doc.get("ext", {}) if ext else doc["days"]
                    todo = [d for d in reversed(days_of[sym, start]) if d not in table or (quoted and not table[d])]
                    if not todo:
                        if ext and quoted and key and all(doc["days"].get(d) for d in days_of[sym, start]): store.delete(key)
                        continue
                    # newest first across all of them: whichever is missing the most recent day goes next
                    if pick is None or todo[0] > pick[5][0]: pick = (n, sym, quoted, ext, doc, todo[:CHUNK], len(todo))
                if pick: break
            if pick: break
        if not pick:
            if not broken or retries >= 2: break
            retries += 1; broken.clear(); time.sleep(60)  # go back for whatever failed
            continue
        n, sym, quoted, ext, doc, chunk, left = pick
        def get(date):
            try: return date, (extended if ext else one_day)(sym, date, quoted)
            except Exception as e:
                print(f"item {n}: a day failed ({type(e).__name__})", flush=True); return date, None
        with ThreadPoolExecutor(len(chunk)) as ex: got = {d: packed(day, quoted) for d, day in ex.map(get, chunk) if day is not None}
        try:
            if got: save(store, sym, doc, got, left - len(got), ext)
        except Exception as e:
            docs.pop(sym, None)  # read it again: what is in the bucket is what counts
            broken.add((sym, quoted, ext))
            print(f"item {n}: could not save ({type(e).__name__})", flush=True); continue
        done += len(got)
        if len(got) < len(chunk): broken.add((sym, quoted, ext))  # try again next run rather than loop on it
        print(f"item {n}: {len(got)} days {'with quotes' if quoted else 'by ticks'}{' (outside market hours)' if ext else ''}, {left - len(got)} left", flush=True)
    print(f"done: {done} days in {(time.time() - t0) / 60:.0f} min", flush=True)
    if time.time() - t0 >= BUDGET and os.environ.get("GITHUB_OUTPUT"):  # out of time, not out of work: ask to be run again
        with open(os.environ["GITHUB_OUTPUT"], "a") as f: f.write("more=1\n")


if __name__ == "__main__":
    try:
        run(Folder(os.environ["STORE_DIR"]) if os.environ.get("STORE_DIR") else R2())
    except BaseException as e:  # a traceback could carry a symbol or an address into the public log
        print(f"stopped ({type(e).__name__})", flush=True)
        raise SystemExit(1)
