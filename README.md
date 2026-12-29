# Real CVD collector

Counts buying and selling from every trade, per hour, and saves it to a private bucket. See the top of `collect.py`.

This folder is the whole public repository: copy only it, as a new repository with no earlier history.
It must never hold a stock symbol, a key or any data.

## Setup

1. Cloudflare R2: a **private** bucket, and an API token with "Object Read & Write" limited to that bucket.
2. Repository secrets (Settings → Secrets and variables → Actions):
   `APCA_API_KEY_ID`, `APCA_API_SECRET_KEY`, `R2_ACCOUNT_ID`, `R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY`, `R2_BUCKET`
