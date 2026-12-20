# F&O Desk

Minimalist, single-screen manual NSE F&O option-selling workstation powered exclusively by **Zerodha Kite Connect** (REST + live WebSocket).

> **Manual Execution Only:** This tool never auto-places or auto-closes orders. Every live SELL or CLOSE order requires explicit user confirmation.

## Key Features

- **Two-Pane Gap Screener (All NSE F&O Stocks):** Automatically loads the full NSE F&O equity universe from Kite's official instrument master (`NFO` + `NSE`) and splits live gap movers into:
  - **Opened up — Sell Put** (`gap >= +2%` default mandate)
  - **Opened down — Sell Call** (`gap <= -2%` default mandate)
  - Filter toggle between **`2%+`** mandate hits and **`All F&O`**.
- **Interactive ATM ±10 Strike Grid:** Two-column ladder (`ATM..ATM+10` and `ATM..ATM-10`) with live Kite option quotes, credit/lot, breakeven, single-strike click selection, and multi-strike checkboxes for manual basket orders.
- **Days-to-Expiry (DTE) Rules:** Collapsible single-line rules ribbon for configuring separate opening-gap thresholds, default Call/Put offsets (`-10..+10`), grid range, Stop Loss %, Target %, and expiry rollover.
- **Strict Kite-Only Live Data:** Streams live ticks over `wss://ws.kite.trade/` with batch `/quote` equity and option polling — zero third-party/delayed scrapers.
- **Safety Guards:**
  - Localhost-only `Host`/`Origin` middleware and per-boot `X-Desk-Token` CSRF guard.
  - Server-side `order_lock` preventing duplicate concurrent orders on double-clicks.
  - Limit orders require an explicit price `>= ₹0.05` and lot cap `1..=500`.
  - Contract validation against the synced NSE NFO master list.
  - 2-step inline **`Close` → `Confirm?`** for open positions and Kite order-status polling before marking any trade closed.
  - Exact `instrument_token` / `tradingsymbol` matching when syncing open Kite positions (avoids prefix collisions like `LT` vs `LTF`).
  - Secrets stay redacted from API responses and are never written to client HTML or `config/default_config.json` unless explicitly opted in.

## Daily Authentication (SEBI / Kite Connect)

Zerodha invalidates Kite Connect access tokens daily around **06:00 AM IST** and requires interactive login with password + 2FA/TOTP once per trading day.

- With `KITE_AUTO_OPEN_LOGIN=true` in `.env.live`, launching the app on a new trading day automatically redirects to the official Kite login page and returns straight to the desk after sign-in.
- Same-day restarts restore the cached session from `data/kite_session.json` automatically without prompting again.
- The app detects the 06:00 AM IST rollover even if left running overnight.

## Local Setup

1. Copy `.env.live.example` to `.env.live` and add your Zerodha Kite API credentials:
   ```env
   KITE_API_KEY=your_kite_api_key
   KITE_API_SECRET=your_kite_api_secret
   KITE_REDIRECT_URL=http://127.0.0.1:7878/kite/callback
   KITE_AUTO_OPEN_LOGIN=true
   ```
2. Set the Redirect URL in your Zerodha Kite Connect developer app to:
   ```text
   http://127.0.0.1:7878/kite/callback
   ```
3. Run tests and start the server:
   ```powershell
   node --check web/app.js
   cargo test
   cargo run --release -- --auto-login --port 7878
   ```
4. Open `http://127.0.0.1:7878/` (starts automatically unless `--no-browser` is passed).

## Building a Standalone Windows Portable Binary

Build a static-CRT Windows executable with no external runtime dependencies (no Rust, Python, Node, or VC++ Redistributable required on the target PC):

```powershell
$env:RUSTFLAGS = "-C target-feature=+crt-static"
cargo build --release --target-dir target-portable
```

The embedded web UI (`web/index.html`, `web/styles.css`, `web/app.js`) is compiled straight into `fno_gap_algo.exe`.

## Verification

- `node --check web/app.js` — JavaScript syntax check
- `cargo test` — unit tests covering Kite binary/JSON parsing, strike ladder math, DTE rollover, position sync collision safety, ledger persistence, secret redaction, and localhost origin checks
- `cargo build --release` — optimized production build

## Security Note

Never commit `.env.live`, `data/`, `config/default_config.json`, or packaged `dist/` zips containing credentials. All of these are excluded by `.gitignore`.

## Disclaimer

This software is a manual decision-support and order-entry interface for personal use with Zerodha Kite Connect. Options selling carries substantial risk of loss; verify all order details before confirming live orders.
