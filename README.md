# `fragment-simple-api`

High-throughput, single-binary Rust REST API for automating **Fragment.com** purchases (**Telegram Stars**, **Telegram Premium**, **Telegram Ads top-ups**, **Fragment NFT Gifts**) and **native Telegram Star Gifts** over native TON ADNL liteservers.

## Features

- **Zero external TON RPC keys:** Connects directly to TON mainnet or custom ADNL liteservers via `ton` (`lite-client`).
- **Browser TLS/HTTP2 emulation:** Uses `wreq` (`Emulation::Chrome137`), optional per-session `http`/`socks5h` proxies, sliding cookie persistence, and automatic TON Connect `ton_proof` wallet binding.
- **Native MTProto & Star Gifts:** Supports direct `[[sessions]]` Telegram MTProto credentials for automatic Fragment cookie re-auth and native Star Gift delivery with automatic Fragment Stars top-up when balance is short.
- **Fund-safety invariants:** Write-ahead `boc_hash` + `(wallet_address, seqno)` crash recovery, `valid_until = now + 60s`, pre-sign quote refresh, atomic `reserve_ton` guard, V4R2 4-message micro-batching, and non-bounceable liquidity sweeps.
- **Zero-downtime `SIGHUP` hot-reload:** Validates updated `config.toml` before swapping `ArcSwap<RuntimeConfig>`, keeping the active config intact if invalid.

## Configuration (`config.toml`)

Copy [`config.example.toml`](./config.example.toml) to `config.toml` (or set `CONFIG_PATH=/path/to/config.toml`):

```bash
cp config.example.toml config.toml
```

Key sections:
- `[server]`: `bind`, `secret` (checked in constant time via `X-API-Key` or `Authorization: Bearer`), `routing` (`priority` or `round_robin`), `db_path`, `default_anonymous` (`true` by default; hides sender name on all Fragment and Telegram orders unless overridden).
- `[ton]`: `use_default_mainnet = true` and optional `[[ton.liteservers]]`.
- `[queue]` & `[pooling]`: `allow_pending_on_low_balance`, `pending_ttl_sec`, `balance_poll_ms`, `batch_wait_ms`, `max_orders_per_plan`, `min_sweep_ton`, `sweep_gas_buffer_ton`.
- `[alerts]`: Telegram BotFather alerts with `level` (`debug|info|warn|error`) and `cooldown_sec`.
- `[[sessions]]` & `[[wallets]]`: Fragment session cookies (`stel_ssid`, `stel_token`, `stel_dt`), direct Telegram MTProto fields (`api_id`, `api_hash`, `session_file`, `phone`, `mtproto_reauth`), `bound_wallet`, and 24-word V4R2 mnemonics with `reserve_ton`.

## Build & `SIGHUP` Hot-Reload

```bash
# Default build (includes MTProto auto-reauth & native Telegram Star Gifts)
cargo build --release

# Lean build without MTProto dependencies
cargo build --release --no-default-features

CONFIG_PATH=/etc/fragment-simple-api/config.toml ./target/release/fragment-simple-api
```

Reload `config.toml` without dropping in-flight transactions:

```bash
kill -HUP $(pidof fragment-simple-api)
```

## `systemd` Service Installation

```ini
# /etc/systemd/system/fragment-simple-api.service
[Unit]
Description=Fragment Simple API
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=fragment
Group=fragment
WorkingDirectory=/opt/fragment-simple-api
Environment=CONFIG_PATH=/etc/fragment-simple-api/config.toml
Environment=RUST_LOG=info
ExecStart=/usr/local/bin/fragment-simple-api
ExecReload=/bin/kill -HUP $MAINPID
Restart=always
RestartSec=3

[Install]
WantedBy=multi-user.target
```

Enable and manage:

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now fragment-simple-api
sudo systemctl reload fragment-simple-api
```

## Docker (GHCR)

Multi-arch images (`linux/amd64`, `linux/arm64`) are published to GitHub Container Registry:

```bash
mkdir -p data
cp config.example.toml data/config.toml
# Edit data/config.toml (set db_path = "/data/fragment-simple-api.db")

docker run -d --name fragment-simple-api \
  -p 8080:8080 \
  -v "$(pwd)/data:/data" \
  ghcr.io/padidnet/fragment-simple-api:latest
```

Reload configuration with `docker kill -s HUP fragment-simple-api`.

## REST API Usage Examples

```bash
API="http://127.0.0.1:8080"
KEY="sk_live_change_me"

# Health (unauthenticated)
curl -s "$API/health"

# Wallet balances
curl -s -H "X-API-Key: $KEY" "$API/api/balance"

# Search recipient
curl -s -X POST "$API/api/search" \
  -H "Authorization: Bearer $KEY" \
  -H "Content-Type: application/json" \
  -d '{"product_type":"stars","query":"durov","quantity":"100"}'

# Quote price
curl -s -H "X-API-Key: $KEY" \
  "$API/api/prices?product_type=stars&quantity=100"

# Purchase Stars (idempotent)
curl -s -X POST "$API/api/purchase" \
  -H "X-API-Key: $KEY" \
  -H "Content-Type: application/json" \
  -d '{
    "product_type": "stars",
    "recipient": "durov",
    "quantity": "100",
    "hide_name": true,
    "idempotency_key": "order-10001"
  }'

# Purchase Fragment NFT Gift (2-step: payout buy -> bound_wallet TEP-62 transfer)
curl -s -X POST "$API/api/purchase" \
  -H "X-API-Key: $KEY" \
  -H "Content-Type: application/json" \
  -d '{
    "product_type": "gift",
    "recipient": "durov",
    "gift_name": "chillflame-315013"
  }'

# Purchase native Telegram Star Gift (uses account Stars; auto-tops-up via Fragment if short)
curl -s -X POST "$API/api/purchase" \
  -H "X-API-Key: $KEY" \
  -H "Content-Type: application/json" \
  -d '{
    "product_type": "telegram_gift",
    "recipient": "durov",
    "gift_name": "5170145012310081615"
  }'

# Order status, history & cancel
curl -s -H "X-API-Key: $KEY" "$API/api/purchase/history?limit=50&offset=0"
curl -s -H "X-API-Key: $KEY" "$API/api/purchase/by-idempotency-key/order-10001"
curl -s -X POST -H "X-API-Key: $KEY" "$API/api/purchase/by-idempotency-key/order-10001/cancel"
```

## License

MIT - see [LICENSE](./LICENSE).
