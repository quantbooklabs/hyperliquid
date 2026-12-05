# Hyperliquid

Exchange connector for [Hyperliquid](https://hyperliquid.xyz) (perps). Streams market data and manages orders, positions and account equity for one or more accounts.

This service is a **client of a Quantbook server**: it dials the server's WebSocket (`/ws`), publishes
market data, order updates, positions and account equity, and executes the orders the server routes to it.
It does not listen on any port of its own. You need a reachable Quantbook server before it is useful.

## Requirements

- A running Quantbook server (default `ws://localhost:8080/ws`).
- Hyperliquid credentials (see [Credentials](#credentials)).
- At least one **route** on the Quantbook server whose `venue` equals this service's `name` (see [Routes](#routes)).
- Go 1.25+ if building from source.

## Build and run

```bash
go build -o hyperliquid .                       # from this directory
cp config.example.yml config.yml           # then edit
HL_PRIVATE_KEY=0x... ./hyperliquid -config ./config.yml
```

`-config` defaults to `services/hyperliquid/config.yml` relative to the working directory, so pass it explicitly
when running standalone. Logs go to stdout/stderr. The service reconnects to both the Quantbook server and
the venue with exponential backoff (`reconnect_base_ms` → `reconnect_max_ms`). Config is read once at
startup; restart to apply changes. If you run it under the Quantbook server's process supervisor instead,
start/stop it from the Services panel, logs go to `logs.txt`, and `auto_start: false` stops it being
restarted automatically when the server restarts.

## Configuration

Copy `config.example.yml` (every option is commented there). The fields you will actually touch:

| Field | Meaning |
|---|---|
| `name` | Service identity; also the default `venue`. Must match your routes' `venue`. |
| `hl_ws_url`, `hl_rest_url` | Testnet by default. Mainnet: `wss://api.hyperliquid.xyz/ws`, `https://api.hyperliquid.xyz`. |
| `symbols` | List of `{coin, symbol}`: Hyperliquid coin (`BTC`) → Quantbook symbol (`BTC-USDC`). |
| `slippage_pct` | Slippage cap for market orders, in percent (default `3.0`). |
| `quantbook_ws_url`, `quantbook_api_key` | Where to reach the Quantbook server and how to authenticate. |
| `account_address`, `private_key_hex` | Single-account credentials. |
| `accounts` | Multi-account list (`account_id`, `account_address`, `private_key_hex`); overrides the single-account fields. |
| `account_ttl_seconds` | Optional. Overrides how long this service's durable account snapshots are kept; unset uses the Quantbook server's `account_ttl_seconds` (30 days by default). |

### Credentials

- **`account_address`** is the Hyperliquid account that holds the funds (main account or vault).
- **`private_key_hex`** signs orders. Use an **API/agent wallet** key authorised on that account, not your main wallet key.
- Run several accounts with `accounts:` (give each an `account_id`) and point each route's `account_id` at one of them.

Never commit a config containing a real private key. Prefer the `HL_PRIVATE_KEY` environment variable, which always
overrides `private_key_hex` (single-account setups only), and `QUANTBOOK_API_KEY` for the server API key.

### Authenticating to the Quantbook server

If the server has a master password set, the WebSocket dial and the route lookup need an API key: generate one in
the server's Explorer → **API Keys** panel and set `quantbook_api_key` (or `QUANTBOOK_API_KEY`). Without it you
will see `websocket: bad handshake` (HTTP 401) in the logs.

## Routes

A route binds a symbol to this venue (and, optionally, an account) on the Quantbook server. At startup the
service fetches `GET <server>/routes` and keeps only routes with `venue == name`; it also watches
`changes.<venue>.>` for live route changes. **With no matching route, the service connects but trades nothing.**

```bash
curl -X POST http://localhost:8080/routes -H 'Content-Type: application/json' -d '{
  "route_id": "hyperliquid-1",
  "venue": "hyperliquid",
  "symbol": "BTC-USDC",
  "tick_size": 1,
  "book_depth": 20,
  "topics": {"market": "market.hyperliquid.BTC-USDC", "order": "order.hyperliquid.hyperliquid-1.BTC-USDC"}
}'
```

`account_id` must match an `account_id` in the `accounts:` list when you run several accounts; leave it empty
for the single-account shorthand. Optional route fields: `maker_fee_percent` / `taker_fee_percent` (used for fee
estimates), `size_decimals`, and order-entry defaults for the terminal UI.

## What it publishes and consumes

| Direction | Topic | Content |
|---|---|---|
| publishes | `market.hyperliquid.<symbol>` | `ticker` and `snapshot` (order book) envelopes |
| publishes | `order.hyperliquid.<route_id>.<symbol>.<status>` | order lifecycle: `relaying`, `open`, `partial`, `filled`, `cancelled`, `exception` |
| publishes | `position.hyperliquid.<route_id>.<symbol>` | live position: size, entry, mark, liquidation price, uPnL, funding, fees |
| publishes | `account.hyperliquid.<account_id>` | equity, balance, margin used, available balance, open positions |
| publishes | `changes.service.hyperliquid.venue_status` | `connected` / `reconnecting` for the venue socket |
| consumes | `order.hyperliquid.>` | order requests; the topic suffix selects the action: none = place, `.cancel`, `.reprice`, `.resize`, `.sync` |
| consumes | `expiry.hyperliquid.>` | TTL-expiry notices; the order is cancelled on the venue |
| consumes | `changes.hyperliquid.>` | live route add/update/delete |

Orders carry `order_id`, `symbol`, `side` (`buy`/`sell`), `qty`, optional `price` (omit for market),
`reduce_only`, `post_only`. Market orders use `slippage_pct` as a protective cap.

On startup the service **reconciles** its believed-open orders against the venue's actual open orders, so a
restart does not lose track of resting orders.

## Troubleshooting

| Symptom | Likely cause |
|---|---|
| `websocket: bad handshake` | Server has auth on and `quantbook_api_key` is missing/revoked. |
| Connected but no market data | No route with `venue: hyperliquid` for the configured symbol, or the symbol mapping in `symbols`/`markets` is wrong. |
| Orders rejected with `exception` | Check the `message` in the envelope and the logs: usually a signing/credential problem, size/price precision, or insufficient margin. |
| Positions/equity are zero | Wrong account address/index, or credentials belong to a different account than the one holding funds. |
