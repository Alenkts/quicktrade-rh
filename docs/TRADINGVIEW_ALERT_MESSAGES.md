# TradingView alert messages: SPY, QQQ, and IWM

This file covers the complete symbol/direction matrix for:

- Symbols: `SPY`, `QQQ`, `IWM`
- Directions: long call, long put
- Entry alerts to configure: **6**
- Close action/symbol pairs intentionally not configured: **6**

These messages are for QuickyTrade's authenticated TradingView webhook. They
request 0DTE selection and leave the listed-strike choice and final size under
the app's broker/risk controls.

## Before configuring the alerts

1. Replace `YOUR_SECRET` with the same high-entropy value of at least 32
   characters used for `QT_WEBHOOK_SECRET`. Do not commit the real secret to
   source control.
2. Use this webhook URL in every TradingView alert:
   `https://<your-ingress-host>/webhooks/tradingview`
3. Allow all three symbols on both sides of the application:

   ```bash
   export QT_ALLOWED_TICKERS='SPY,QQQ,IWM'
   export QT_TRADING_CLASS_ALLOWLIST='SPY,QQQ,IWM'
   ```

   Keep the Python core's `QT_ALLOWED_SYMBOLS` setting in sync. Confirm the
   exact IBKR trading classes returned for the intended option chains before
   widening the trading-class allowlist.
4. Set a narrow strategy allowlist:

   ```bash
   export QT_ALLOWED_STRATEGIES='quickytrade-0dte-alerts'
   ```
5. Keep `{{timenow}}` exactly as shown. TradingView replaces it with the
   alert's current fire time in zoned ISO-8601 form. Do not use `{{time}}`
   here: it represents the bar time and can be too old for the webhook's
   freshness window.
6. Set TradingView's alert frequency to **Once Per Bar Close**. The generated
   identifier has one-second timestamp precision, so the same symbol/direction
   must not emit multiple distinct events in the same second.
7. Configure and validate these in `capture_only` mode before using
   `paper_tws`. A `202 accepted` response proves durable capture only; it does
   not prove that an IBKR order was submitted or filled. Despite its name,
   `paper_tws` is trading-enabled and can target a live account when the core
   has been separately configured and explicitly unlocked for live trading.

## Configurable entry permutation matrix

| # | Symbol | Direction | Action | TradingView alert name |
|---:|:---:|:---:|:---|:---|
| 1 | SPY | Call | `OPEN_LONG_CALL` | `QT 0DTE - SPY - Open Long Call` |
| 2 | SPY | Put | `OPEN_LONG_PUT` | `QT 0DTE - SPY - Open Long Put` |
| 3 | QQQ | Call | `OPEN_LONG_CALL` | `QT 0DTE - QQQ - Open Long Call` |
| 4 | QQQ | Put | `OPEN_LONG_PUT` | `QT 0DTE - QQQ - Open Long Put` |
| 5 | IWM | Call | `OPEN_LONG_CALL` | `QT 0DTE - IWM - Open Long Call` |
| 6 | IWM | Put | `OPEN_LONG_PUT` | `QT 0DTE - IWM - Open Long Put` |

## 1. SPY open long call

TradingView alert name: `QT 0DTE - SPY - Open Long Call`

```json
{"auth_token":"YOUR_SECRET","schema_version":"1","alert_id":"quickytrade-0dte-SPY-C-{{timenow}}","sent_at":"{{timenow}}","strategy_id":"quickytrade-0dte-alerts","strategy_version":"2026.07.31","action":"OPEN_LONG_CALL","ticker":"SPY","target_dte":0,"strike_policy":{"type":"TARGET_RANGE"}}
```

## 2. SPY open long put

TradingView alert name: `QT 0DTE - SPY - Open Long Put`

```json
{"auth_token":"YOUR_SECRET","schema_version":"1","alert_id":"quickytrade-0dte-SPY-P-{{timenow}}","sent_at":"{{timenow}}","strategy_id":"quickytrade-0dte-alerts","strategy_version":"2026.07.31","action":"OPEN_LONG_PUT","ticker":"SPY","target_dte":0,"strike_policy":{"type":"TARGET_RANGE"}}
```

## 3. QQQ open long call

TradingView alert name: `QT 0DTE - QQQ - Open Long Call`

```json
{"auth_token":"YOUR_SECRET","schema_version":"1","alert_id":"quickytrade-0dte-QQQ-C-{{timenow}}","sent_at":"{{timenow}}","strategy_id":"quickytrade-0dte-alerts","strategy_version":"2026.07.31","action":"OPEN_LONG_CALL","ticker":"QQQ","target_dte":0,"strike_policy":{"type":"TARGET_RANGE"}}
```

## 4. QQQ open long put

TradingView alert name: `QT 0DTE - QQQ - Open Long Put`

```json
{"auth_token":"YOUR_SECRET","schema_version":"1","alert_id":"quickytrade-0dte-QQQ-P-{{timenow}}","sent_at":"{{timenow}}","strategy_id":"quickytrade-0dte-alerts","strategy_version":"2026.07.31","action":"OPEN_LONG_PUT","ticker":"QQQ","target_dte":0,"strike_policy":{"type":"TARGET_RANGE"}}
```

## 5. IWM open long call

TradingView alert name: `QT 0DTE - IWM - Open Long Call`

```json
{"auth_token":"YOUR_SECRET","schema_version":"1","alert_id":"quickytrade-0dte-IWM-C-{{timenow}}","sent_at":"{{timenow}}","strategy_id":"quickytrade-0dte-alerts","strategy_version":"2026.07.31","action":"OPEN_LONG_CALL","ticker":"IWM","target_dte":0,"strike_policy":{"type":"TARGET_RANGE"}}
```

## 6. IWM open long put

TradingView alert name: `QT 0DTE - IWM - Open Long Put`

```json
{"auth_token":"YOUR_SECRET","schema_version":"1","alert_id":"quickytrade-0dte-IWM-P-{{timenow}}","sent_at":"{{timenow}}","strategy_id":"quickytrade-0dte-alerts","strategy_version":"2026.07.31","action":"OPEN_LONG_PUT","ticker":"IWM","target_dte":0,"strike_policy":{"type":"TARGET_RANGE"}}
```

## Why close-alert permutations are not included

Do not configure a reusable TradingView close message with a static
`entry_alert_id` or `trade_ref`.

Every close must identify the exact app-owned entry and must remain bounded by
fresh IBKR position and working-exit evidence. A static reference would either
be rejected or target the wrong historical intent. The current operator flow
provides the explicit, safer close choices:

- `REDUCE_ONLY_PARTIAL`
- `FULL_FLATTEN`

Use those app controls for exits until a strategy-to-entry correlation contract
is implemented end to end for TradingView-generated closes.

The six excluded close action/symbol pairs are:

| Symbol | Call close | Put close | TradingView execution status |
|:---:|:---|:---|:---|
| SPY | `CLOSE_LONG_CALL` | `CLOSE_LONG_PUT` | Not configurable for execution |
| QQQ | `CLOSE_LONG_CALL` | `CLOSE_LONG_PUT` | Not configurable for execution |
| IWM | `CLOSE_LONG_CALL` | `CLOSE_LONG_PUT` | Not configurable for execution |

Although the public webhook schema recognizes those simple close names, the
execution core requires an explicit partial-close or full-flatten action. Until
that contract is aligned end to end, a simple close can be captured but cannot
produce a broker close order. The suffixed core close actions also must not be
sent directly to the public webhook because its schema rejects them.

## Field constraints

- `ticker` is explicit in each message; do not use a chart symbol that disagrees
  with the JSON ticker.
- `alert_id` includes strategy, symbol, option right, and signal time. A bare
  timestamp is rejected.
- `target_dte` is `0`.
- `strike_policy` is `TARGET_RANGE`. TradingView alerts must not use
  `ATM_OFFSET`.
- No client quantity is supplied. QuickyTrade and fresh IBKR evidence determine
  the final permitted size.
- Never interpret an accepted webhook as execution or fill confirmation. Follow
  the returned correlation ID in QuickyTrade's Alert Activity timeline.
