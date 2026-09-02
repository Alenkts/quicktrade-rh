88971365a10c69bc9f8343b63d03bf4291be05904587adea804a8c3f3c30b7fa

Trading view-robin hood



Curl commands to test 

curl --fail-with-body --silent --show-error \
  -X POST 'http://127.0.0.1:4180/webhooks/tradingview' \
  -H 'Content-Type: application/json' \
  -H 'Authorization: Bearer 88971365a10c69bc9f8343b63d03bf4291be05904587adea804a8c3f3c30b7fa' \
  --data '{
    "schema_version": "1",
    "alert_id": "SPY--test-2026-08-30T21:12:00-04:00",
    "sent_at": "2026-08-30T21:12:00-04:00",
    "strategy_id": "buy-alerts",
    "strategy_version": "2026.07.18",
    "action": "OPEN_LONG_CALL",
    "ticker": "SPY",
    "target_dte": 0
  }'

curl --fail-with-body --silent --show-error \
  -X POST 'http://127.0.0.1:4180/webhooks/tradingview' \
  -H 'Content-Type: application/json' \
  --data '{
    "auth_token": "88971365a10c69bc9f8343b63d03bf4291be05904587adea804a8c3f3c30b7fa",
    "schema_version": "1",
    "alert_id": "SPY--test-2026-08-30T21:12:00-04:00",
    "sent_at": "2026-08-30T21:12:00-04:00",
    "strategy_id": "buy-alerts",
    "strategy_version": "2026.07.18",
    "action": "OPEN_LONG_CALL",
    "ticker": "SPY",
    "target_dte": 0
  }'
