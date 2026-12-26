# Mobile USDⓈ-M Futures Dashboard

The read-only mobile page is served at `/dashboard`.

## Authentication

Set `DASHBOARD_API_KEY` in the application's Codespaces secret or local `.env` file to a new, high-entropy random value. Do not reuse the Binance API key or secret.

Example generation command:

```bash
python -c "import secrets; print(secrets.token_urlsafe(32))"
```

The dashboard key is assigned the `read_only` scope. It can read the authenticated dashboard snapshot but cannot start or stop trading or submit orders.

## Binance account data

Configure the Binance USDⓈ-M Futures Demo API key and secret in the server environment. For account balances and private order/position events, the Binance key needs the appropriate Futures read permission. Keep withdrawals disabled. Do not put Binance credentials in the dashboard page or browser.

## Use

1. Start the FastAPI service.
2. Open `/dashboard` on the same Codespaces forwarded host as the API.
3. Enter the separate `DASHBOARD_API_KEY`.
4. Press **Connect and monitor**. The page polls the authenticated summary endpoint every five seconds.

The page is read-only. Trading remains in DRY_RUN by default and the live Futures execution path remains blocked.
