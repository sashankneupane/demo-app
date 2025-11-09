# Laakhay Data Visualization Demo App

Sanity check app to verify `laakhay-data` features before deploying to production.

## Purpose

Test real-time market data features from PyPI packages:
- Real-time liquidations, open interest, order books, trades
- Multi-provider support (Binance, Bybit, OKX, Hyperliquid, Kraken, Coinbase)

## Quick Start

### Production Mode (PyPI)

```bash
# Run the app (installs from PyPI automatically)
./start.sh prod
# or just (defaults to prod)
./start.sh
```

### Development Mode (Editable Install + Hot Reload)

```bash
# Run the app (installs from ../data in editable mode + enables hot reload)
./start.sh dev
```

**Hot Reload:** In dev mode, changes to both `app.py` and `../data` source code will automatically reload the server. No manual restart needed!

Access at: **http://localhost:6969**

## Pages

- `/` - Dashboard
- `/liquidations` - Real-time liquidations
- `/open-interest` - Open Interest tracking
- `/order-book` - Order book analysis
- `/trades` - Live trade stream
- `/watch/<SYMBOL>` - Single symbol watch (e.g., `/watch/BTCUSDT`)

## Requirements

- Python 3.12+
- `uv` (recommended) or `pip`
- Dependencies installed from PyPI via `pyproject.toml`

## Notes

- All providers run simultaneously by default
- Uses public endpoints (no API keys required)
- Installs `laakhay-data` from PyPI registry

