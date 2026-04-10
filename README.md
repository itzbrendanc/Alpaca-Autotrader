# Simple Alpaca Credit Spread Bot

This is the trimmed GitHub-ready version of the bot.

Included:
- `simple_credit_spread_bot.py`
- `simple_config.json`
- `run_simple_bot.sh`

## Setup

```bash
python3 -m pip install -r requirements.txt
export ALPACA_API_KEY='YOUR_PAPER_KEY'
export ALPACA_API_SECRET='YOUR_PAPER_SECRET'
zsh ./run_simple_bot.sh
```

## Notes

- Use Alpaca paper-trading keys.
- Re-export your keys any time you open a new terminal window.
- Runtime files are written to `credit_spread_runtime/`.
- Logs are written to `simple_credit_spread_bot.log`.

## What this bot trades

- Underlyings: `SPY`, `QQQ`
- Strategy: defined-risk credit spreads
- Profile: light profit-focused settings with one config file

## GitHub

This folder is safe to put on GitHub because:
- secrets are not stored in the repo
- runtime files are ignored by `.gitignore`
- logs and databases are ignored too
