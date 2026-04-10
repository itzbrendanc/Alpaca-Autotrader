#!/bin/zsh
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR"

export CREDIT_SPREAD_CONFIG="$SCRIPT_DIR/simple_config.json"

echo "Starting simple credit spread bot..."
python3 -u "$SCRIPT_DIR/simple_credit_spread_bot.py" | tee "$SCRIPT_DIR/simple_credit_spread_bot.log"
