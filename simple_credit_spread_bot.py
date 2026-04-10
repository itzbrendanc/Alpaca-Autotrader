import datetime as dt
import math
import os
import json
import atexit
import sqlite3
import time
import urllib.request
from dataclasses import asdict
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pandas as pd

from alpaca.data.enums import DataFeed
from alpaca.data.enums import OptionsFeed
from alpaca.data.historical import StockHistoricalDataClient
from alpaca.data.historical import OptionHistoricalDataClient
from alpaca.data.requests import StockBarsRequest
from alpaca.data.requests import OptionLatestQuoteRequest
from alpaca.data.timeframe import TimeFrame
from alpaca.trading.client import TradingClient
from alpaca.trading.enums import AssetStatus
from alpaca.trading.enums import ContractType
from alpaca.trading.enums import OrderClass
from alpaca.trading.enums import OrderSide
from alpaca.trading.enums import PositionIntent
from alpaca.trading.enums import QueryOrderStatus
from alpaca.trading.enums import TimeInForce
from alpaca.trading.requests import GetOptionContractsRequest
from alpaca.trading.requests import GetOrdersRequest
from alpaca.trading.requests import LimitOrderRequest
from alpaca.trading.requests import MarketOrderRequest
from alpaca.trading.requests import OptionLegRequest
from alpaca.trading.requests import ReplaceOrderRequest


@dataclass(frozen=True)
class SpreadBotConfig:
    api_key: str = os.getenv("ALPACA_API_KEY", "YOUR_ALPACA_API_KEY")
    api_secret: str = os.getenv("ALPACA_API_SECRET", "YOUR_ALPACA_API_SECRET")
    paper: bool = True
    underlyings: tuple[str, ...] = ("SPY", "QQQ")
    poll_seconds: int = 30
    max_daily_loss: float = 300.0
    spread_width: float = 2.0
    max_contracts_per_trade: int = 1
    options_feed: str = os.getenv("ALPACA_OPTIONS_FEED", "indicative").lower()
    entry_order_mode: str = os.getenv("SPREAD_ENTRY_MODE", "limit").lower()
    exit_order_mode: str = os.getenv("SPREAD_EXIT_MODE", "limit").lower()
    entry_credit_offset: float = 0.02
    exit_debit_offset: float = 0.03
    fill_poll_seconds: int = 2
    fill_poll_attempts: int = 3
    replace_price_step: float = 0.02
    fallback_to_market: bool = os.getenv("SPREAD_FALLBACK_TO_MARKET", "0") == "1"
    profit_take_fraction: float = 0.50
    stop_loss_multiple: float = 2.0
    close_days_before_expiry: int = 1
    max_leg_bid_ask_width: float = 0.30
    max_leg_width_pct_mid: float = 0.35
    min_net_credit: float = 0.10
    min_open_interest: int = 50
    max_open_spreads_total: int = 2
    max_portfolio_risk_pct: float = 0.04
    max_underlying_risk_pct: float = 0.02
    cooldown_minutes: int = 45
    min_realized_volatility: float = 0.002
    max_realized_volatility: float = 0.03
    min_bb_width: float = 0.002
    max_bb_width: float = 0.03
    min_trend_slope_for_trend: float = 0.02
    max_abs_trend_slope_for_neutral: float = 0.01
    max_rsi_for_bull_put_entry: float = 68.0
    min_rsi_for_bear_call_entry: float = 32.0
    allow_neutral_regime_entries: bool = False
    allow_compressed_regime_entries: bool = False
    alert_webhook_url: str = os.getenv("SPREAD_ALERT_WEBHOOK_URL", "")
    alert_webhook_timeout: int = 5
    enable_sqlite_analytics: bool = True
    entry_start_hour: int = 9
    entry_start_minute: int = 40
    entry_end_hour: int = 15
    entry_end_minute: int = 0
    min_expiry_days: int = 7
    max_expiry_days: int = 21
    short_delta_distance_pct: float = 0.004
    rsi_period: int = 7
    buy_threshold: float = 42.0
    sell_threshold: float = 58.0
    fast_ma_period: int = 10
    slow_ma_period: int = 20
    bollinger_period: int = 20
    bollinger_std_dev: float = 2.0
    macd_fast_period: int = 12
    macd_slow_period: int = 26
    macd_signal_period: int = 9
    momentum_lookback: int = 5
    trendline_lookback: int = 20
    min_bull_score: int = 3
    min_bear_score: int = 3
    min_close_bull_score: int = 4
    min_close_bear_score: int = 4
    close_score_margin: int = 2
    min_hold_minutes_before_trend_exit: int = 30
    history_limit: int = 160
    timezone_name: str = "America/New_York"


@dataclass(frozen=True)
class TrendDecision:
    signal: str
    spread_type: str
    bull_score: int
    bear_score: int
    reasons: tuple[str, ...]


@dataclass(frozen=True)
class RegimeDecision:
    regime: str
    regime_allows_entry: bool
    confidence: float
    reasons: tuple[str, ...]


@dataclass
class SpreadPositionState:
    underlying: str
    opened_at: str
    spread_type: str
    short_leg: str
    long_leg: str
    entry_credit: float
    expiry_date: str | None
    entry_order_id: str | None = None
    entry_order_status: str | None = None
    exit_order_id: str | None = None
    exit_order_status: str | None = None
    last_known_short_quote: float | None = None
    last_known_long_quote: float | None = None
    close_reason: str | None = None
    last_closed_at: str | None = None
    closed_position_symbol: str | None = None
    recovery_note: str | None = None

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> "SpreadPositionState":
        return cls(**payload)


class CreditSpreadBot:
    def __init__(self, config: SpreadBotConfig) -> None:
        self.config = config
        self.option_feed_override: str | None = None
        self.logged_option_feed_downgrade = False
        self.eastern = ZoneInfo(config.timezone_name)
        self.trading_client = TradingClient(config.api_key, config.api_secret, paper=config.paper)
        self.data_client = StockHistoricalDataClient(config.api_key, config.api_secret)
        self.option_data_client = OptionHistoricalDataClient(config.api_key, config.api_secret)
        self.runtime_dir = Path("credit_spread_runtime")
        self.runtime_dir.mkdir(exist_ok=True)
        self.status_file = self.runtime_dir / "latest_status.csv"
        self.summary_file = self.runtime_dir / "summary.csv"
        self.orders_file = self.runtime_dir / "closed_orders.csv"
        self.state_file = self.runtime_dir / "spread_state.json"
        self.trade_log_file = self.runtime_dir / "trade_log.csv"
        self.alerts_file = self.runtime_dir / "alerts.log"
        self.db_file = self.runtime_dir / "portfolio_analytics.db"
        self.lock_file = self.runtime_dir / "bot.lock"
        self.lock_acquired = False
        self.init_database()

    @classmethod
    def from_runtime_config(cls) -> "CreditSpreadBot":
        config = SpreadBotConfig()
        base_dir = Path(__file__).resolve().parent
        runtime_base = Path(__file__).resolve().parent / "credit_spread_runtime"
        config_path = os.getenv("CREDIT_SPREAD_CONFIG")
        if not config_path:
            simple_config = base_dir / "simple_config.json"
            if simple_config.exists():
                config_path = str(simple_config)
        if not config_path:
            governed_path = runtime_base / "governed_runtime_config.json"
            if governed_path.exists():
                config_path = str(governed_path)
        if not config_path:
            compiled_path = runtime_base / "compiled_runtime_config.json"
            if compiled_path.exists():
                config_path = str(compiled_path)
        if not config_path:
            active_path = runtime_base / "active_runtime_config.json"
            if active_path.exists():
                config_path = str(active_path)
        if not config_path:
            return cls(config)
        path = Path(config_path)
        if not path.exists():
            print(f"Config file not found at {path}; using env/defaults")
            return cls(config)
        try:
            payload = json.loads(path.read_text())
            allowed_keys = set(asdict(config).keys())
            filtered_payload = {key: value for key, value in payload.items() if key in allowed_keys}
            merged = {**asdict(config), **filtered_payload}
            return cls(SpreadBotConfig(**merged))
        except Exception as exc:
            print(f"Failed to load config file {path}: {exc}; using env/defaults")
            return cls(config)

    def now_et(self) -> dt.datetime:
        return dt.datetime.now(self.eastern)

    def timestamp(self) -> str:
        return dt.datetime.now().isoformat()

    def market_is_open(self) -> bool:
        current = self.now_et()
        if current.weekday() >= 5:
            return False
        market_open = current.replace(hour=9, minute=30, second=0, microsecond=0)
        market_close = current.replace(hour=16, minute=0, second=0, microsecond=0)
        return market_open <= current < market_close

    def in_entry_window(self) -> bool:
        current = self.now_et()
        start = current.replace(
            hour=self.config.entry_start_hour,
            minute=self.config.entry_start_minute,
            second=0,
            microsecond=0,
        )
        end = current.replace(
            hour=self.config.entry_end_hour,
            minute=self.config.entry_end_minute,
            second=0,
            microsecond=0,
        )
        return start <= current <= end

    def load_state(self) -> dict[str, SpreadPositionState]:
        if not self.state_file.exists():
            return {}
        try:
            raw = json.loads(self.state_file.read_text())
            return {
                underlying: SpreadPositionState.from_dict(payload)
                for underlying, payload in raw.items()
            }
        except Exception:
            return {}

    def save_state(self, state: dict[str, SpreadPositionState]) -> None:
        serialized = {
            underlying: asdict(payload)
            for underlying, payload in state.items()
        }
        self.state_file.write_text(json.dumps(serialized, indent=2))

    def append_trade_log(self, row: dict[str, Any]) -> None:
        new_df = pd.DataFrame([row])
        if self.trade_log_file.exists():
            old_df = pd.read_csv(self.trade_log_file)
            combined = pd.concat([old_df, new_df], ignore_index=True)
        else:
            combined = new_df
        combined.to_csv(self.trade_log_file, index=False)
        self.insert_trade_event(row)

    def append_alert(self, level: str, message: str, **fields: Any) -> None:
        payload = {
            "timestamp": self.timestamp(),
            "level": level,
            "message": message,
            **fields,
        }
        line = json.dumps(payload, default=str)
        with self.alerts_file.open("a", encoding="utf-8") as fh:
            fh.write(line + "\n")
        if self.config.alert_webhook_url:
            try:
                request = urllib.request.Request(
                    self.config.alert_webhook_url,
                    data=line.encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urllib.request.urlopen(request, timeout=self.config.alert_webhook_timeout):
                    pass
            except Exception:
                pass
        self.insert_alert(payload)
        print(f"ALERT | {level} | {message}")

    def connect_db(self) -> sqlite3.Connection:
        return sqlite3.connect(self.db_file)

    def init_database(self) -> None:
        if not self.config.enable_sqlite_analytics:
            return
        with self.connect_db() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS trade_events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    timestamp TEXT,
                    event_type TEXT,
                    underlying TEXT,
                    spread_type TEXT,
                    short_leg TEXT,
                    long_leg TEXT,
                    entry_credit REAL,
                    estimated_close_value REAL,
                    realized_pnl_estimate REAL,
                    close_reason TEXT,
                    entry_order_id TEXT,
                    exit_order_id TEXT,
                    payload_json TEXT
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS alerts (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    timestamp TEXT,
                    level TEXT,
                    message TEXT,
                    payload_json TEXT
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS account_snapshots (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    timestamp TEXT,
                    equity REAL,
                    cash REAL,
                    buying_power REAL,
                    portfolio_value REAL,
                    realized_pnl_today_estimate REAL,
                    payload_json TEXT
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS regime_snapshots (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    timestamp TEXT,
                    underlying TEXT,
                    regime TEXT,
                    confidence REAL,
                    regime_allows_entry INTEGER,
                    payload_json TEXT
                )
                """
            )

    def insert_trade_event(self, row: dict[str, Any]) -> None:
        if not self.config.enable_sqlite_analytics:
            return
        with self.connect_db() as conn:
            conn.execute(
                """
                INSERT INTO trade_events (
                    timestamp, event_type, underlying, spread_type, short_leg, long_leg,
                    entry_credit, estimated_close_value, realized_pnl_estimate, close_reason,
                    entry_order_id, exit_order_id, payload_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    row.get("timestamp"),
                    row.get("event_type"),
                    row.get("underlying"),
                    row.get("spread_type"),
                    row.get("short_leg"),
                    row.get("long_leg"),
                    row.get("entry_credit"),
                    row.get("estimated_close_value"),
                    row.get("realized_pnl_estimate"),
                    row.get("close_reason"),
                    row.get("entry_order_id"),
                    row.get("exit_order_id"),
                    json.dumps(row, default=str),
                ),
            )

    def insert_alert(self, payload: dict[str, Any]) -> None:
        if not self.config.enable_sqlite_analytics:
            return
        with self.connect_db() as conn:
            conn.execute(
                """
                INSERT INTO alerts (timestamp, level, message, payload_json)
                VALUES (?, ?, ?, ?)
                """,
                (
                    payload.get("timestamp"),
                    payload.get("level"),
                    payload.get("message"),
                    json.dumps(payload, default=str),
                ),
            )

    def insert_account_snapshot(self, payload: dict[str, Any]) -> None:
        if not self.config.enable_sqlite_analytics:
            return
        with self.connect_db() as conn:
            conn.execute(
                """
                INSERT INTO account_snapshots (
                    timestamp, equity, cash, buying_power, portfolio_value,
                    realized_pnl_today_estimate, payload_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    payload.get("timestamp"),
                    payload.get("equity"),
                    payload.get("cash"),
                    payload.get("buying_power"),
                    payload.get("portfolio_value"),
                    payload.get("realized_pnl_today_estimate"),
                    json.dumps(payload, default=str),
                ),
            )

    def insert_regime_snapshot(self, payload: dict[str, Any]) -> None:
        if not self.config.enable_sqlite_analytics:
            return
        with self.connect_db() as conn:
            conn.execute(
                """
                INSERT INTO regime_snapshots (
                    timestamp, underlying, regime, confidence, regime_allows_entry, payload_json
                ) VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    payload.get("timestamp"),
                    payload.get("underlying"),
                    payload.get("regime"),
                    payload.get("confidence"),
                    1 if payload.get("regime_allows_entry") else 0,
                    json.dumps(payload, default=str),
                ),
            )

    def acquire_lock(self) -> None:
        if self.lock_file.exists():
            try:
                existing_pid = self.lock_file.read_text(encoding="utf-8").strip()
            except Exception:
                existing_pid = "unknown"
            try:
                pid_int = int(existing_pid)
                os.kill(pid_int, 0)
            except (ValueError, ProcessLookupError, PermissionError, OSError):
                try:
                    self.lock_file.unlink()
                except Exception:
                    pass
            else:
                raise RuntimeError(f"Another credit spread bot instance may already be running (lock pid={existing_pid})")
        self.lock_file.write_text(str(os.getpid()), encoding="utf-8")
        self.lock_acquired = True
        atexit.register(self.release_lock)

    def release_lock(self) -> None:
        if self.lock_acquired and self.lock_file.exists():
            try:
                self.lock_file.unlink()
            except Exception:
                pass
            self.lock_acquired = False

    def get_order_status(self, order_id: str | None) -> str | None:
        if not order_id:
            return None
        try:
            order = self.trading_client.get_order_by_id(order_id)
            status = getattr(order, "status", None)
            return self.normalize_order_status(status)
        except Exception:
            return None

    def normalize_order_status(self, status: Any) -> str | None:
        if status is None:
            return None
        text = str(status).strip()
        if "." in text:
            text = text.split(".")[-1]
        return text.upper() if text else None

    def is_working_order_status(self, status: str | None) -> bool:
        normalized = self.normalize_order_status(status)
        if not normalized:
            return False
        return normalized in {
            "NEW",
            "ACCEPTED",
            "PENDING_NEW",
            "PARTIALLY_FILLED",
            "ACCEPTED_FOR_BIDDING",
            "PENDING_REPLACE",
            "REPLACED",
            "PENDING_CANCEL",
            "CALCULATED",
        }

    def get_order(self, order_id: str | None):
        if not order_id:
            return None
        try:
            return self.trading_client.get_order_by_id(order_id)
        except Exception:
            return None

    def get_open_orders(self) -> list[Any]:
        try:
            request = GetOrdersRequest(status=QueryOrderStatus.OPEN, limit=500, nested=True)
            return list(self.trading_client.get_orders(filter=request))
        except Exception:
            return []

    def get_open_orders_for_underlying(self, underlying: str) -> list[Any]:
        orders = self.get_open_orders()
        matched = []
        for order in orders:
            symbol = getattr(order, "symbol", "") or ""
            if underlying in symbol:
                matched.append(order)
                continue
            legs = getattr(order, "legs", None) or []
            if any(underlying in (getattr(leg, "symbol", "") or "") for leg in legs):
                matched.append(order)
        return matched

    def get_tracked_open_orders(self, entry: SpreadPositionState) -> list[Any]:
        tracked_symbols = {entry.short_leg, entry.long_leg}
        matched: list[Any] = []
        for order in self.get_open_orders():
            symbol = getattr(order, "symbol", "") or ""
            if symbol in tracked_symbols:
                matched.append(order)
                continue
            legs = getattr(order, "legs", None) or []
            if any((getattr(leg, "symbol", "") or "") in tracked_symbols for leg in legs):
                matched.append(order)
        return matched

    def has_working_exit_order(self, entry: SpreadPositionState) -> bool:
        if self.is_working_order_status(entry.exit_order_status):
            return True
        if entry.exit_order_id:
            status = self.get_order_status(entry.exit_order_id)
            entry.exit_order_status = status
            if self.is_working_order_status(status):
                return True
        return bool(self.get_tracked_open_orders(entry))

    def cancel_stale_orders(self, underlying: str, max_age_minutes: int = 15) -> list[str]:
        canceled: list[str] = []
        now = dt.datetime.now(dt.timezone.utc)
        for order in self.get_open_orders_for_underlying(underlying):
            submitted_at = getattr(order, "submitted_at", None)
            if submitted_at is None:
                continue
            submitted_at = pd.to_datetime(submitted_at, utc=True).to_pydatetime()
            age_minutes = (now - submitted_at).total_seconds() / 60.0
            if age_minutes >= max_age_minutes:
                order_id = str(getattr(order, "id", ""))
                try:
                    self.trading_client.cancel_order_by_id(order_id)
                    canceled.append(order_id)
                except Exception:
                    continue
        return canceled

    def wait_for_order_fill(self, order_id: str | None, limit_price: float | None = None, is_entry: bool = True) -> tuple[str | None, float | None]:
        if not order_id:
            return None, limit_price

        current_limit = limit_price
        for attempt in range(self.config.fill_poll_attempts):
            time.sleep(self.config.fill_poll_seconds)
            order = self.get_order(order_id)
            status = str(getattr(order, "status", None)).upper() if order is not None else None
            if status in {"FILLED", "PARTIALLY_FILLED"}:
                return status, current_limit
            if status in {"CANCELED", "EXPIRED", "REJECTED"}:
                return status, current_limit

            if current_limit is not None and getattr(order, "type", None) is not None:
                next_limit = current_limit - self.config.replace_price_step if is_entry else current_limit + self.config.replace_price_step
                next_limit = round(max(next_limit, 0.01), 2)
                try:
                    self.trading_client.replace_order_by_id(
                        order_id,
                        ReplaceOrderRequest(limit_price=next_limit),
                    )
                    current_limit = next_limit
                    self.append_trade_log(
                        {
                            "timestamp": self.timestamp(),
                            "event_type": "REPRICE_ORDER",
                            "order_id": order_id,
                            "new_limit_price": current_limit,
                        }
                    )
                except Exception:
                    pass

        if self.config.fallback_to_market:
            try:
                self.trading_client.cancel_order_by_id(order_id)
                self.append_trade_log(
                    {
                        "timestamp": self.timestamp(),
                        "event_type": "CANCEL_FOR_FALLBACK",
                        "order_id": order_id,
                    }
                )
                return "FALLBACK", current_limit
            except Exception:
                return "TIMEOUT", current_limit
        return "TIMEOUT", current_limit

    def submit_market_credit_spread(
        self,
        short_symbol: str,
        long_symbol: str,
    ) -> tuple[str | None, str | None]:
        order = MarketOrderRequest(
            order_class=OrderClass.MLEG,
            qty=self.config.max_contracts_per_trade,
            time_in_force=TimeInForce.DAY,
            legs=[
                OptionLegRequest(
                    symbol=short_symbol,
                    ratio_qty=1,
                    side=OrderSide.SELL,
                    position_intent=PositionIntent.SELL_TO_OPEN,
                ),
                OptionLegRequest(
                    symbol=long_symbol,
                    ratio_qty=1,
                    side=OrderSide.BUY,
                    position_intent=PositionIntent.BUY_TO_OPEN,
                ),
            ],
        )
        submitted = self.trading_client.submit_order(order_data=order)
        order_id = str(getattr(submitted, "id", None)) if submitted is not None else None
        fill_status, _ = self.wait_for_order_fill(order_id, None, is_entry=True)
        self.append_trade_log(
            {
                "timestamp": self.timestamp(),
                "event_type": "MARKET_FALLBACK_SUBMIT",
                "order_id": order_id,
                "short_leg": short_symbol,
                "long_leg": long_symbol,
            }
        )
        return order_id, fill_status

    def spread_contract_qty(self, entry: SpreadPositionState) -> int:
        try:
            positions = self.trading_client.get_all_positions()
        except Exception:
            return max(int(self.config.max_contracts_per_trade), 1)
        tracked_symbols = {entry.short_leg, entry.long_leg}
        qtys = []
        for position in positions:
            symbol = getattr(position, "symbol", "")
            if symbol in tracked_symbols:
                try:
                    qtys.append(abs(int(float(getattr(position, "qty", 0) or 0))))
                except Exception:
                    continue
        return max(qtys) if qtys else max(int(self.config.max_contracts_per_trade), 1)

    def position_symbols_for_underlying(self, underlying: str) -> set[str]:
        try:
            positions = self.trading_client.get_all_positions()
        except Exception:
            return set()
        return {
            getattr(position, "symbol", "")
            for position in positions
            if underlying in getattr(position, "symbol", "")
        }

    def get_all_positions_map(self) -> dict[str, Any]:
        try:
            positions = self.trading_client.get_all_positions()
        except Exception:
            return {}
        return {
            getattr(position, "symbol", ""): position
            for position in positions
            if getattr(position, "symbol", "")
        }

    def get_live_positions_for_entry(self, entry: SpreadPositionState) -> dict[str, Any]:
        positions = self.get_all_positions_map()
        tracked_symbols = {entry.short_leg, entry.long_leg}
        return {
            symbol: position
            for symbol, position in positions.items()
            if symbol in tracked_symbols
        }

    def reconcile_state(self) -> dict[str, SpreadPositionState]:
        state = self.load_state()
        changed = False

        for underlying, entry in list(state.items()):
            entry.entry_order_status = self.get_order_status(entry.entry_order_id)
            entry.exit_order_status = self.get_order_status(entry.exit_order_id)

            live_symbols = self.position_symbols_for_underlying(underlying)
            tracked_symbols = {entry.short_leg, entry.long_leg}
            has_tracked_live_position = bool(live_symbols & tracked_symbols)

            if entry.last_closed_at is None and not has_tracked_live_position and entry.exit_order_id is not None:
                entry.last_closed_at = self.timestamp()
                entry.close_reason = entry.close_reason or "recovered_closed"
                entry.recovery_note = "Position missing on startup; marked closed during reconciliation."
                self.append_trade_log(
                    {
                        "timestamp": self.timestamp(),
                        "event_type": "RECOVER_CLOSE",
                        "underlying": underlying,
                        "spread_type": entry.spread_type,
                        "short_leg": entry.short_leg,
                        "long_leg": entry.long_leg,
                        "entry_credit": entry.entry_credit,
                        "entry_order_id": entry.entry_order_id,
                        "exit_order_id": entry.exit_order_id,
                        "close_reason": entry.close_reason,
                        "note": entry.recovery_note,
                    }
                )
                changed = True

            if entry.last_closed_at is None and not has_tracked_live_position and entry.exit_order_id is None:
                entry.recovery_note = "No matching live leg positions found; waiting for order reconciliation."
                changed = True

        if changed:
            self.save_state(state)
        return state

    def option_feed(self) -> OptionsFeed:
        feed_name = (self.option_feed_override or self.config.options_feed).lower()
        return OptionsFeed.OPRA if feed_name == "opra" else OptionsFeed.INDICATIVE

    def downgrade_option_feed(self) -> None:
        if self.option_feed_override == "indicative":
            return
        self.option_feed_override = "indicative"
        if not self.logged_option_feed_downgrade:
            self.logged_option_feed_downgrade = True
            print("ALERT | OPTION_FEED | OPRA unavailable, downgrading to indicative quotes for this session")

    def get_today_realized_pnl_estimate(self) -> float:
        try:
            account = self.trading_client.get_account()
            return float(account.equity) - float(account.last_equity)
        except Exception:
            return 0.0

    def ensure_account_access(self) -> None:
        try:
            account = self.trading_client.get_account()
            print(
                f"{dt.datetime.now()} | AUTH | Paper account verified | "
                f"account={getattr(account, 'account_number', 'unknown')} | "
                f"options_level={getattr(account, 'options_trading_level', 'unknown')}"
            )
        except Exception as exc:
            raise RuntimeError(
                "Alpaca paper account authentication failed for this bot process. "
                "Re-export the working paper key and secret in the same terminal, then restart the bot."
            ) from exc

    def get_account_equity(self) -> float:
        try:
            account = self.trading_client.get_account()
            return float(account.equity)
        except Exception:
            return 0.0

    def get_stock_data(self, symbol: str) -> pd.DataFrame:
        end = dt.datetime.now(dt.timezone.utc)
        start = end - dt.timedelta(minutes=self.config.history_limit * 3)
        request = StockBarsRequest(
            symbol_or_symbols=symbol,
            timeframe=TimeFrame.Minute,
            start=start,
            end=end,
            feed=DataFeed.IEX,
        )
        bars = self.data_client.get_stock_bars(request).df
        if not isinstance(bars, pd.DataFrame) or bars.empty:
            return pd.DataFrame(columns=["close"])
        if isinstance(bars.index, pd.MultiIndex):
            try:
                bars = bars.xs(symbol)
            except KeyError:
                return pd.DataFrame(columns=["close"])
        if "close" not in bars.columns:
            return pd.DataFrame(columns=["close"])
        return bars.sort_index().copy()

    def compute_rsi(self, data: pd.DataFrame) -> pd.Series:
        delta = data["close"].diff()
        gain = delta.clip(lower=0).rolling(self.config.rsi_period).mean()
        loss = (-delta.clip(upper=0)).rolling(self.config.rsi_period).mean()
        rs = gain / loss.replace(0, pd.NA)
        return (100 - (100 / (1 + rs))).fillna(50.0)

    def compute_trendline_slope(self, close: pd.Series) -> pd.Series:
        lookback = self.config.trendline_lookback
        slopes: list[float | None] = [None] * len(close)
        x = pd.Series(range(lookback), dtype="float64")
        x_mean = float(x.mean())
        denom = float(((x - x_mean) ** 2).sum())

        for idx in range(lookback - 1, len(close)):
            window = close.iloc[idx - lookback + 1 : idx + 1]
            y = window.astype("float64").reset_index(drop=True)
            y_mean = float(y.mean())
            numer = float(((x - x_mean) * (y - y_mean)).sum())
            slopes[idx] = numer / denom if denom else 0.0

        return pd.Series(slopes, index=close.index, dtype="float64")

    def compute_indicators(self, frame: pd.DataFrame) -> pd.DataFrame:
        if frame.empty or "close" not in frame.columns:
            return pd.DataFrame()
        data = frame.copy()
        close = data["close"]

        data["RSI"] = self.compute_rsi(data)
        data["SMA_FAST"] = close.rolling(self.config.fast_ma_period).mean()
        data["SMA_SLOW"] = close.rolling(self.config.slow_ma_period).mean()
        data["EMA_FAST"] = close.ewm(span=self.config.macd_fast_period, adjust=False).mean()
        data["EMA_SLOW"] = close.ewm(span=self.config.macd_slow_period, adjust=False).mean()
        data["MACD"] = data["EMA_FAST"] - data["EMA_SLOW"]
        data["MACD_SIGNAL"] = data["MACD"].ewm(
            span=self.config.macd_signal_period,
            adjust=False,
        ).mean()
        data["MOMENTUM"] = close.pct_change(self.config.momentum_lookback)
        basis = close.rolling(self.config.bollinger_period).mean()
        stdev = close.rolling(self.config.bollinger_period).std()
        data["BB_UPPER"] = basis + (stdev * self.config.bollinger_std_dev)
        data["BB_LOWER"] = basis - (stdev * self.config.bollinger_std_dev)
        data["BB_WIDTH"] = (data["BB_UPPER"] - data["BB_LOWER"]) / basis.replace(0, pd.NA)
        data["REALIZED_VOL"] = close.pct_change().rolling(self.config.trendline_lookback).std()
        data["TRENDLINE_SLOPE"] = self.compute_trendline_slope(close)
        return data.dropna().copy()

    def volatility_allows_entry(self, latest: pd.Series) -> tuple[bool, str]:
        realized_vol = float(latest["REALIZED_VOL"])
        bb_width = float(latest["BB_WIDTH"])
        if realized_vol < self.config.min_realized_volatility:
            return False, "vol_too_low"
        if realized_vol > self.config.max_realized_volatility:
            return False, "vol_too_high"
        if bb_width < self.config.min_bb_width:
            return False, "bb_width_too_low"
        if bb_width > self.config.max_bb_width:
            return False, "bb_width_too_high"
        return True, ""

    def classify_market_regime(self, latest: pd.Series) -> RegimeDecision:
        slope = float(latest["TRENDLINE_SLOPE"])
        realized_vol = float(latest["REALIZED_VOL"])
        bb_width = float(latest["BB_WIDTH"])
        rsi = float(latest["RSI"])
        fast = float(latest["SMA_FAST"])
        slow = float(latest["SMA_SLOW"])
        reasons: list[str] = []

        if realized_vol > self.config.max_realized_volatility or bb_width > self.config.max_bb_width:
            reasons.append("volatility_elevated")
            return RegimeDecision("high_volatility", False, 1.0, tuple(reasons))

        if realized_vol < self.config.min_realized_volatility or bb_width < self.config.min_bb_width:
            reasons.append("compression")
            return RegimeDecision("compressed", self.config.allow_compressed_regime_entries, 1.0, tuple(reasons))

        if slope >= self.config.min_trend_slope_for_trend and fast >= slow:
            reasons.extend(["slope_up", "fast_above_slow"])
            if rsi <= self.config.max_rsi_for_bull_put_entry:
                reasons.append("rsi_not_extended")
                return RegimeDecision("bull_trend", True, min(abs(slope) / max(self.config.min_trend_slope_for_trend, 1e-6), 3.0), tuple(reasons))
            reasons.append("rsi_extended")
            return RegimeDecision("bull_trend_extended", False, 1.0, tuple(reasons))

        if slope <= -self.config.min_trend_slope_for_trend and fast <= slow:
            reasons.extend(["slope_down", "fast_below_slow"])
            if rsi >= self.config.min_rsi_for_bear_call_entry:
                reasons.append("rsi_not_extended")
                return RegimeDecision("bear_trend", True, min(abs(slope) / max(self.config.min_trend_slope_for_trend, 1e-6), 3.0), tuple(reasons))
            reasons.append("rsi_extended")
            return RegimeDecision("bear_trend_extended", False, 1.0, tuple(reasons))

        if abs(slope) <= self.config.max_abs_trend_slope_for_neutral:
            reasons.append("flat_slope")
            return RegimeDecision("neutral", self.config.allow_neutral_regime_entries, 1.0, tuple(reasons))

        reasons.append("transition")
        return RegimeDecision("transition", False, 1.0, tuple(reasons))

    def generate_trend_decision(self, data: pd.DataFrame, current_spread_type: str | None = None) -> TrendDecision:
        latest = data.iloc[-1]
        bull_reasons: list[str] = []
        bear_reasons: list[str] = []

        if latest["RSI"] <= self.config.buy_threshold:
            bull_reasons.append("rsi_supportive")
        if latest["RSI"] >= self.config.sell_threshold:
            bear_reasons.append("rsi_overbought")

        if latest["SMA_FAST"] > latest["SMA_SLOW"]:
            bull_reasons.append("ma_trend_up")
        if latest["SMA_FAST"] < latest["SMA_SLOW"]:
            bear_reasons.append("ma_trend_down")

        if latest["MACD"] > latest["MACD_SIGNAL"]:
            bull_reasons.append("macd_bullish")
        if latest["MACD"] < latest["MACD_SIGNAL"]:
            bear_reasons.append("macd_bearish")

        if latest["MOMENTUM"] > 0:
            bull_reasons.append("positive_momentum")
        if latest["MOMENTUM"] < 0:
            bear_reasons.append("negative_momentum")

        if latest["TRENDLINE_SLOPE"] > 0:
            bull_reasons.append("trendline_rising")
        if latest["TRENDLINE_SLOPE"] < 0:
            bear_reasons.append("trendline_falling")

        if latest["close"] <= latest["BB_LOWER"]:
            bull_reasons.append("lower_band_support")
        if latest["close"] >= latest["BB_UPPER"]:
            bear_reasons.append("upper_band_resistance")

        bull_score = len(bull_reasons)
        bear_score = len(bear_reasons)

        if current_spread_type is None and bull_score >= self.config.min_bull_score and bull_score > bear_score:
            return TrendDecision("OPEN", "bull_put", bull_score, bear_score, tuple(bull_reasons))
        if current_spread_type is None and bear_score >= self.config.min_bear_score and bear_score > bull_score:
            return TrendDecision("OPEN", "bear_call", bull_score, bear_score, tuple(bear_reasons))
        if (
            current_spread_type == "bull_put"
            and bear_score >= self.config.min_close_bear_score
            and (bear_score - bull_score) >= self.config.close_score_margin
        ):
            return TrendDecision("CLOSE", "close", bull_score, bear_score, tuple(bear_reasons))
        if (
            current_spread_type == "bear_call"
            and bull_score >= self.config.min_close_bull_score
            and (bull_score - bear_score) >= self.config.close_score_margin
        ):
            return TrendDecision("CLOSE", "close", bull_score, bear_score, tuple(bull_reasons))
        return TrendDecision("HOLD", "none", bull_score, bear_score, tuple(bull_reasons + bear_reasons))

    def get_open_spread_position(self, underlying: str, state: dict[str, SpreadPositionState] | None = None):
        positions = self.get_all_positions_map()
        tracked = state.get(underlying) if state is not None else None
        if tracked is not None:
            tracked_live = self.get_live_positions_for_entry(tracked)
            if tracked_live:
                return next(iter(tracked_live.values()))
            if tracked.last_closed_at is not None:
                return None
        for symbol, position in positions.items():
            if underlying in symbol:
                return position
        return None

    def count_open_option_positions(self, state: dict[str, SpreadPositionState] | None = None) -> int:
        tracked_state = state if state is not None else self.load_state()
        active = 0
        for underlying in self.config.underlyings:
            if self.get_open_spread_position(underlying, tracked_state) is not None:
                active += 1
        return active

    def get_position_market_value(self, underlying: str, state: dict[str, SpreadPositionState] | None = None) -> float:
        tracked = state.get(underlying) if state is not None else None
        if tracked is not None:
            live_positions = self.get_live_positions_for_entry(tracked)
            if live_positions:
                return sum(abs(float(getattr(position, "market_value", 0.0) or 0.0)) for position in live_positions.values())
            if tracked.last_closed_at is not None:
                return 0.0
        positions = self.get_all_positions_map()
        for symbol, position in positions.items():
            if underlying in symbol:
                return abs(float(getattr(position, "market_value", 0.0) or 0.0))
        return 0.0

    def get_option_chain(self, underlying: str, contract_type: ContractType):
        today = self.now_et().date()
        request = GetOptionContractsRequest(
            underlying_symbols=[underlying],
            status=AssetStatus.ACTIVE,
            type=contract_type,
            expiration_date_gte=today + dt.timedelta(days=self.config.min_expiry_days),
            expiration_date_lte=today + dt.timedelta(days=self.config.max_expiry_days),
            limit=200,
        )
        response = self.trading_client.get_option_contracts(request)
        contracts = list(response.option_contracts or [])
        if not contracts:
            raise RuntimeError(f"No option chain returned for {underlying}")
        filtered = [
            contract
            for contract in contracts
            if bool(getattr(contract, "tradable", True))
            and int(getattr(contract, "open_interest", 0) or 0) >= self.config.min_open_interest
        ]
        if not filtered:
            raise RuntimeError(
                f"No liquid contracts found for {underlying} with open_interest >= {self.config.min_open_interest}"
            )
        return filtered

    def select_spread_contracts(self, underlying: str, price: float, spread_type: str):
        if spread_type == "bull_put":
            contract_type = ContractType.PUT
            short_target = price * (1 - self.config.short_delta_distance_pct)
            direction = -1
        else:
            contract_type = ContractType.CALL
            short_target = price * (1 + self.config.short_delta_distance_pct)
            direction = 1

        contracts = self.get_option_chain(underlying, contract_type)
        contracts.sort(key=lambda c: (str(c.expiration_date), float(c.strike_price)))
        expiry = str(contracts[0].expiration_date)
        same_expiry = [c for c in contracts if str(c.expiration_date) == expiry]

        strike_map = {
            float(contract.strike_price): contract
            for contract in same_expiry
        }
        available_strikes = sorted(strike_map.keys())
        if len(available_strikes) < 2:
            raise RuntimeError(f"Not enough strikes to build {spread_type} for {underlying}")

        short_contract = min(
            same_expiry,
            key=lambda c: abs(float(c.strike_price) - short_target),
        )
        short_strike = float(short_contract.strike_price)

        preferred_long = short_strike + (direction * float(self.config.spread_width))
        eligible = [
            strike
            for strike in available_strikes
            if (strike < short_strike if direction < 0 else strike > short_strike)
        ]
        if not eligible:
            raise RuntimeError(f"No eligible long strike found for {underlying} {spread_type}")
        long_strike = min(eligible, key=lambda strike: abs(strike - preferred_long))
        long_contract = strike_map[long_strike]

        if short_contract.symbol == long_contract.symbol:
            raise RuntimeError(f"Could not build {spread_type} with distinct strikes")

        return short_contract, long_contract

    def get_latest_option_quote(self, symbol: str):
        feeds = [self.option_feed()]
        if feeds[0] == OptionsFeed.OPRA:
            feeds.append(OptionsFeed.INDICATIVE)
        seen: set[OptionsFeed] = set()
        last_exc: Exception | None = None
        for feed in feeds:
            if feed in seen:
                continue
            seen.add(feed)
            try:
                request = OptionLatestQuoteRequest(
                    symbol_or_symbols=symbol,
                    feed=feed,
                )
                quotes = self.option_data_client.get_option_latest_quote(request)
                quote = quotes.get(symbol)
                if quote is None:
                    raise RuntimeError(f"No quote returned for {symbol}")
                if quote.bid_price is None or quote.ask_price is None:
                    raise RuntimeError(f"Incomplete quote for {symbol}")
                return quote
            except Exception as exc:
                if "opra agreement is not signed" in str(exc).lower():
                    self.downgrade_option_feed()
                last_exc = exc
                continue
        if last_exc is not None:
            raise last_exc
        raise RuntimeError(f"No quote returned for {symbol}")

    def quote_mid(self, quote) -> float:
        return (float(quote.bid_price) + float(quote.ask_price)) / 2.0

    def quote_width(self, quote) -> float:
        return float(quote.ask_price) - float(quote.bid_price)

    def estimated_spread_risk(self, entry_credit: float) -> float:
        width = float(self.config.spread_width)
        contracts = int(self.config.max_contracts_per_trade)
        return max((width - max(entry_credit, 0.0)) * 100.0 * contracts, 0.0)

    def spread_mark_to_close(self, short_leg: str, long_leg: str) -> tuple[float, float, float]:
        short_quote = self.get_latest_option_quote(short_leg)
        long_quote = self.get_latest_option_quote(long_leg)
        short_ask = float(short_quote.ask_price)
        long_bid = float(long_quote.bid_price)
        close_debit = round(short_ask - long_bid, 2)
        return close_debit, self.quote_width(short_quote), self.quote_width(long_quote)

    def submit_credit_spread(self, underlying: str, spread_type: str, price: float) -> tuple[str, str, float, str | None, str | None]:
        short_contract, long_contract = self.select_spread_contracts(underlying, price, spread_type)
        short_quote = self.get_latest_option_quote(short_contract.symbol)
        long_quote = self.get_latest_option_quote(long_contract.symbol)

        short_mid = self.quote_mid(short_quote)
        long_mid = self.quote_mid(long_quote)
        short_width = self.quote_width(short_quote)
        long_width = self.quote_width(long_quote)
        estimated_credit = round(short_mid - long_mid, 2)

        if short_width > self.config.max_leg_bid_ask_width:
            raise RuntimeError(
                f"Short leg quote too wide for {short_contract.symbol}: {short_width:.2f}"
            )
        if long_width > self.config.max_leg_bid_ask_width:
            raise RuntimeError(
                f"Long leg quote too wide for {long_contract.symbol}: {long_width:.2f}"
            )
        if short_mid > 0 and (short_width / short_mid) > self.config.max_leg_width_pct_mid:
            raise RuntimeError(
                f"Short leg spread too wide vs mid for {short_contract.symbol}: {short_width / short_mid:.2%}"
            )
        if long_mid > 0 and (long_width / max(long_mid, 0.01)) > self.config.max_leg_width_pct_mid:
            raise RuntimeError(
                f"Long leg spread too wide vs mid for {long_contract.symbol}: {long_width / max(long_mid, 0.01):.2%}"
            )
        if estimated_credit < self.config.min_net_credit:
            raise RuntimeError(
                f"Net credit too small for {underlying} {spread_type}: {estimated_credit:.2f}"
            )

        legs = [
            OptionLegRequest(
                symbol=short_contract.symbol,
                ratio_qty=1,
                side=OrderSide.SELL,
                position_intent=PositionIntent.SELL_TO_OPEN,
            ),
            OptionLegRequest(
                symbol=long_contract.symbol,
                ratio_qty=1,
                side=OrderSide.BUY,
                position_intent=PositionIntent.BUY_TO_OPEN,
            ),
        ]

        limit_credit = round(max(estimated_credit - self.config.entry_credit_offset, self.config.min_net_credit), 2)
        if self.config.entry_order_mode == "limit":
            order = LimitOrderRequest(
                order_class=OrderClass.MLEG,
                qty=self.config.max_contracts_per_trade,
                time_in_force=TimeInForce.DAY,
                legs=legs,
                limit_price=limit_credit,
            )
        else:
            order = MarketOrderRequest(
                order_class=OrderClass.MLEG,
                qty=self.config.max_contracts_per_trade,
                time_in_force=TimeInForce.DAY,
                legs=legs,
            )
        submitted = self.trading_client.submit_order(order_data=order)
        order_id = str(getattr(submitted, "id", None)) if submitted is not None else None
        fill_status, final_limit = self.wait_for_order_fill(
            order_id,
            limit_credit if self.config.entry_order_mode == "limit" else None,
            is_entry=True,
        )
        if fill_status == "FALLBACK":
            order_id, fill_status = self.submit_market_credit_spread(
                short_contract.symbol,
                long_contract.symbol,
            )
        print(
            f"{underlying} | Opened {spread_type} | short={short_contract.symbol} | "
            f"long={long_contract.symbol} | est_credit={estimated_credit:.2f} | "
            f"entry_mode={self.config.entry_order_mode} | limit_credit={limit_credit:.2f} | "
            f"widths={short_width:.2f}/{long_width:.2f}"
        )
        return short_contract.symbol, long_contract.symbol, estimated_credit, order_id, fill_status

    def estimate_entry_credit(self, short_leg: str, long_leg: str) -> float:
        short_strike = float(short_leg.split("C")[-1] if "C" in short_leg else short_leg.split("P")[-1])
        long_strike = float(long_leg.split("C")[-1] if "C" in long_leg else long_leg.split("P")[-1])
        strike_gap = abs(short_strike - long_strike) / 1000.0
        return max(round(strike_gap * 0.33, 2), 0.20)

    def extract_expiry_from_symbol(self, symbol: str) -> dt.date | None:
        try:
            parts = symbol.split(underlying := symbol[:3])  # noqa: F841
            suffix = symbol[len(symbol[:3]) : len(symbol[:3]) + 6]
            return dt.datetime.strptime(suffix, "%y%m%d").date()
        except Exception:
            return None

    def should_force_close(self, underlying: str, state: dict[str, SpreadPositionState], decision: TrendDecision) -> tuple[bool, str]:
        entry = state.get(underlying)
        if not entry:
            return False, ""

        short_leg = entry.short_leg
        long_leg = entry.long_leg
        current_value = self.get_position_market_value(underlying, state)
        entry_credit = float(entry.entry_credit or 0.0)
        expiry_str = entry.expiry_date
        expiry_date = dt.date.fromisoformat(expiry_str) if expiry_str else None

        if short_leg and long_leg:
            try:
                current_value, _, _ = self.spread_mark_to_close(short_leg, long_leg)
            except Exception:
                pass

        if entry_credit > 0 and current_value > 0:
            if current_value <= entry_credit * (1 - self.config.profit_take_fraction):
                return True, "profit_target"
            if current_value >= entry_credit * self.config.stop_loss_multiple:
                return True, "stop_loss"

        if expiry_date is not None:
            days_left = (expiry_date - self.now_et().date()).days
            if days_left <= self.config.close_days_before_expiry:
                return True, "expiry_exit"

        if decision.signal == "CLOSE":
            hold_minutes = 0.0
            if entry.opened_at:
                hold_minutes = (
                    dt.datetime.fromisoformat(self.timestamp()) - dt.datetime.fromisoformat(entry.opened_at)
                ).total_seconds() / 60.0
            if hold_minutes < self.config.min_hold_minutes_before_trend_exit:
                return False, ""
            return True, "trend_flip"

        return False, ""

    def estimate_close_value(self, entry: SpreadPositionState, underlying: str) -> float:
        short_leg = entry.short_leg
        long_leg = entry.long_leg
        if short_leg and long_leg:
            try:
                close_value, _, _ = self.spread_mark_to_close(short_leg, long_leg)
                return close_value
            except Exception:
                pass
        return self.get_position_market_value(underlying, {underlying: entry})

    def portfolio_risk_snapshot(self, state: dict[str, SpreadPositionState]) -> tuple[float, dict[str, float]]:
        total_risk = 0.0
        by_underlying: dict[str, float] = {}
        for symbol, entry in state.items():
            if entry.last_closed_at is not None:
                continue
            risk = self.estimated_spread_risk(float(entry.entry_credit or 0.0))
            total_risk += risk
            by_underlying[symbol] = by_underlying.get(symbol, 0.0) + risk
        return total_risk, by_underlying

    def can_open_new_position(
        self,
        underlying: str,
        state: dict[str, SpreadPositionState],
        latest: pd.Series | None = None,
        candidate_entry_credit: float | None = None,
        regime: RegimeDecision | None = None,
        spread_type: str | None = None,
    ) -> tuple[bool, str]:
        if not self.in_entry_window():
            return False, "outside_entry_window"
        if latest is not None and not (
            regime is not None
            and regime.regime == "compressed"
            and self.config.allow_compressed_regime_entries
        ):
            vol_ok, vol_reason = self.volatility_allows_entry(latest)
            if not vol_ok:
                return False, vol_reason
        if regime is not None and not regime.regime_allows_entry:
            return False, f"regime_{regime.regime}"
        if regime is not None and spread_type is not None:
            bull_regimes = {"bull_trend"}
            bear_regimes = {"bear_trend"}
            if self.config.allow_neutral_regime_entries:
                bull_regimes.add("neutral")
                bear_regimes.add("neutral")
            if self.config.allow_compressed_regime_entries:
                bull_regimes.add("compressed")
                bear_regimes.add("compressed")
            if spread_type == "bull_put" and regime.regime not in bull_regimes:
                return False, f"regime_mismatch_{regime.regime}"
            if spread_type == "bear_call" and regime.regime not in bear_regimes:
                return False, f"regime_mismatch_{regime.regime}"
        equity = self.get_account_equity()
        if equity > 0 and candidate_entry_credit is not None:
            total_risk, by_underlying = self.portfolio_risk_snapshot(state)
            candidate_risk = self.estimated_spread_risk(candidate_entry_credit)
            if (total_risk + candidate_risk) / equity > self.config.max_portfolio_risk_pct:
                return False, "portfolio_risk_limit"
            if (by_underlying.get(underlying, 0.0) + candidate_risk) / equity > self.config.max_underlying_risk_pct:
                return False, "underlying_risk_limit"
        if self.count_open_option_positions(state) >= self.config.max_open_spreads_total:
            return False, "max_open_spreads"
        if self.get_open_orders_for_underlying(underlying):
            return False, "open_order_exists"
        existing = state.get(underlying)
        if existing and existing.last_closed_at:
            closed_at = dt.datetime.fromisoformat(existing.last_closed_at)
            if (dt.datetime.now() - closed_at).total_seconds() < self.config.cooldown_minutes * 60:
                return False, "cooldown"
        return True, ""

    def close_symbol_position(self, symbol: str, qty: str, limit_price: float | None = None) -> tuple[str | None, str | None]:
        side = OrderSide.BUY if float(qty) < 0 else OrderSide.SELL
        if self.config.exit_order_mode == "limit" and limit_price is not None:
            order = LimitOrderRequest(
                symbol=symbol,
                qty=abs(int(float(qty))),
                side=side,
                time_in_force=TimeInForce.DAY,
                limit_price=round(limit_price, 2),
            )
        else:
            order = MarketOrderRequest(
                symbol=symbol,
                qty=abs(int(float(qty))),
                side=side,
                time_in_force=TimeInForce.DAY,
            )
        submitted = self.trading_client.submit_order(order_data=order)
        print(
            f"{symbol} | Submitted close order qty={qty} | "
            f"exit_mode={self.config.exit_order_mode} | limit_price={limit_price}"
        )
        order_id = str(getattr(submitted, "id", None)) if submitted is not None else None
        fill_status, final_limit = self.wait_for_order_fill(
            order_id,
            limit_price if self.config.exit_order_mode == "limit" else None,
            is_entry=False,
        )
        if fill_status == "FALLBACK":
            market_order = MarketOrderRequest(
                symbol=symbol,
                qty=abs(int(float(qty))),
                side=side,
                time_in_force=TimeInForce.DAY,
            )
            submitted = self.trading_client.submit_order(order_data=market_order)
            order_id = str(getattr(submitted, "id", None)) if submitted is not None else None
            fill_status, _ = self.wait_for_order_fill(order_id, None, is_entry=False)
            self.append_trade_log(
                {
                    "timestamp": self.timestamp(),
                    "event_type": "MARKET_FALLBACK_SUBMIT",
                    "order_id": order_id,
                    "symbol": symbol,
                }
            )
        return order_id, fill_status

    def close_credit_spread(self, entry: SpreadPositionState, limit_price: float | None = None) -> tuple[str | None, str | None]:
        qty = self.spread_contract_qty(entry)
        legs = [
            OptionLegRequest(
                symbol=entry.short_leg,
                ratio_qty=1,
                side=OrderSide.BUY,
                position_intent=PositionIntent.BUY_TO_CLOSE,
            ),
            OptionLegRequest(
                symbol=entry.long_leg,
                ratio_qty=1,
                side=OrderSide.SELL,
                position_intent=PositionIntent.SELL_TO_CLOSE,
            ),
        ]
        if self.config.exit_order_mode == "limit" and limit_price is not None:
            order = LimitOrderRequest(
                order_class=OrderClass.MLEG,
                qty=qty,
                time_in_force=TimeInForce.DAY,
                legs=legs,
                limit_price=round(max(limit_price, 0.01), 2),
            )
        else:
            order = MarketOrderRequest(
                order_class=OrderClass.MLEG,
                qty=qty,
                time_in_force=TimeInForce.DAY,
                legs=legs,
            )
        submitted = self.trading_client.submit_order(order_data=order)
        print(
            f"{entry.underlying} | Submitted spread close | short={entry.short_leg} | "
            f"long={entry.long_leg} | qty={qty} | exit_mode={self.config.exit_order_mode} | "
            f"limit_price={limit_price}"
        )
        order_id = str(getattr(submitted, "id", None)) if submitted is not None else None
        fill_status, _ = self.wait_for_order_fill(
            order_id,
            limit_price if self.config.exit_order_mode == "limit" else None,
            is_entry=False,
        )
        if fill_status == "FALLBACK":
            market_order = MarketOrderRequest(
                order_class=OrderClass.MLEG,
                qty=qty,
                time_in_force=TimeInForce.DAY,
                legs=legs,
            )
            submitted = self.trading_client.submit_order(order_data=market_order)
            order_id = str(getattr(submitted, "id", None)) if submitted is not None else None
            fill_status, _ = self.wait_for_order_fill(order_id, None, is_entry=False)
            self.append_trade_log(
                {
                    "timestamp": self.timestamp(),
                    "event_type": "MARKET_FALLBACK_SUBMIT",
                    "order_id": order_id,
                    "underlying": entry.underlying,
                    "short_leg": entry.short_leg,
                    "long_leg": entry.long_leg,
                }
            )
        return order_id, fill_status

    def fetch_closed_orders(self) -> pd.DataFrame:
        try:
            request = GetOrdersRequest(status=QueryOrderStatus.CLOSED, limit=500, nested=True)
            orders = self.trading_client.get_orders(filter=request)
            rows = [order.__dict__["raw_data"] for order in orders]
            frame = pd.DataFrame(rows)
            if not frame.empty:
                frame.to_csv(self.orders_file, index=False)
            return frame
        except Exception:
            return pd.DataFrame()

    def save_status(self, rows: list[dict[str, Any]]) -> None:
        pd.DataFrame(rows).to_csv(self.status_file, index=False)

    def save_summary(self, rows: list[dict[str, Any]]) -> None:
        account = self.trading_client.get_account()
        closed_orders = self.fetch_closed_orders()
        trade_log = pd.read_csv(self.trade_log_file) if self.trade_log_file.exists() else pd.DataFrame()
        summary = {
            "timestamp": self.timestamp(),
            "underlyings": ",".join(self.config.underlyings),
            "market_open": self.market_is_open(),
            "equity": float(account.equity),
            "last_equity": float(account.last_equity),
            "cash": float(account.cash),
            "buying_power": float(account.buying_power),
            "portfolio_value": float(account.portfolio_value),
            "realized_pnl_today_estimate": self.get_today_realized_pnl_estimate(),
            "tracked_rows": len(rows),
            "closed_orders_count": int(len(closed_orders)),
        }
        state = self.load_state()
        total_risk, by_underlying = self.portfolio_risk_snapshot(state)
        equity = float(account.equity)
        summary["portfolio_risk_dollars"] = float(total_risk)
        summary["portfolio_risk_pct"] = float(total_risk / equity) if equity else 0.0
        for underlying, risk in by_underlying.items():
            summary[f"{underlying.lower()}_risk_dollars"] = float(risk)
            summary[f"{underlying.lower()}_risk_pct"] = float(risk / equity) if equity else 0.0
        if not trade_log.empty:
            closed_trades = trade_log[trade_log["event_type"].astype(str) == "CLOSE"].copy()
            if not closed_trades.empty:
                pnl_series = pd.to_numeric(closed_trades["realized_pnl_estimate"], errors="coerce").fillna(0.0)
                hold_minutes = pd.to_numeric(closed_trades["hold_minutes"], errors="coerce").fillna(0.0)
                summary.update(
                    {
                        "closed_trades": int(len(closed_trades)),
                        "wins": int((pnl_series > 0).sum()),
                        "losses": int((pnl_series < 0).sum()),
                        "win_rate": float((pnl_series > 0).mean()),
                        "net_realized_pnl_estimate": float(pnl_series.sum()),
                        "avg_realized_pnl_estimate": float(pnl_series.mean()),
                        "avg_hold_minutes": float(hold_minutes.mean()),
                        "profit_target_exits": int((closed_trades["close_reason"] == "profit_target").sum()),
                        "stop_loss_exits": int((closed_trades["close_reason"] == "stop_loss").sum()),
                        "expiry_exits": int((closed_trades["close_reason"] == "expiry_exit").sum()),
                        "trend_flip_exits": int((closed_trades["close_reason"] == "trend_flip").sum()),
                    }
                )
            open_trades = trade_log[trade_log["event_type"].astype(str) == "OPEN"].copy()
            if not open_trades.empty:
                summary["avg_entry_credit"] = float(
                    pd.to_numeric(open_trades["entry_credit"], errors="coerce").fillna(0.0).mean()
                )
        pd.DataFrame([summary]).to_csv(self.summary_file, index=False)
        self.insert_account_snapshot(summary)

    def process_underlying(self, underlying: str) -> dict[str, Any]:
        state = self.reconcile_state()
        canceled_orders = self.cancel_stale_orders(underlying)
        if canceled_orders:
            for order_id in canceled_orders:
                self.append_trade_log(
                    {
                        "timestamp": self.timestamp(),
                        "event_type": "CANCEL_STALE",
                        "underlying": underlying,
                        "order_id": order_id,
                    }
                )
        raw_data = self.get_stock_data(underlying)
        if raw_data.empty or "close" not in raw_data.columns:
            raise ValueError(f"No usable stock bars returned for {underlying}")
        data = self.compute_indicators(raw_data)
        if data.empty:
            raise ValueError("Not enough bars to compute indicators")

        latest = data.iloc[-1]
        price = float(latest["close"])
        active_entry = state.get(underlying)
        current_spread_type = None
        if active_entry is not None and active_entry.last_closed_at is None:
            current_spread_type = active_entry.spread_type
        position = self.get_open_spread_position(underlying, state)
        has_position = position is not None
        decision = self.generate_trend_decision(data, current_spread_type if has_position else None)
        regime = self.classify_market_regime(latest)
        self.insert_regime_snapshot(
            {
                "timestamp": self.timestamp(),
                "underlying": underlying,
                "regime": regime.regime,
                "confidence": regime.confidence,
                "regime_allows_entry": regime.regime_allows_entry,
                "reasons": "|".join(regime.reasons),
            }
        )
        force_close, close_reason = self.should_force_close(underlying, state, decision)
        projected_entry_credit = self.config.min_net_credit
        if decision.signal == "OPEN":
            try:
                short_contract, long_contract = self.select_spread_contracts(underlying, price, decision.spread_type)
                short_quote = self.get_latest_option_quote(short_contract.symbol)
                long_quote = self.get_latest_option_quote(long_contract.symbol)
                projected_entry_credit = round(self.quote_mid(short_quote) - self.quote_mid(long_quote), 2)
            except Exception:
                projected_entry_credit = self.config.min_net_credit
        can_open, blocked_reason = self.can_open_new_position(
            underlying,
            state,
            latest,
            projected_entry_credit,
            regime,
            decision.spread_type,
        )

        print(
            f"{dt.datetime.now()} | {underlying} | price={price:.2f} | "
            f"RSI={float(latest['RSI']):.2f} | "
            f"SMA10={float(latest['SMA_FAST']):.2f} | "
            f"SMA20={float(latest['SMA_SLOW']):.2f} | "
            f"BB=({float(latest['BB_LOWER']):.2f},{float(latest['BB_UPPER']):.2f}) | "
            f"MACD={float(latest['MACD']):.4f}/{float(latest['MACD_SIGNAL']):.4f} | "
            f"MOM={float(latest['MOMENTUM']):.4f} | "
            f"slope={float(latest['TRENDLINE_SLOPE']):.4f} | "
            f"regime={regime.regime} | regime_ok={regime.regime_allows_entry} | "
            f"signal={decision.signal} | spread={decision.spread_type} | "
            f"scores={decision.bull_score}/{decision.bear_score} | "
            f"reasons={','.join(decision.reasons) or 'none'} | "
            f"close_rule={close_reason or 'none'} | "
            f"entry_gate={blocked_reason or 'open'} | has_pos={has_position}"
        )

        short_leg = None
        long_leg = None
        entry_credit = None
        entry_order_id = None
        entry_fill_status = None
        exit_order_id = None
        exit_fill_status = None
        if decision.signal == "OPEN" and not has_position and can_open:
            short_leg, long_leg, entry_credit, entry_order_id, entry_fill_status = self.submit_credit_spread(
                underlying,
                decision.spread_type,
                price,
            )
            expiry_date = self.extract_expiry_from_symbol(short_leg)
            state[underlying] = SpreadPositionState(
                underlying=underlying,
                opened_at=self.timestamp(),
                spread_type=decision.spread_type,
                short_leg=short_leg,
                long_leg=long_leg,
                entry_credit=entry_credit if entry_credit is not None else self.estimate_entry_credit(short_leg, long_leg),
                expiry_date=expiry_date.isoformat() if expiry_date else None,
                entry_order_id=entry_order_id,
                entry_order_status=entry_fill_status or self.get_order_status(entry_order_id),
            )
            self.save_state(state)
            self.append_trade_log(
                {
                    "timestamp": self.timestamp(),
                    "event_type": "OPEN",
                    "underlying": underlying,
                    "spread_type": decision.spread_type,
                    "short_leg": short_leg,
                    "long_leg": long_leg,
                    "entry_credit": state[underlying].entry_credit,
                    "expiry_date": state[underlying].expiry_date,
                    "entry_order_id": entry_order_id,
                    "entry_fill_status": entry_fill_status,
                    "bull_score": decision.bull_score,
                    "bear_score": decision.bear_score,
                    "reasons": "|".join(decision.reasons),
                }
            )
            self.append_alert(
                "INFO",
                f"Opened {decision.spread_type} on {underlying}",
                underlying=underlying,
                spread_type=decision.spread_type,
                short_leg=short_leg,
                long_leg=long_leg,
                entry_credit=state[underlying].entry_credit,
                entry_order_id=entry_order_id,
                entry_fill_status=entry_fill_status,
            )
        elif has_position and force_close:
            entry = state.get(underlying)
            if entry is None:
                raise RuntimeError(f"Missing persisted spread state for {underlying}")
            live_positions = self.get_live_positions_for_entry(entry)
            if not live_positions and entry.last_closed_at is not None:
                return {
                    "timestamp": self.timestamp(),
                    "underlying": underlying,
                    "price": price,
                    "rsi": float(latest["RSI"]),
                    "sma_fast": float(latest["SMA_FAST"]),
                    "sma_slow": float(latest["SMA_SLOW"]),
                    "bb_upper": float(latest["BB_UPPER"]),
                    "bb_lower": float(latest["BB_LOWER"]),
                    "bb_width": float(latest["BB_WIDTH"]),
                    "macd": float(latest["MACD"]),
                    "macd_signal": float(latest["MACD_SIGNAL"]),
                    "momentum": float(latest["MOMENTUM"]),
                    "realized_vol": float(latest["REALIZED_VOL"]),
                    "trendline_slope": float(latest["TRENDLINE_SLOPE"]),
                    "regime": regime.regime,
                    "regime_confidence": regime.confidence,
                    "regime_allows_entry": regime.regime_allows_entry,
                    "signal": "HOLD",
                    "spread_type": "none",
                    "bull_score": decision.bull_score,
                    "bear_score": decision.bear_score,
                    "reasons": "|".join(decision.reasons),
                    "close_rule": close_reason or None,
                    "entry_gate": "already_closed",
                    "has_position": False,
                    "position_symbol": None,
                    "short_leg": entry.short_leg,
                    "long_leg": entry.long_leg,
                    "entry_credit": entry.entry_credit,
                    "entry_order_id": entry.entry_order_id,
                    "entry_fill_status": entry.entry_order_status,
                    "exit_order_id": entry.exit_order_id,
                    "exit_fill_status": entry.exit_order_status,
                    "projected_risk": None,
                    "canceled_stale_orders": "|".join(canceled_orders) if canceled_orders else None,
                }
            if self.has_working_exit_order(entry):
                return {
                    "timestamp": self.timestamp(),
                    "underlying": underlying,
                    "price": price,
                    "rsi": float(latest["RSI"]),
                    "sma_fast": float(latest["SMA_FAST"]),
                    "sma_slow": float(latest["SMA_SLOW"]),
                    "bb_upper": float(latest["BB_UPPER"]),
                    "bb_lower": float(latest["BB_LOWER"]),
                    "bb_width": float(latest["BB_WIDTH"]),
                    "macd": float(latest["MACD"]),
                    "macd_signal": float(latest["MACD_SIGNAL"]),
                    "momentum": float(latest["MOMENTUM"]),
                    "realized_vol": float(latest["REALIZED_VOL"]),
                    "trendline_slope": float(latest["TRENDLINE_SLOPE"]),
                    "regime": regime.regime,
                    "regime_confidence": regime.confidence,
                    "regime_allows_entry": regime.regime_allows_entry,
                    "signal": "HOLD",
                    "spread_type": "close_pending",
                    "bull_score": decision.bull_score,
                    "bear_score": decision.bear_score,
                    "reasons": "|".join(decision.reasons),
                    "close_rule": close_reason or None,
                    "entry_gate": "exit_order_pending",
                    "has_position": has_position,
                    "position_symbol": getattr(position, "symbol", None),
                    "short_leg": entry.short_leg,
                    "long_leg": entry.long_leg,
                    "entry_credit": entry.entry_credit,
                    "entry_order_id": entry.entry_order_id,
                    "entry_fill_status": entry.entry_order_status,
                    "exit_order_id": entry.exit_order_id,
                    "exit_fill_status": entry.exit_order_status,
                    "projected_risk": None,
                    "canceled_stale_orders": "|".join(canceled_orders) if canceled_orders else None,
                }
            estimated_close_value = self.estimate_close_value(entry, underlying)
            entry_credit_value = float(entry.entry_credit or 0.0)
            opened_at = entry.opened_at
            hold_minutes = None
            if opened_at:
                hold_minutes = (
                    dt.datetime.fromisoformat(self.timestamp()) - dt.datetime.fromisoformat(opened_at)
                ).total_seconds() / 60.0
            exit_limit = estimated_close_value + self.config.exit_debit_offset if self.config.exit_order_mode == "limit" else None
            if len(live_positions) >= 2:
                exit_order_id, exit_fill_status = self.close_credit_spread(entry, exit_limit)
            elif len(live_positions) == 1:
                residual_position = next(iter(live_positions.values()))
                exit_order_id, exit_fill_status = self.close_symbol_position(
                    residual_position.symbol,
                    residual_position.qty,
                    exit_limit,
                )
            else:
                return {
                    "timestamp": self.timestamp(),
                    "underlying": underlying,
                    "price": price,
                    "rsi": float(latest["RSI"]),
                    "sma_fast": float(latest["SMA_FAST"]),
                    "sma_slow": float(latest["SMA_SLOW"]),
                    "bb_upper": float(latest["BB_UPPER"]),
                    "bb_lower": float(latest["BB_LOWER"]),
                    "bb_width": float(latest["BB_WIDTH"]),
                    "macd": float(latest["MACD"]),
                    "macd_signal": float(latest["MACD_SIGNAL"]),
                    "momentum": float(latest["MOMENTUM"]),
                    "realized_vol": float(latest["REALIZED_VOL"]),
                    "trendline_slope": float(latest["TRENDLINE_SLOPE"]),
                    "regime": regime.regime,
                    "regime_confidence": regime.confidence,
                    "regime_allows_entry": regime.regime_allows_entry,
                    "signal": "HOLD",
                    "spread_type": "close_missing_legs",
                    "bull_score": decision.bull_score,
                    "bear_score": decision.bear_score,
                    "reasons": "|".join(decision.reasons),
                    "close_rule": close_reason or None,
                    "entry_gate": "no_live_leg",
                    "has_position": False,
                    "position_symbol": None,
                    "short_leg": entry.short_leg,
                    "long_leg": entry.long_leg,
                    "entry_credit": entry.entry_credit,
                    "entry_order_id": entry.entry_order_id,
                    "entry_fill_status": entry.entry_order_status,
                    "exit_order_id": entry.exit_order_id,
                    "exit_fill_status": entry.exit_order_status,
                    "projected_risk": None,
                    "canceled_stale_orders": "|".join(canceled_orders) if canceled_orders else None,
                }
            if underlying in state:
                self.append_trade_log(
                    {
                        "timestamp": self.timestamp(),
                        "event_type": "CLOSE",
                        "underlying": underlying,
                        "spread_type": entry.spread_type,
                        "short_leg": entry.short_leg,
                        "long_leg": entry.long_leg,
                        "entry_credit": entry_credit_value,
                        "estimated_close_value": estimated_close_value,
                        "realized_pnl_estimate": round(entry_credit_value - estimated_close_value, 2),
                        "close_reason": close_reason,
                        "opened_at": opened_at,
                        "entry_order_id": entry.entry_order_id,
                        "exit_order_id": exit_order_id,
                        "exit_fill_status": exit_fill_status,
                        "hold_minutes": round(hold_minutes, 2) if hold_minutes is not None else None,
                    }
                )
                self.append_alert(
                    "INFO",
                    f"Closed spread on {underlying} via {close_reason}",
                    underlying=underlying,
                    spread_type=entry.spread_type,
                    short_leg=entry.short_leg,
                    long_leg=entry.long_leg,
                    close_reason=close_reason,
                    exit_order_id=exit_order_id,
                    exit_fill_status=exit_fill_status,
                    realized_pnl_estimate=round(entry_credit_value - estimated_close_value, 2),
                )
                state[underlying].close_reason = close_reason
                state[underlying].closed_position_symbol = getattr(position, "symbol", None)
                state[underlying].exit_order_id = exit_order_id
                state[underlying].exit_order_status = exit_fill_status or self.get_order_status(exit_order_id)
                if str(state[underlying].exit_order_status or "").upper() in {"FILLED", "PARTIALLY_FILLED"}:
                    state[underlying].last_closed_at = self.timestamp()
                self.save_state(state)

        return {
            "timestamp": self.timestamp(),
            "underlying": underlying,
            "price": price,
            "rsi": float(latest["RSI"]),
            "sma_fast": float(latest["SMA_FAST"]),
            "sma_slow": float(latest["SMA_SLOW"]),
            "bb_upper": float(latest["BB_UPPER"]),
            "bb_lower": float(latest["BB_LOWER"]),
            "bb_width": float(latest["BB_WIDTH"]),
            "macd": float(latest["MACD"]),
            "macd_signal": float(latest["MACD_SIGNAL"]),
            "momentum": float(latest["MOMENTUM"]),
            "realized_vol": float(latest["REALIZED_VOL"]),
            "trendline_slope": float(latest["TRENDLINE_SLOPE"]),
            "regime": regime.regime,
            "regime_confidence": regime.confidence,
            "regime_allows_entry": regime.regime_allows_entry,
            "signal": decision.signal,
            "spread_type": decision.spread_type,
            "bull_score": decision.bull_score,
            "bear_score": decision.bear_score,
            "reasons": "|".join(decision.reasons),
            "close_rule": close_reason or None,
            "entry_gate": blocked_reason or None,
            "has_position": has_position,
            "position_symbol": getattr(position, "symbol", None),
            "short_leg": short_leg,
            "long_leg": long_leg,
            "entry_credit": entry_credit,
            "entry_order_id": entry_order_id,
            "entry_fill_status": entry_fill_status,
            "exit_order_id": exit_order_id,
            "exit_fill_status": exit_fill_status,
            "projected_risk": self.estimated_spread_risk(projected_entry_credit) if decision.signal == "OPEN" else None,
            "canceled_stale_orders": "|".join(canceled_orders) if canceled_orders else None,
        }

    def run(self) -> None:
        self.acquire_lock()
        self.ensure_account_access()
        self.reconcile_state()
        while True:
            rows: list[dict[str, Any]] = []
            realized_today = self.get_today_realized_pnl_estimate()

            if not self.market_is_open():
                print(f"{dt.datetime.now()} | CreditSpreads | Market closed. Waiting...")
                self.save_status(rows)
                self.save_summary(rows)
                time.sleep(self.config.poll_seconds)
                continue

            if realized_today <= -self.config.max_daily_loss:
                print(f"{dt.datetime.now()} | CreditSpreads | Daily loss limit hit: {realized_today:.2f}. Paused.")
                self.save_status(rows)
                self.save_summary(rows)
                time.sleep(self.config.poll_seconds)
                continue

            for underlying in self.config.underlyings:
                try:
                    rows.append(self.process_underlying(underlying))
                except Exception as exc:
                    print(f"{dt.datetime.now()} | {underlying} | ERROR | {exc}")
                    self.append_alert(
                        "ERROR",
                        f"{underlying} processing failed",
                        underlying=underlying,
                        error=str(exc),
                    )
                    rows.append(
                        {
                            "timestamp": self.timestamp(),
                            "underlying": underlying,
                            "signal": "ERROR",
                            "reasons": str(exc),
                        }
                    )

            self.save_status(rows)
            self.save_summary(rows)
            time.sleep(self.config.poll_seconds)


def main() -> None:
    bot = CreditSpreadBot.from_runtime_config()
    bot.run()


if __name__ == "__main__":
    main()
