"""Validated configuration for the Robinhood execution core.

Robinhood has no broker-provided paper-trading product; "paper" execution is
this app's own local fill simulation (``QT_RH_SIMULATED``, on by default). A
live account additionally requires ``QT_LIVE_TRADING_CONFIRMED`` to be set to
the exact confirmation phrase, so live trading can never be enabled by
copying a paper config and changing one value.
"""

from __future__ import annotations

import ipaddress
import os
import re
from dataclasses import dataclass
from datetime import time, timedelta
from decimal import Decimal
from pathlib import Path

RH_ACCOUNT_PATTERN = re.compile(r"^[A-Za-z0-9_-]{3,64}$")
LIVE_TRADING_CONFIRMATION_PHRASE = "I_ACCEPT_LIVE_TRADING_RISK"


@dataclass(frozen=True)
class CoreConfig:
    selected_account: str = ""
    allowed_symbols: frozenset[str] = frozenset({"SPY", "QQQ", "IWM"})
    trading_class_allowlist: frozenset[str] = frozenset({"SPY", "QQQ", "IWM"})
    state_db_path: Path = Path.home() / ".quickytrade" / "core-submissions.sqlite3"
    service_token: str = ""
    rh_username: str = ""
    rh_password: str = ""
    rh_mfa_secret: str = ""
    rh_pickle_path: Path | None = None
    rh_account_number: str = ""
    rh_simulated: bool = True
    http_host: str = "127.0.0.1"
    http_port: int = 8765
    request_timeout_seconds: float = 8.0
    acknowledgement_timeout_seconds: float = 5.0
    max_quote_age: timedelta = timedelta(seconds=3)
    max_slippage_dollars: Decimal = Decimal("0.05")
    max_slippage_percent: Decimal = Decimal("0.05")
    max_option_spread_dollars: Decimal = Decimal("0.25")
    max_option_spread_percent: Decimal = Decimal("0.20")
    max_contract_premium_dollars: Decimal = Decimal("500")
    max_contracts_per_order: int = 50
    # Minimum acceptable option premium (per share, i.e. the quoted mid) for a
    # NEW entry. Sub-dollar 0DTE premium makes per-contract commission a
    # dominant share of gross P&L, and one tick is a double-digit percentage
    # of the position, so the configured take-profit/stop percentages cannot be
    # expressed accurately at that price. Blocks with PREMIUM_BELOW_MINIMUM
    # rather than silently accepting economics the policy cannot express.
    # Entries only -- never applied to a close, protection leg, or trail.
    min_entry_premium: Decimal = Decimal("0.40")
    # How far the option's mid may move between the quote that determined the
    # strike, the size, and every protection level, and the re-validation
    # immediately before placeOrder. Expressed against the order's own limit
    # price. A larger move blocks rather than submitting a trade whose size and
    # protection were derived from a price that no longer exists.
    max_entry_quote_drift_percent: Decimal = Decimal("0.25")
    # Declaration-only: the per-trade capital budget the operator intends to
    # inject with each open (from the Node connection profile's
    # capital_per_trade_dollars). The core never sizes from this value -- it
    # exists so a budget that could never bind, because
    # max_contracts_per_order is still at its configured default of 50, is
    # rejected at startup instead of silently producing capped orders.
    expected_capital_per_trade_dollars: Decimal | None = None
    max_signal_age: timedelta = timedelta(minutes=5)
    max_signal_future_skew: timedelta = timedelta(seconds=30)
    exchange_timezone: str = "America/New_York"
    same_day_entry_cutoff: time = time(15, 30)
    # Exactly one strike-selection algorithm is active at a time -- this is a
    # single enum field, not three independent toggles, specifically so
    # "PREMIUM range" and "fixed listed-strike rank" can never both apply to
    # the same order. PREMIUM/DELTA scan strike_candidate_count listed strikes
    # around ATM and pick whichever lands the metric closest to the
    # lo/hi range's midpoint (see choose_strike_by_target_range).
    # LISTED_OFFSET skips that scan entirely and takes one fixed listed strike
    # by rank -- see strike_listed_offset_rank below.
    strike_target_metric: str = "PREMIUM"
    strike_target_lo: Decimal = Decimal("1.00")
    strike_target_hi: Decimal = Decimal("2.50")
    strike_candidate_count: int = 5
    # Only consulted when strike_target_metric is LISTED_OFFSET. Signed listed-
    # strike rank relative to ATM: 0 = ATM, positive = OTM by that many listed
    # strikes, negative = ITM by that many (calls: higher strike is more OTM;
    # puts: lower strike is more OTM -- see selection.choose_listed_strike,
    # which this field's value is passed straight into as `offset`). Bounded
    # to the ITM3..OTM3 range the operator actually asked for.
    strike_listed_offset_rank: int = 0
    live_account_allowlist: frozenset[str] = frozenset()
    live_trading_confirmed: bool = False
    # --- Daily risk circuit breakers -----------------------------------
    # These bound how much a bad day can compound while the operator is not
    # watching. Every one of them gates *opens only*: a close, a flatten, and
    # protection placement must never be blocked by a risk limit, because the
    # entire point of hitting a limit is to still be able to get out of what
    # is already on. None disables the individual check.
    #
    # Concurrent open positions allowed before new opens are refused.
    max_concurrent_positions: int | None = None
    # Today's realized loss (a positive dollar magnitude) at which new opens
    # stop for the rest of the exchange-local day.
    daily_loss_limit_dollars: Decimal | None = None
    # Count of today's losing closed positions at which new opens stop.
    max_daily_losing_trades: int | None = None
    # How often the background reconciliation sweep re-runs (see __main__.py).
    reconciliation_interval_seconds: float = 45.0
    # Robinhood has no broker-side option stop orders. Synthetic stops therefore
    # need a latency budget independent of the heavier reconciliation sweep.
    synthetic_stop_interval_seconds: float = 1.0

    def validate(self) -> None:
        _require_loopback(self.http_host, "HTTP host")
        if not self.selected_account:
            raise ValueError("A selected account is required")
        if not is_rh_account(self.selected_account) or self.selected_account.startswith("not-"):
            raise ValueError("The selected account must be a valid Robinhood account identifier")
        if not self.rh_simulated:
            if not self.live_trading_confirmed:
                raise ValueError(
                    "Live Robinhood trading selected but live trading is not confirmed; set "
                    f"QT_LIVE_TRADING_CONFIRMED={LIVE_TRADING_CONFIRMATION_PHRASE} to enable it"
                )
            if not self.live_account_allowlist:
                raise ValueError("A live account allowlist is required when live trading is confirmed")
            if self.selected_account not in self.live_account_allowlist:
                raise ValueError("The selected account must be in the exact live allowlist")
            if any(
                account != account.strip() or not is_rh_account(account) for account in self.live_account_allowlist
            ):
                raise ValueError("Live account allowlist entries must be exact Robinhood account identifiers")
        if not self.allowed_symbols:
            raise ValueError("At least one underlying symbol must be allowlisted")
        if not self.trading_class_allowlist:
            raise ValueError("At least one option trading class must be allowlisted")
        if len(self.service_token.encode("utf-8")) < 32:
            raise ValueError("The loopback service token must contain at least 32 bytes")
        if (
            isinstance(self.max_contracts_per_order, bool)
            or not isinstance(self.max_contracts_per_order, int)
            or self.max_contracts_per_order < 1
        ):
            raise ValueError("max_contracts_per_order must be a positive integer safety ceiling")
        if self.max_concurrent_positions is not None and (
            isinstance(self.max_concurrent_positions, bool) or self.max_concurrent_positions < 1
        ):
            raise ValueError("max_concurrent_positions must be a positive integer when set")
        if self.max_daily_losing_trades is not None and (
            isinstance(self.max_daily_losing_trades, bool) or self.max_daily_losing_trades < 1
        ):
            raise ValueError("max_daily_losing_trades must be a positive integer when set")
        if self.daily_loss_limit_dollars is not None and self.daily_loss_limit_dollars <= 0:
            # Expressed as a positive magnitude; the engine compares it
            # against a negative realized P&L. A zero or negative limit would
            # halt every open forever, which is a configuration mistake, not a
            # risk policy.
            raise ValueError("daily_loss_limit_dollars must be a positive dollar magnitude when set")
        if self.max_quote_age.total_seconds() <= 0:
            raise ValueError("max_quote_age must be positive")
        if self.max_slippage_dollars < 0 or self.max_slippage_percent < 0:
            raise ValueError("Slippage caps cannot be negative")
        if self.max_option_spread_dollars <= 0 or self.max_option_spread_percent <= 0:
            raise ValueError("Option spread limits must be positive")
        if self.max_contract_premium_dollars <= 0:
            raise ValueError("Contract premium cap must be positive")
        if self.max_signal_age.total_seconds() <= 0 or self.max_signal_future_skew.total_seconds() < 0:
            raise ValueError("Signal age and future-skew bounds are invalid")
        if not 1 <= self.http_port <= 65535:
            raise ValueError("HTTP port is invalid")
        if self.strike_target_metric not in {"DELTA", "PREMIUM", "LISTED_OFFSET"}:
            raise ValueError("strike_target_metric must be DELTA, PREMIUM, or LISTED_OFFSET")
        if not self.strike_target_lo.is_finite() or not self.strike_target_hi.is_finite():
            raise ValueError("strike_target_lo/hi must be finite")
        if self.strike_target_lo <= 0 or self.strike_target_hi <= 0:
            raise ValueError("strike_target_lo/hi must be positive")
        if self.strike_target_lo > self.strike_target_hi:
            raise ValueError("strike_target_lo must not exceed strike_target_hi")
        if self.strike_target_metric == "DELTA" and self.strike_target_hi > 1:
            raise ValueError("strike_target_hi must be at most 1 when strike_target_metric is DELTA")
        if (
            isinstance(self.strike_listed_offset_rank, bool)
            or not isinstance(self.strike_listed_offset_rank, int)
            or not -3 <= self.strike_listed_offset_rank <= 3
        ):
            raise ValueError("strike_listed_offset_rank must be an integer from -3 (ITM3) through 3 (OTM3)")
        if isinstance(self.strike_candidate_count, bool) or not isinstance(self.strike_candidate_count, int):
            raise ValueError("strike_candidate_count must be an integer")
        if not 1 <= self.strike_candidate_count <= 50:
            raise ValueError("strike_candidate_count must be from 1 through 50")
        if self.reconciliation_interval_seconds <= 0:
            raise ValueError("reconciliation_interval_seconds must be positive")
        if self.synthetic_stop_interval_seconds <= 0:
            raise ValueError("synthetic_stop_interval_seconds must be positive")
        if self.min_entry_premium < 0:
            raise ValueError("min_entry_premium must not be negative")
        if not 0 < self.max_entry_quote_drift_percent <= 1:
            raise ValueError("max_entry_quote_drift_percent must be greater than 0 and at most 1")
        if isinstance(self.max_contracts_per_order, bool) or not isinstance(self.max_contracts_per_order, int):
            raise ValueError("max_contracts_per_order must be an integer")
        if self.max_contracts_per_order < 1:
            raise ValueError("max_contracts_per_order must be at least 1")
        if self.expected_capital_per_trade_dollars is not None:
            if self.expected_capital_per_trade_dollars <= 0:
                raise ValueError("expected_capital_per_trade_dollars must be positive")
            affordable = int(self.expected_capital_per_trade_dollars / (self.min_entry_premium * 100)) \
                if self.min_entry_premium > 0 else self.max_contracts_per_order
            if affordable > self.max_contracts_per_order:
                raise ValueError(
                    "expected_capital_per_trade_dollars "
                    f"({self.expected_capital_per_trade_dollars}) could fund up to {affordable} contracts at the "
                    f"minimum entry premium, but max_contracts_per_order is {self.max_contracts_per_order}. "
                    "Set QT_MAX_CONTRACTS_PER_ORDER explicitly in this core's own environment so the effective "
                    "ceiling does not depend on how the core was launched."
                )

    @classmethod
    def from_environment(cls) -> CoreConfig:
        account = os.environ.get("QT_RH_ACCOUNT") or os.environ.get("ROBINHOOD_ACCOUNT_NUMBER")
        if not account:
            account = os.environ.get("QT_ACCOUNT", "RH_PAPER_SIM")

        live_allowlist = _csv("QT_RH_LIVE_ACCOUNT_ALLOWLIST")
        pickle_str = os.environ.get("QT_RH_PICKLE_PATH") or os.environ.get("ROBINHOOD_PICKLE_PATH")
        pickle_path = Path(pickle_str).expanduser() if pickle_str else (Path.home() / ".tokens" / "robinhood.pickle")

        rh_simulated = os.environ.get("QT_RH_SIMULATED", "true").lower().strip() in ("true", "1", "yes")

        config = cls(
            rh_username=os.environ.get("ROBINHOOD_USERNAME") or os.environ.get("robin_username", ""),
            rh_password=os.environ.get("ROBINHOOD_PASSWORD") or os.environ.get("robin_password", ""),
            rh_mfa_secret=os.environ.get("ROBINHOOD_MFA") or os.environ.get("robin_mfa", ""),
            rh_pickle_path=pickle_path,
            rh_account_number=account,
            rh_simulated=rh_simulated,
            selected_account=account,
            live_account_allowlist=frozenset(live_allowlist),
            live_trading_confirmed=os.environ.get("QT_LIVE_TRADING_CONFIRMED", "") == LIVE_TRADING_CONFIRMATION_PHRASE,
            allowed_symbols=frozenset(_csv("QT_ALLOWED_SYMBOLS") or ("SPY", "QQQ", "IWM")),
            trading_class_allowlist=frozenset(_csv("QT_TRADING_CLASS_ALLOWLIST") or ("SPY", "QQQ", "IWM")),
            state_db_path=Path(os.environ.get(
                "QT_CORE_STATE_DB",
                str(Path.home() / ".quickytrade" / "core-submissions.sqlite3"),
            )).expanduser(),
            service_token=os.environ.get("QT_CORE_TOKEN", ""),
            http_host=os.environ.get("QT_CORE_HTTP_HOST", "127.0.0.1"),
            http_port=int(os.environ.get("QT_CORE_HTTP_PORT", "8765")),
            strike_target_metric=os.environ.get("QT_STRIKE_TARGET_METRIC", "PREMIUM"),
            strike_target_lo=Decimal(os.environ.get("QT_STRIKE_TARGET_LO", "1.00")),
            strike_target_hi=Decimal(os.environ.get("QT_STRIKE_TARGET_HI", "2.50")),
            strike_candidate_count=int(os.environ.get("QT_STRIKE_CANDIDATE_COUNT", "5")),
            strike_listed_offset_rank=int(os.environ.get("QT_STRIKE_LISTED_OFFSET_RANK", "0")),
            max_contracts_per_order=int(os.environ.get("QT_MAX_CONTRACTS_PER_ORDER", "50")),
            min_entry_premium=Decimal(os.environ.get("QT_MIN_ENTRY_PREMIUM", "0.40")),
            max_option_spread_dollars=Decimal(os.environ.get("QT_MAX_OPTION_SPREAD_DOLLARS", "0.25")),
            max_option_spread_percent=Decimal(os.environ.get("QT_MAX_OPTION_SPREAD_PERCENT", "0.20")),
            max_contract_premium_dollars=Decimal(os.environ.get("QT_MAX_CONTRACT_PREMIUM_DOLLARS", "500")),
            max_entry_quote_drift_percent=Decimal(os.environ.get("QT_MAX_ENTRY_QUOTE_DRIFT_PERCENT", "0.25")),
            expected_capital_per_trade_dollars=(
                Decimal(os.environ["QT_EXPECTED_CAPITAL_PER_TRADE_DOLLARS"])
                if os.environ.get("QT_EXPECTED_CAPITAL_PER_TRADE_DOLLARS") else None
            ),
            reconciliation_interval_seconds=float(os.environ.get("QT_RECONCILE_INTERVAL_SECONDS", "45")),
            synthetic_stop_interval_seconds=float(os.environ.get("QT_SYNTHETIC_STOP_INTERVAL_SECONDS", "1")),
            max_concurrent_positions=_optional_int("QT_MAX_CONCURRENT_POSITIONS"),
            daily_loss_limit_dollars=_optional_decimal("QT_DAILY_LOSS_LIMIT_DOLLARS"),
            max_daily_losing_trades=_optional_int("QT_MAX_DAILY_LOSING_TRADES"),
            same_day_entry_cutoff=_time_env("QT_SAME_DAY_ENTRY_CUTOFF", time(15, 30)),
        )
        config.validate()
        return config


def _optional_int(name: str) -> int | None:
    """An optional positive-integer limit. Unset means "no limit"; a value
    that is present but unparseable is an error rather than a silent None --
    a risk ceiling that quietly disabled itself because of a typo is worse
    than one that refuses to start.
    """
    raw = os.environ.get(name, "").strip()
    if not raw:
        return None
    try:
        return int(raw)
    except ValueError as error:
        raise ValueError(f"{name} must be a positive integer when set") from error


def _time_env(name: str, default: time) -> time:
    """An operator-overridable HH:MM cutoff, in the exchange's local time
    (see exchange_timezone). Unset keeps the safe default (15:30); a value
    that is present but unparseable is an error rather than a silent
    fallback -- a mistyped override should never quietly re-enable the
    default cutoff nor quietly disable it.
    """
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    try:
        hour_str, minute_str = raw.split(":", 1)
        return time(int(hour_str), int(minute_str))
    except (ValueError, TypeError) as error:
        raise ValueError(f"{name} must be an HH:MM time when set") from error


def _optional_decimal(name: str) -> Decimal | None:
    raw = os.environ.get(name, "").strip()
    if not raw:
        return None
    try:
        return Decimal(raw)
    except (ArithmeticError, ValueError) as error:
        raise ValueError(f"{name} must be a decimal dollar amount when set") from error


def _csv(name: str) -> tuple[str, ...]:
    return tuple(part.strip() for part in os.environ.get(name, "").split(",") if part.strip())


def _require_loopback(value: str, label: str) -> None:
    if value.lower() == "localhost":
        return
    try:
        if ipaddress.ip_address(value).is_loopback:
            return
    except ValueError:
        pass
    raise ValueError(f"{label} must be a numeric loopback address or localhost")


def is_rh_account(value: str) -> bool:
    return isinstance(value, str) and RH_ACCOUNT_PATTERN.fullmatch(value) is not None
