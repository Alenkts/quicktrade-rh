"""Robinhood Broker Transport for QuickyTrade.

Implements the BrokerTransport protocol for Robinhood via robin_stocks,
supporting both real accounts and safe simulated paper execution against
live market data.

Three Robinhood-specific facts shape this module, and none of them are true
of IBKR:

1. **No option stop orders.** robin_stocks exposes no stop/stop-limit order
   helper for options. A stop is therefore *synthetic*: at submission time
   nothing is sent to the broker at all, and
   ``ExecutionEngine.run_synthetic_stop_supervisor`` holds the trigger in
   ``broker_protection_orders.trigger_price`` and only sends a marketable
   limit SELL once a fresh bid actually breaches it. The previous behaviour
   -- delegating to ``place_limit_order`` and discarding ``trigger_price`` --
   sent a SELL limit deliberately priced *below* the market (the engine
   derives it as trigger minus slippage), which fills instantly and flattens
   the position the moment protection is placed. That is why this path now
   refuses to place anything.
2. **No one-cancels-all.** ``oca_group`` cannot be honoured. A filled
   take-profit does not cancel its paired stop; the app must cancel it and
   confirm the cancellation.
3. **No fill callback stream.** There is no ``execDetails`` equivalent, so
   ``reconcile()`` below polls ``rh.get_all_option_orders()`` and writes the
   executions into ``ExecutionLedger`` itself. Without it every protection
   leg would rest at ``SUBMITTED`` forever and every management transition
   would be inert.

Fabricated fallback quotes and unverified logins exist **only** on the
``config.rh_simulated`` branch; in live mode both raise instead.
"""

from __future__ import annotations

import builtins
import getpass
import hashlib
import logging
import threading
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from .config import CoreConfig
from .domain import (
    BrokerAcknowledgement,
    BrokerAmbiguousError,
    BrokerDefinitiveError,
    CancelAcknowledgement,
    LimitOrderRequest,
    OptionChain,
    Position,
    PriceIncrement,
    QualifiedContract,
    Quote,
    Readiness,
    StopLimitOrderRequest,
    WorkingOrder,
)
from .execution_ledger import CommissionRecord, ExecutionLedger, ExecutionRecord
from .options import build_occ_symbol, parse_occ_symbol
from .protection import SYNTHETIC_STOP_ORDER_ID_PREFIX

logger = logging.getLogger(__name__)

try:
    import robin_stocks.robinhood as rh
    _ROBIN_STOCKS_AVAILABLE = True
except ImportError:
    _ROBIN_STOCKS_AVAILABLE = False
    rh = None

try:
    import pyotp
    _PYOTP_AVAILABLE = True
except ImportError:
    _PYOTP_AVAILABLE = False
    pyotp = None

_ET = ZoneInfo("America/New_York")

# Robinhood option order states that are terminal-with-no-fill. Used only to
# skip polling work, never to infer that a fill did or did not happen -- that
# always comes from the order's own `executions` array.
_RH_NO_FILL_STATES = frozenset({"cancelled", "canceled", "rejected", "failed", "voided"})


def _stable_con_id(key: str) -> int:
    """Process-stable synthetic contract id.

    Python's builtin ``hash()`` of a str is salted per process
    (PYTHONHASHSEED), so ``abs(hash(occ)) % 100_000_000`` produced a *different*
    con_id for the same option after every restart. con_id is persisted in
    ``broker_submissions.contract_json`` and is the join key for position
    verification, execution attribution, and the contract-scoped
    cancel-ambiguity gate, so a restart silently broke all three. sha256 is
    stable across processes and machines.
    """
    digest = hashlib.sha256(key.encode("utf-8")).digest()
    return int.from_bytes(digest[:6], "big") % 100_000_000


def _to_order_id(value: Any) -> int | str | None:
    """Mirror ``engine._to_order_id`` exactly (duplicated rather than
    imported, to avoid rh_transport depending on the orchestration module).

    ``ExecutionEngine.reconcile_protection_legs`` and
    ``_raw_submitted_protection_by_group`` look up a protection leg's fill
    evidence via ``executions_for_order_identity(order_id=_to_order_id(leg
    ["broker_order_id"]))`` whenever the leg carries no ``perm_id`` -- which
    is always, on Robinhood (this transport never returns one). Every
    execution row recorded here must therefore carry the identical
    conversion of the same broker order id, or that lookup can never match
    and a filled protection leg would never resolve to FILLED.
    """
    if value is None:
        return None
    text = str(value).strip()
    return int(text) if text.isdigit() else text


def _decimal_or_none(value: Any) -> Decimal | None:
    if value is None or value == "":
        return None
    try:
        parsed = Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError):
        return None
    return parsed if parsed.is_finite() else None


@dataclass
class _SimulatedOrder:
    order_id: str
    account: str
    contract: QualifiedContract
    action: str
    quantity: int
    limit_price: Decimal
    order_ref: str
    status: str
    created_at: datetime
    filled_at: datetime | None = None
    trigger_price: Decimal | None = None
    oca_group: str = ""


class RobinhoodTransport:
    """Robinhood transport implementing BrokerTransport protocol."""

    def __init__(self, config: CoreConfig, ledger: ExecutionLedger | None = None):
        self.config = config
        # Robinhood has no fill-callback stream, so the transport itself owns
        # writing broker-truth executions into the ledger (see reconcile()).
        # Optional purely so existing narrow unit tests can construct a bare
        # transport; production (__main__.py) always wires it, and reconcile()
        # refuses to claim a completed run without it.
        self.ledger = ledger
        self._lock = threading.RLock()
        self._connected = False
        self._server_time_received = False
        self._reconciled = False
        self._blocking_reason: str | None = None
        self._authenticated = False

        # Simulated state when config.rh_simulated is True
        self._sim_positions: dict[str, Position] = {}  # local_symbol -> Position
        self._sim_orders: dict[str, _SimulatedOrder] = {}  # order_id -> _SimulatedOrder
        self._stock_symbol_cache: dict[str, str] = {}
        self._option_occ_cache: dict[str, str] = {}

    @property
    def client_id(self) -> str:
        return self.config.selected_account or "robinhood-core"

    # ------------------------------------------------------------------ #
    # Lifecycle & Readiness                                                #
    # ------------------------------------------------------------------ #

    def start(self) -> None:
        with self._lock:
            if self._connected:
                return

            if not _ROBIN_STOCKS_AVAILABLE and not self.config.rh_simulated:
                self._blocking_reason = "robin_stocks package is not installed"
                logger.error("RobinhoodTransport: %s", self._blocking_reason)
                return

            # Attempt Robinhood session login if robin_stocks is available
            authenticated = False
            if _ROBIN_STOCKS_AVAILABLE:
                authenticated = self._login_robinhood()
            else:
                logger.info("RobinhoodTransport: running in simulated mode without robin_stocks")

            self._authenticated = authenticated

            # AGENTS.md: "Never infer live readiness from a successful API
            # call" -- and certainly not from a call whose result was thrown
            # away. Live mode requires *proven* authentication before this
            # transport may report itself connected; readiness() then reports
            # the blocking reason instead, and _verify_readiness() blocks
            # every entry, close, and protection placement.
            if not self.config.rh_simulated and not authenticated:
                self._connected = False
                self._server_time_received = False
                self._reconciled = False
                self._blocking_reason = (
                    "ROBINHOOD_AUTHENTICATION_UNPROVEN: live Robinhood mode requires a verified "
                    "session; no proof of authentication was obtained"
                )
                logger.error("RobinhoodTransport: %s", self._blocking_reason)
                return

            self._connected = True
            self._server_time_received = True
            self._reconciled = True
            self._blocking_reason = None
            logger.info(
                "RobinhoodTransport started (account=%s, simulated=%s, authenticated=%s)",
                self.config.selected_account,
                self.config.rh_simulated,
                authenticated,
            )

    def _login_robinhood(self) -> bool:
        """Log into Robinhood using a cached pickle or environment credentials.

        Thin wrapper around ``_attempt_login`` supplying env-sourced
        credentials -- see that method for the proof contract. This is the
        only call site used automatically on ``start()``; an operator
        submitting credentials through the app instead goes through
        ``login_with_credentials`` below.
        """
        mfa_code = None
        mfa_secret = self.config.rh_mfa_secret
        if mfa_secret and _PYOTP_AVAILABLE:
            try:
                mfa_code = pyotp.TOTP(mfa_secret.strip()).now()
            except Exception as e:
                logger.warning("RobinhoodTransport: failed to generate TOTP: %s", e)
        proven, _detail = self._attempt_login(
            username=self.config.rh_username or None,
            password=self.config.rh_password or None,
            mfa_code=mfa_code,
            require_credentials_or_pickle=True,
        )
        return proven

    def login_with_credentials(
        self, *, username: str, password: str, mfa_code: str | None = None
    ) -> dict[str, Any]:
        """Authenticate using credentials supplied through the app itself
        (the dashboard's Robinhood-session panel), rather than
        ``ROBINHOOD_USERNAME``/``ROBINHOOD_PASSWORD`` environment variables.

        Only ``robin_stocks``' own session pickle (``rh_pickle_path``) is
        ever persisted to disk -- exactly the same file the env-credential
        path writes to (``store_session=True``). The raw password and any
        one-time MFA code passed in here are used for this single login
        attempt and are never written to ``self``, a log line, or any
        durable store; only the boolean outcome and a scrubbed detail string
        survive the call. This mirrors AGENTS.md's boundary: entering a
        password happens in the operator's own local app, in a field the
        operator controls, over the loopback-only core boundary -- not a
        third-party site, and not something this codebase automates on the
        operator's behalf.

        On proof, updates connection state exactly like a successful
        ``start()`` so ``readiness()``/``health()`` reflect it immediately,
        without requiring a process restart.
        """
        if self.config.broker_mode != "robinhood":
            return {"authenticated": False, "detail": "ROBINHOOD_MODE_NOT_ACTIVE"}
        if not username or not password:
            return {"authenticated": False, "detail": "USERNAME_AND_PASSWORD_REQUIRED"}
        with self._lock:
            proven, detail = self._attempt_login(
                username=username,
                password=password,
                mfa_code=mfa_code or None,
                require_credentials_or_pickle=False,
            )
            self._authenticated = proven
            if proven:
                self._connected = True
                self._server_time_received = True
                self._reconciled = True
                self._blocking_reason = None
                logger.info("RobinhoodTransport: session authenticated via app-submitted credentials")
            elif not self.config.rh_simulated:
                # Live mode: an unproven attempt must not leave a stale
                # "connected" state in place from an earlier session -- the
                # same fail-closed contract start() enforces.
                self._connected = False
                self._server_time_received = False
                self._reconciled = False
                self._blocking_reason = (
                    f"ROBINHOOD_AUTHENTICATION_UNPROVEN: {detail}"
                )
        return {"authenticated": proven, "detail": detail}

    def _attempt_login(
        self,
        *,
        username: str | None,
        password: str | None,
        mfa_code: str | None,
        require_credentials_or_pickle: bool,
    ) -> tuple[bool, str]:
        """Shared proof logic for both the env-sourced and app-submitted
        login paths.

        Returns ``(proven, detail)``. ``detail`` is always a short,
        static/enum-like string -- never a raw ``robin_stocks`` response
        body or exception message -- so it is safe to return over the HTTP
        boundary and to log. Every failure path returns rather than raises,
        so callers decide what an unproven session means (fatal in live
        mode, tolerated in simulated mode where no broker call is ever
        made).
        """
        orig_input = builtins.input
        orig_getpass = getpass.getpass

        def _no_interactive(prompt=""):
            raise ValueError("Interactive input not allowed in daemon mode")

        builtins.input = _no_interactive
        getpass.getpass = _no_interactive

        try:
            if not _ROBIN_STOCKS_AVAILABLE:
                return False, "ROBIN_STOCKS_UNAVAILABLE"
            pickle_path = self.config.rh_pickle_path or (Path.home() / ".tokens" / "robinhood.pickle")
            if require_credentials_or_pickle and not (pickle_path.exists() or (username and password)):
                logger.warning(
                    "RobinhoodTransport: no cached session at %s and no username/password configured",
                    pickle_path,
                )
                return False, "NO_CACHED_SESSION_OR_CREDENTIALS"

            try:
                res = rh.login(
                    username=username,
                    password=password,
                    mfa_code=mfa_code,
                    store_session=True,
                    pickle_name=str(pickle_path),
                )
            except Exception as e:
                # Log only the exception type, never str(e): some libraries embed
                # request parameters in exception text, and a submitted password must
                # never end up in a log line regardless of what raised.
                logger.warning("RobinhoodTransport: exception during login: %s", type(e).__name__)
                return False, "LOGIN_REQUEST_FAILED"

            proven = bool(
                isinstance(res, dict)
                and (res.get("access_token") or "logged in using" in str(res.get("detail", "")))
            )
            if proven:
                logger.info("RobinhoodTransport: successfully authenticated to Robinhood")
                return True, "AUTHENTICATED"
            logger.warning("RobinhoodTransport: session login response did not prove a session: %s", res)
            # Second, independent proof attempt: an authenticated read-only
            # call. Robinhood returns an unauthenticated error (or nothing
            # usable) without a valid session, so a populated account
            # profile is real evidence rather than an assumption.
            if self._verify_session_with_account_read():
                logger.info("RobinhoodTransport: successfully authenticated to Robinhood")
                return True, "AUTHENTICATED"
            # robin_stocks surfaces an MFA/device-verification challenge as
            # a dict without access_token but often with a "challenge" or
            # "verification_workflow" key rather than raising -- distinguish
            # that from a flat invalid-credentials rejection so the operator
            # knows whether to check their phone/email/authenticator and
            # retry with a code, rather than re-typing the same password.
            if isinstance(res, dict) and (res.get("challenge") or res.get("verification_workflow")):
                return False, "MFA_OR_DEVICE_VERIFICATION_REQUIRED"
            return False, "AUTHENTICATION_NOT_PROVEN"
        except Exception as e:
            # Same reasoning as above -- type name only, never str(e).
            logger.warning("RobinhoodTransport: unexpected exception during login: %s", type(e).__name__)
            return False, "LOGIN_ATTEMPT_FAILED"
        finally:
            builtins.input = orig_input
            getpass.getpass = orig_getpass

    def _verify_session_with_account_read(self) -> bool:
        try:
            profile = rh.load_account_profile()
        except Exception as exc:
            logger.warning("RobinhoodTransport: account-profile verification failed: %s", exc)
            return False
        record = profile
        while isinstance(record, list) and record:
            record = record[0]
        return isinstance(record, dict) and bool(record.get("account_number") or record.get("url"))

    def stop(self) -> None:
        with self._lock:
            self._connected = False
            if _ROBIN_STOCKS_AVAILABLE:
                try:
                    rh.logout()
                except Exception:
                    pass
            logger.info("RobinhoodTransport stopped")

    def readiness(self) -> Readiness:
        with self._lock:
            env = "PAPER" if self.config.rh_simulated else "LIVE"
            return Readiness(
                connected=self._connected,
                handshake_complete=self._connected,
                server_time_received=self._server_time_received,
                reconciled=self._reconciled,
                managed_accounts=(self.config.selected_account,),
                environment=env,
                read_only=False,
                blocking_reason=self._blocking_reason,
            )

    # ------------------------------------------------------------------ #
    # Contract Qualification & Chains                                     #
    # ------------------------------------------------------------------ #

    def qualify_underlying(self, symbol: str) -> QualifiedContract:
        clean = symbol.strip().upper()
        if clean not in self.config.allowed_symbols:
            raise BrokerDefinitiveError("SYMBOL_NOT_ALLOWLISTED", f"{clean} is not allowlisted")
        return QualifiedContract(
            con_id=_stable_con_id(clean),
            symbol=clean,
            sec_type="STK",
            exchange="SMART",
            currency="USD",
            primary_exchange="NASDAQ" if clean in ("QQQ", "AAPL", "MSFT") else "ARCA",
            local_symbol=clean,
        )

    def option_chains(self, underlying: QualifiedContract) -> Sequence[OptionChain]:
        symbol = underlying.symbol
        today_et = datetime.now(tz=_ET).date()
        expirations = [today_et.strftime("%Y%m%d")]

        # Include next few days for zero_dte lookahead
        for offset in range(1, 5):
            expirations.append((today_et + timedelta(days=offset)).strftime("%Y%m%d"))

        # Strikes range around standard ATM
        strikes: list[Decimal] = []
        base = 500 if symbol == "SPY" else (450 if symbol == "QQQ" else 200)
        step = Decimal("1.00") if symbol in ("SPY", "QQQ", "IWM") else Decimal("2.50")
        for i in range(-50, 51):
            strikes.append(Decimal(str(base)) + Decimal(i) * step)

        return (
            OptionChain(
                exchange="SMART",
                underlying_con_id=underlying.con_id,
                trading_class=symbol,
                multiplier="100",
                expirations=tuple(expirations),
                strikes=tuple(strikes),
            ),
        )

    def qualify_option(
        self,
        *,
        underlying: QualifiedContract,
        expiry: str,
        strike: Decimal,
        right: str,
        exchange: str,
        trading_class: str,
        multiplier: str,
    ) -> QualifiedContract:
        occ = build_occ_symbol(
            root=underlying.symbol,
            expiry_date_or_yymmdd=expiry,
            strike=strike,
            right_or_type=right,
        )
        return QualifiedContract(
            con_id=_stable_con_id(occ),
            symbol=underlying.symbol,
            sec_type="OPT",
            exchange="SMART",
            currency="USD",
            local_symbol=occ,
            expiry=expiry,
            strike=strike,
            right=right.upper(),
            multiplier=multiplier or "100",
            trading_class=trading_class or underlying.symbol,
            valid_exchanges=("SMART", "CBOE", "AMEX", "PHLX", "BOX"),
            min_tick=Decimal("0.01"),
        )

    def qualify_options_concurrent(
        self,
        *,
        underlying: QualifiedContract,
        candidates: Sequence[tuple[str, Decimal, str]],
        exchange: str,
        trading_class: str,
        multiplier: str,
    ) -> Sequence[QualifiedContract]:
        return tuple(
            self.qualify_option(
                underlying=underlying,
                expiry=expiry,
                strike=strike,
                right=right,
                exchange=exchange,
                trading_class=trading_class,
                multiplier=multiplier,
            )
            for expiry, strike, right in candidates
        )

    # ------------------------------------------------------------------ #
    # Market Data Quotes & Rules                                           #
    # ------------------------------------------------------------------ #

    def quote(self, contract: QualifiedContract) -> Quote:
        now = datetime.now(UTC)
        if contract.sec_type == "STK":
            # Underlying stock quote
            if _ROBIN_STOCKS_AVAILABLE and not self.config.rh_simulated:
                try:
                    res = rh.get_latest_price(contract.symbol)
                except Exception as exc:
                    logger.warning("RobinhoodTransport: stock quote error: %s", exc)
                    raise BrokerAmbiguousError(
                        "QUOTE_UNAVAILABLE", f"Robinhood stock quote for {contract.symbol} failed: {exc}"
                    )
                px = _decimal_or_none(res[0]) if res and len(res) > 0 else None
                if px is None or px <= 0:
                    # AGENTS.md: never fabricate a quote. A missing price
                    # blocks; it does not become an invented one.
                    raise BrokerAmbiguousError(
                        "QUOTE_UNAVAILABLE",
                        f"Robinhood returned no usable price for {contract.symbol}",
                    )
                return Quote(
                    bid=px - Decimal("0.01"),
                    ask=px + Decimal("0.01"),
                    received_at=now,
                    market_data_type="LIVE",
                    source="ROBINHOOD",
                )

            # SIMULATED-ONLY fabricated underlying quote. Unreachable when
            # config.rh_simulated is False -- the live branch above always
            # either returns a Robinhood price or raises.
            base = Decimal("560.00") if contract.symbol == "SPY" else Decimal("480.00")
            return Quote(
                bid=base - Decimal("0.02"),
                ask=base + Decimal("0.02"),
                received_at=now,
                market_data_type="LIVE",
                source="ROBINHOOD_SIMULATED",
            )

        # Option quote
        parsed = parse_occ_symbol(contract.local_symbol)
        if not parsed:
            raise BrokerDefinitiveError("INVALID_OCC_SYMBOL", f"Could not parse {contract.local_symbol}")

        if _ROBIN_STOCKS_AVAILABLE and not self.config.rh_simulated:
            try:
                data = rh.get_option_market_data(
                    parsed["symbol"],
                    parsed["expiration_date"],
                    f"{parsed['strike']:.2f}",
                    parsed["option_type"],
                )
            except Exception as exc:
                logger.warning("RobinhoodTransport: option quote error: %s", exc)
                raise BrokerAmbiguousError(
                    "QUOTE_UNAVAILABLE",
                    f"Robinhood option quote for {contract.local_symbol} failed: {exc}",
                )
            rec = data
            while isinstance(rec, list) and rec:
                rec = rec[0]
            bid = _decimal_or_none(rec.get("bid_price")) if isinstance(rec, dict) else None
            ask = _decimal_or_none(rec.get("ask_price")) if isinstance(rec, dict) else None
            delta_raw = rec.get("delta") if isinstance(rec, dict) else None
            delta = _decimal_or_none(delta_raw)
            if delta is not None:
                delta = abs(delta)
            if bid is None or ask is None or bid <= 0 or ask <= 0:
                # AGENTS.md: "Do not fabricate quotes." A live option with no
                # usable two-sided market blocks whatever needed the price --
                # entry, protection pricing, or a synthetic stop evaluation.
                raise BrokerAmbiguousError(
                    "QUOTE_UNAVAILABLE",
                    f"Robinhood returned no usable bid/ask for {contract.local_symbol}",
                )
            return Quote(
                bid=bid,
                ask=ask,
                received_at=now,
                market_data_type="LIVE",
                source="ROBINHOOD",
                delta=delta,
            )

        # SIMULATED-ONLY fabricated option quote. Unreachable when
        # config.rh_simulated is False -- the live branch above always either
        # returns a Robinhood price or raises. `source` names it explicitly so
        # a fabricated price is never mistaken for broker truth downstream.
        return Quote(
            bid=Decimal("1.50"),
            ask=Decimal("1.55"),
            received_at=now,
            market_data_type="LIVE",
            source="ROBINHOOD_SIMULATED",
            delta=Decimal("0.45"),
        )

    def quotes_concurrent(self, contracts: Sequence[QualifiedContract]) -> Sequence[Quote]:
        return tuple(self.quote(c) for c in contracts)

    def market_rule(self, contract: QualifiedContract) -> Sequence[PriceIncrement]:
        return (
            PriceIncrement(low_edge=Decimal("0.00"), increment=Decimal("0.01")),
            PriceIncrement(low_edge=Decimal("3.00"), increment=Decimal("0.05")),
        )

    # ------------------------------------------------------------------ #
    # Positions & Working Orders                                           #
    # ------------------------------------------------------------------ #

    def positions(self, account: str) -> Sequence[Position]:
        with self._lock:
            if self.config.rh_simulated:
                return tuple(self._sim_positions.values())

            if not _ROBIN_STOCKS_AVAILABLE:
                return ()

            result: list[Position] = []
            try:
                pos_list = rh.get_open_option_positions()
                for p in pos_list or []:
                    if not p:
                        continue
                    qty = int(float(p.get("quantity", 0) or 0))
                    if qty <= 0:
                        continue
                    opt_url = p.get("option", "")
                    occ = self._resolve_option_occ(opt_url)
                    if not occ:
                        continue
                    contract = QualifiedContract(
                        con_id=_stable_con_id(occ),
                        symbol=occ[:6].strip(),
                        sec_type="OPT",
                        exchange="SMART",
                        currency="USD",
                        local_symbol=occ,
                    )
                    avg_cost = Decimal(str(p.get("average_price", 0))) if p.get("average_price") else None
                    result.append(
                        Position(account=account, contract=contract, quantity=Decimal(qty), average_cost=avg_cost)
                    )
            except Exception as exc:
                logger.warning("RobinhoodTransport: positions fetch failed: %s", exc)

            return tuple(result)

    def _resolve_option_occ(self, option_url: str) -> str | None:
        if not option_url:
            return None
        if option_url in self._option_occ_cache:
            return self._option_occ_cache[option_url]
        try:
            option_id = option_url.rstrip("/").split("/")[-1]
            data = rh.get_option_instrument_data_by_id(option_id)
            if data:
                occ = build_occ_symbol(
                    symbol=data.get("chain_symbol", ""),
                    expiration_date=data.get("expiration_date", ""),
                    strike_price=Decimal(str(data.get("strike_price", 0))),
                    option_type=data.get("type", ""),
                )
                self._option_occ_cache[option_url] = occ
                return occ
        except Exception as exc:
            logger.warning("RobinhoodTransport: error resolving option url %s: %s", option_url, exc)
        return None

    def working_orders(self, account: str) -> Sequence[WorkingOrder]:
        with self._lock:
            if self.config.rh_simulated:
                return tuple(
                    WorkingOrder(
                        account=o.account,
                        contract=o.contract,
                        action=o.action,
                        remaining=Decimal(o.quantity),
                        order_id=o.order_id,
                        client_id=self.client_id,
                        perm_id=None,
                        order_ref=o.order_ref,
                        raw_status=o.status,
                    )
                    for o in self._sim_orders.values()
                    if o.status in ("Submitted", "Working", "PreSubmitted", "queued", "unconfirmed", "confirmed")
                )

            if not _ROBIN_STOCKS_AVAILABLE:
                return ()

            result: list[WorkingOrder] = []
            try:
                orders = rh.get_all_open_option_orders()
                for o in orders or []:
                    if not o or not o.get("id"):
                        continue
                    oid = str(o["id"])
                    legs = o.get("legs") or [{}]
                    leg = legs[0]
                    occ = self._resolve_option_occ(leg.get("option", ""))
                    if not occ:
                        continue
                    contract = QualifiedContract(
                        con_id=_stable_con_id(occ),
                        symbol=occ[:6].strip(),
                        sec_type="OPT",
                        exchange="SMART",
                        currency="USD",
                        local_symbol=occ,
                    )
                    side = (leg.get("side") or o.get("direction") or "buy").upper()
                    action = "BUY" if "BUY" in side else "SELL"
                    qty = Decimal(str(o.get("quantity") or 0))
                    status = str(o.get("state") or "Working")
                    # Robinhood's own `ref_id` is a uuid robin_stocks minted
                    # itself, not this app's order_ref, so resolve the real
                    # one through the durable mapping. Falls back to empty
                    # (an order this app did not place) rather than to a
                    # meaningless identifier that could collide in the ledger.
                    mapping = (
                        self.ledger.order_ref_for_broker_order(oid) if self.ledger is not None else None
                    )
                    result.append(
                        WorkingOrder(
                            account=account,
                            contract=contract,
                            action=action,
                            remaining=qty,
                            order_id=oid,
                            client_id=self.client_id,
                            perm_id=None,
                            order_ref=mapping["order_ref"] if mapping else "",
                            raw_status=status,
                        )
                    )
            except Exception as exc:
                logger.warning("RobinhoodTransport: open orders fetch failed: %s", exc)

            return tuple(result)

    # ------------------------------------------------------------------ #
    # Order Submission & Cancellation                                      #
    # ------------------------------------------------------------------ #

    def place_limit_order(self, order: LimitOrderRequest) -> BrokerAcknowledgement:
        with self._lock:
            order_id = str(uuid.uuid4())
            now = datetime.now(UTC)

            if self.config.rh_simulated:
                # Simulated paper fill
                sim = _SimulatedOrder(
                    order_id=order_id,
                    account=order.account,
                    contract=order.contract,
                    action=order.action,
                    quantity=order.quantity,
                    limit_price=order.limit_price,
                    order_ref=order.order_ref,
                    status="Filled",
                    created_at=now,
                    filled_at=now,
                    oca_group=order.oca_group,
                )
                self._sim_orders[order_id] = sim

                # Update simulated position
                occ = order.contract.local_symbol
                cur_pos = self._sim_positions.get(occ)
                cur_qty = cur_pos.quantity if cur_pos else Decimal(0)
                if order.action.upper() == "BUY":
                    new_qty = cur_qty + Decimal(order.quantity)
                else:
                    new_qty = max(Decimal(0), cur_qty - Decimal(order.quantity))

                if new_qty > 0:
                    self._sim_positions[occ] = Position(
                        account=order.account,
                        contract=order.contract,
                        quantity=new_qty,
                        average_cost=order.limit_price,
                    )
                elif occ in self._sim_positions:
                    del self._sim_positions[occ]

                logger.info(
                    "RobinhoodTransport(SIM): Placed %s %s qty=%d @ %s -> ID %s",
                    order.action,
                    order.contract.local_symbol,
                    order.quantity,
                    order.limit_price,
                    order_id,
                )
                return BrokerAcknowledgement(
                    order_id=order_id,
                    client_id=self.client_id,
                    perm_id=None,
                    raw_status="Filled",
                    oca_group=order.oca_group,
                )

            # Real Robinhood order submission
            parsed = parse_occ_symbol(order.contract.local_symbol)
            if not parsed:
                raise BrokerDefinitiveError("INVALID_OCC_SYMBOL", f"Cannot parse {order.contract.local_symbol}")

            is_buy = order.action.upper() == "BUY"
            position_effect = "open" if is_buy else "close"
            credit_or_debit = "debit" if is_buy else "credit"

            try:
                order_fn = rh.order_buy_option_limit if is_buy else rh.order_sell_option_limit
                res = order_fn(
                    positionEffect=position_effect,
                    creditOrDebit=credit_or_debit,
                    price=float(order.limit_price),
                    symbol=parsed["symbol"],
                    quantity=order.quantity,
                    expirationDate=parsed["expiration_date"],
                    strike=float(parsed["strike"]),
                    optionType=parsed["option_type"],
                    account_number=self.config.rh_account_number or None,
                )
                if not res or "id" not in res:
                    err = res.get("detail") if isinstance(res, dict) else str(res)
                    raise BrokerDefinitiveError("ROBINHOOD_REJECTED", f"Robinhood rejected order: {err}")

                broker_order_id = str(res["id"])
                state = str(res.get("state", "Submitted"))
                # robin_stocks' option order helpers accept no client
                # reference of our own (they mint their own `ref_id`
                # internally), so a Robinhood execution carries nothing that
                # ties it back to this app's order_ref. Persist the mapping
                # here, immediately after the broker returns an id, so
                # reconcile() can attribute the fills. A crash in the window
                # between the broker accepting and this write leaves the
                # execution unattributed (correlation_id NULL) and
                # operator-visible -- never guessed from symbol/time.
                self._record_order_ref_mapping(broker_order_id, order)
                return BrokerAcknowledgement(
                    order_id=broker_order_id,
                    client_id=self.client_id,
                    perm_id=None,
                    raw_status=state,
                    oca_group=order.oca_group,
                )
            except BrokerDefinitiveError:
                raise
            except Exception as exc:
                logger.error("RobinhoodTransport: place_limit_order failed: %s", exc)
                raise BrokerAmbiguousError("SUBMISSION_UNKNOWN", f"Error placing Robinhood order: {exc}")

    def place_stop_limit_order(self, order: StopLimitOrderRequest) -> BrokerAcknowledgement:
        with self._lock:
            order_id = str(uuid.uuid4())
            now = datetime.now(UTC)

            if self.config.rh_simulated:
                sim = _SimulatedOrder(
                    order_id=order_id,
                    account=order.account,
                    contract=order.contract,
                    action=order.action,
                    quantity=order.quantity,
                    limit_price=order.limit_price,
                    order_ref=order.order_ref,
                    status="Working",
                    created_at=now,
                    trigger_price=order.trigger_price,
                    oca_group=order.oca_group,
                )
                self._sim_orders[order_id] = sim
                logger.info(
                    "RobinhoodTransport(SIM): Placed StopLimit %s %s qty=%d trigger=%s limit=%s -> ID %s",
                    order.action,
                    order.contract.local_symbol,
                    order.quantity,
                    order.trigger_price,
                    order.limit_price,
                    order_id,
                )
                return BrokerAcknowledgement(
                    order_id=order_id,
                    client_id=self.client_id,
                    perm_id=None,
                    raw_status="Working",
                    oca_group=order.oca_group,
                )

            # LIVE Robinhood: a SYNTHETIC stop -- nothing is sent to the
            # broker here.
            #
            # robin_stocks has no option stop/stop-limit helper. The previous
            # implementation delegated to place_limit_order() and silently
            # dropped `trigger_price`; because the engine derives a stop's
            # limit as (trigger - slippage), i.e. deliberately BELOW the
            # market, that SELL limit was immediately marketable and
            # liquidated the position the instant protection was placed.
            #
            # Instead the trigger is held by this app: the acknowledgement
            # below carries a locally-minted order id whose
            # SYNTHETIC_STOP_ORDER_ID_PREFIX marks the leg as app-triggered,
            # and ExecutionEngine._submit_protection_leg durably records
            # `trigger_price` on the broker_protection_orders row *before*
            # this call returns. ExecutionEngine.run_synthetic_stop_supervisor
            # then re-reads a fresh bid on every periodic sweep and only sends
            # a real marketable-limit SELL once the trigger is actually
            # breached.
            synthetic_order_id = f"{SYNTHETIC_STOP_ORDER_ID_PREFIX}{uuid.uuid4()}"
            logger.info(
                "RobinhoodTransport: armed SYNTHETIC stop %s %s qty=%d trigger=%s "
                "(Robinhood has no option stop order; no broker order was placed)",
                order.action,
                order.contract.local_symbol,
                order.quantity,
                order.trigger_price,
            )
            if self.ledger is not None:
                # Same order_ref mapping as a real order, so that when the
                # synthetic stop later fires, its executions attribute back
                # to this leg.
                self._record_order_ref_mapping(synthetic_order_id, order)
            return BrokerAcknowledgement(
                order_id=synthetic_order_id,
                client_id=self.client_id,
                perm_id=None,
                raw_status="SYNTHETIC_STOP_ARMED",
                oca_group=order.oca_group,
            )

    def modify_stop_limit_order(self, order_id: int | str, order: StopLimitOrderRequest) -> BrokerAcknowledgement:
        with self._lock:
            oid = str(order_id)
            if self.config.rh_simulated:
                if oid in self._sim_orders:
                    self._sim_orders[oid].limit_price = order.limit_price
                    self._sim_orders[oid].trigger_price = order.trigger_price
                    logger.info(
                        "RobinhoodTransport(SIM): Modified StopLimit ID %s -> new trigger %s",
                        oid,
                        order.trigger_price,
                    )
                    return BrokerAcknowledgement(
                        order_id=oid,
                        client_id=self.client_id,
                        perm_id=None,
                        raw_status="Working",
                        oca_group=order.oca_group,
                    )

            if oid.startswith(SYNTHETIC_STOP_ORDER_ID_PREFIX):
                # Nothing is resting at the broker, so a "modify" is purely a
                # ledger update of the resting trigger. The order id is
                # deliberately preserved: the leg stays the same armed
                # synthetic stop, only its trigger moves (breakeven/trail).
                # ExecutionEngine._modify_stop_leg commits the new trigger
                # durably around this call exactly as it does for IBKR.
                logger.info(
                    "RobinhoodTransport: re-armed SYNTHETIC stop %s -> new trigger %s", oid, order.trigger_price
                )
                return BrokerAcknowledgement(
                    order_id=oid,
                    client_id=self.client_id,
                    perm_id=None,
                    raw_status="SYNTHETIC_STOP_ARMED",
                    oca_group=order.oca_group,
                )

            # In Robinhood, modification of a real order is cancel + replace.
            self.cancel_order(order_id)
            return self.place_stop_limit_order(order)

    def cancel_order(self, order_id: int | str) -> CancelAcknowledgement:
        with self._lock:
            oid = str(order_id)
            if self.config.rh_simulated:
                if oid in self._sim_orders:
                    self._sim_orders[oid].status = "Cancelled"
                logger.info("RobinhoodTransport(SIM): Cancelled order ID %s", oid)
                return CancelAcknowledgement(order_id=oid, raw_status="Cancelled")

            if oid.startswith(SYNTHETIC_STOP_ORDER_ID_PREFIX):
                # An armed synthetic stop has no broker order behind it, so
                # "cancelling" it is definitively confirmed by construction:
                # there is nothing at Robinhood that could still fire. The
                # caller (ExecutionEngine) additionally retires the trigger in
                # the protection ledger so no later sweep can arm it again.
                logger.info("RobinhoodTransport: retired SYNTHETIC stop %s (no broker order existed)", oid)
                return CancelAcknowledgement(order_id=oid, raw_status="SYNTHETIC_STOP_RETIRED")

            if not _ROBIN_STOCKS_AVAILABLE:
                # Never claim a confirmed cancellation we cannot possibly have
                # obtained -- the previous code returned a fabricated
                # "Cancelled" here, which would let a full flatten proceed
                # believing protection was gone.
                raise BrokerAmbiguousError(
                    "CANCEL_UNKNOWN",
                    f"robin_stocks is unavailable; cancellation of order {oid} cannot be confirmed",
                )

            try:
                res = rh.cancel_option_order(oid)
            except Exception as exc:
                logger.error("RobinhoodTransport: cancel order %s failed: %s", oid, exc)
                raise BrokerAmbiguousError("CANCEL_UNKNOWN", f"Error cancelling order {oid}: {exc}")
            logger.info("RobinhoodTransport: cancel request for option order %s returned: %s", oid, res)
            return self._confirm_cancellation(oid, res)

    def _confirm_cancellation(self, order_id: str, cancel_response: Any) -> CancelAcknowledgement:
        """Prove the cancellation instead of assuming it.

        ``rh.cancel_option_order`` returns ``None`` on success in the
        robin_stocks versions checked, which is indistinguishable from a
        silently-swallowed failure. The domain contract for ``cancel_order``
        requires a *definitive* confirmation, so this re-reads the order and
        only returns normally when Robinhood itself reports a terminal
        cancelled state. Anything else -- including "filled", which is the
        cancel/fill race -- raises ``BrokerAmbiguousError`` and lands the leg
        in ``CANCEL_UNKNOWN``.
        """
        try:
            order = rh.get_option_order_info(order_id)
        except Exception as exc:
            raise BrokerAmbiguousError(
                "CANCEL_UNKNOWN", f"Could not verify cancellation of order {order_id}: {exc}"
            )
        record = order
        while isinstance(record, list) and record:
            record = record[0]
        state = str(record.get("state", "")).lower() if isinstance(record, dict) else ""
        if state in ("cancelled", "canceled"):
            return CancelAcknowledgement(order_id=order_id, raw_status=state)
        raise BrokerAmbiguousError(
            "CANCEL_UNKNOWN",
            f"Robinhood order {order_id} is in state {state or 'unknown'} after a cancel request; "
            "the cancellation is not proven",
        )

    def _record_order_ref_mapping(
        self, broker_order_id: str, order: LimitOrderRequest | StopLimitOrderRequest
    ) -> None:
        if self.ledger is None or not order.order_ref:
            return
        try:
            self.ledger.record_broker_order_ref(
                broker_order_id=broker_order_id,
                order_ref=order.order_ref,
                account=order.account,
                con_id=order.contract.con_id,
                local_symbol=order.contract.local_symbol,
            )
        except Exception:
            # Never turn a bookkeeping failure into an order-submission
            # failure: the order is already live at the broker. The
            # execution simply stays unattributed and operator-visible.
            logger.exception(
                "RobinhoodTransport: failed to persist order_ref mapping for broker order %s", broker_order_id
            )

    # ------------------------------------------------------------------ #
    # Reconciliation: Robinhood's substitute for a fill callback stream    #
    # ------------------------------------------------------------------ #

    def reconcile(self, trigger: str) -> dict[str, Any]:
        """Poll Robinhood for option-order executions and write them to the
        ledger.

        Same shape and contract as ``OfficialIbapiTransport.reconcile`` (see
        ``__main__._run_periodic_reconciliation``, which calls this via
        ``hasattr(transport, "reconcile")``): open a reconciliation run,
        ingest executions, backfill correlation ids, complete the run.

        This is not an optimisation -- it is the *only* source of execution
        evidence on Robinhood. ``ExecutionLedger.record_execution`` was
        previously called from ``ibapi_transport`` alone, so on Robinhood
        ``position_state`` never populated, every protection leg rested at
        ``SUBMITTED`` forever, and ``ensure_transitions`` was inert.

        Never places, modifies, or cancels anything.
        """
        if self.ledger is None:
            raise RuntimeError("RobinhoodTransport.reconcile requires an ExecutionLedger")
        run_id = self.ledger.start_reconciliation_run(trigger)
        if self.config.rh_simulated:
            ingested = self._ingest_simulated_executions()
        else:
            ingested = self._ingest_robinhood_executions()
        self.ledger.backfill_missing_correlation_ids()
        unresolved_after = len(self.ledger.unresolved_unknown_submissions())
        self.ledger.complete_reconciliation_run(
            run_id, executions_ingested=ingested, unresolved_after=unresolved_after
        )
        with self._lock:
            if self._connected:
                self._reconciled = True
        return {
            "run_id": run_id,
            "executions_ingested": ingested,
            "unresolved_after": unresolved_after,
        }

    def _ingest_simulated_executions(self) -> int:
        """Simulated fills are still real evidence of what the simulated
        broker did, and the rest of the app (protection reconciliation,
        transitions, position lifecycle) is driven exclusively by ledger
        rows. Without this, paper mode exercises none of that machinery.
        ``exec_id`` is derived from the simulated order id, so repeated
        sweeps are idempotent by ``record_execution``'s own PK."""
        ingested = 0
        with self._lock:
            filled = [order for order in self._sim_orders.values() if order.status == "Filled"]
        for order in filled:
            record = ExecutionRecord(
                exec_id=f"RHSIM:{order.order_id}",
                order_ref=order.order_ref or None,
                # Must match _to_order_id(leg["broker_order_id"]) exactly --
                # see _to_order_id's docstring. The simulated order id is the
                # same string the protection leg's broker_order_id carries.
                order_id=_to_order_id(order.order_id),
                perm_id=None,
                account=order.account,
                con_id=order.contract.con_id,
                symbol=order.contract.symbol,
                side="BOT" if order.action.upper() == "BUY" else "SLD",
                shares=str(order.quantity),
                price=str(order.limit_price),
                cum_qty=str(order.quantity),
                avg_price=str(order.limit_price),
                exec_time=(order.filled_at or order.created_at).isoformat(),
                source="RECONCILE_SWEEP",
                raw={"simulated": True, "orderId": order.order_id, "localSymbol": order.contract.local_symbol},
            )
            if self.ledger.record_execution(record):
                ingested += 1
        return ingested

    def _ingest_robinhood_executions(self) -> int:
        """Ingest every execution Robinhood reports on our option orders.

        Robinhood's option order payload nests fills as
        ``order["legs"][i]["executions"][j]`` with a per-execution ``id``,
        ``price``, ``quantity`` and ``timestamp``. ``exec_id`` is composed
        from the order id, leg index and execution id, which is stable across
        polls and unique across orders, so ``record_execution``'s INSERT OR
        IGNORE makes repeated sweeps idempotent rather than double-counting.
        """
        if not _ROBIN_STOCKS_AVAILABLE:
            raise BrokerAmbiguousError(
                "RECONCILE_UNAVAILABLE", "robin_stocks is unavailable; Robinhood executions cannot be read"
            )
        try:
            orders = rh.get_all_option_orders()
        except Exception as exc:
            raise BrokerAmbiguousError(
                "RECONCILE_UNAVAILABLE", f"Reading Robinhood option orders failed: {exc}"
            )
        ingested = 0
        for order in orders or []:
            if not isinstance(order, dict) or not order.get("id"):
                continue
            broker_order_id = str(order["id"])
            if str(order.get("state", "")).lower() in _RH_NO_FILL_STATES:
                continue
            mapping = self.ledger.order_ref_for_broker_order(broker_order_id)
            # order_ref may legitimately be unknown: an order placed by the
            # operator directly in Robinhood, or one whose mapping write was
            # lost. Its executions are still recorded (broker truth is never
            # dropped) but stay unattributed rather than being guessed onto
            # one of this app's correlations.
            order_ref = mapping["order_ref"] if mapping else None
            account = (mapping["account"] if mapping else None) or self.config.selected_account
            ingested += self._ingest_order_executions(order, broker_order_id, order_ref, account)
        return ingested

    def _ingest_order_executions(
        self, order: dict[str, Any], broker_order_id: str, order_ref: str | None, account: str
    ) -> int:
        ingested = 0
        first_exec_id: str | None = None
        for leg_index, leg in enumerate(order.get("legs") or []):
            if not isinstance(leg, dict):
                continue
            occ = self._resolve_option_occ(leg.get("option", "")) or ""
            side = str(leg.get("side") or order.get("direction") or "").lower()
            for execution in leg.get("executions") or []:
                if not isinstance(execution, dict):
                    continue
                shares = _decimal_or_none(execution.get("quantity"))
                price = _decimal_or_none(execution.get("price"))
                if shares is None or price is None or shares <= 0 or price <= 0:
                    logger.warning(
                        "RobinhoodTransport: skipping unusable execution on order %s: %s",
                        broker_order_id, execution,
                    )
                    continue
                exec_id = f"RH:{broker_order_id}:{leg_index}:{execution.get('id') or execution.get('timestamp')}"
                if first_exec_id is None:
                    first_exec_id = exec_id
                record = ExecutionRecord(
                    exec_id=exec_id,
                    order_ref=order_ref,
                    # Must match _to_order_id(leg["broker_order_id"]) exactly
                    # -- see _to_order_id's docstring. Without this, a filled
                    # protection leg could never resolve to FILLED via broker
                    # execution evidence, and the synthetic OCO cancel this
                    # feeds (ExecutionEngine._cancel_protection_leg_on_sibling_fill)
                    # would never fire on the real Robinhood path.
                    order_id=_to_order_id(broker_order_id),
                    perm_id=None,
                    account=account,
                    con_id=_stable_con_id(occ) if occ else None,
                    symbol=str(order.get("chain_symbol") or (occ[:6].strip() if occ else "")),
                    # ExecutionLedger's position math is written against
                    # IBKR's BOT/SLD vocabulary; anything else silently
                    # contributes to neither opened nor closed quantity.
                    side="BOT" if side == "buy" else "SLD",
                    shares=str(shares),
                    price=str(price),
                    cum_qty=None,
                    avg_price=None,
                    exec_time=str(execution.get("timestamp") or order.get("updated_at") or ""),
                    source="RECONCILE_SWEEP",
                    raw={
                        "brokerOrderId": broker_order_id,
                        "legIndex": leg_index,
                        "side": side,
                        "localSymbol": occ,
                        "execution": execution,
                        "state": order.get("state"),
                    },
                )
                if self.ledger.record_execution(record):
                    ingested += 1
        if first_exec_id is not None:
            self._record_order_fees(order, first_exec_id)
        return ingested

    def _record_order_fees(self, order: dict[str, Any], exec_id: str) -> None:
        """Record Robinhood's fees when -- and only when -- the payload
        actually exposes them.

        Robinhood reports fees at order level, not per execution, and the
        field is not always present. It is therefore attached to the order's
        first execution id rather than spread across executions, and an
        absent field records nothing at all: AGENTS.md forbids rendering a
        missing broker value as a numeric zero, and a fabricated 0.00
        commission would understate cost basis.
        """
        for key in ("regulatory_fees", "fees", "total_fees"):
            fee = _decimal_or_none(order.get(key))
            if fee is None:
                continue
            self.ledger.record_commission(CommissionRecord(
                exec_id=exec_id,
                commission=str(fee),
                currency="USD",
                realized_pnl=None,
                raw={"source": "ROBINHOOD_ORDER", "field": key, "brokerOrderId": str(order.get("id"))},
            ))
            return
