"""Authenticated loopback HTTP boundary used by the Node intent processor."""

from __future__ import annotations

import hmac
import json
import re
from decimal import Decimal, InvalidOperation
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, urlsplit

from .config import CoreConfig
from .engine import ExecutionBlocked, ExecutionEngine
from .rh_login_launcher import RobinhoodLoginLauncher

MAX_BODY_BYTES = 64 * 1024


def _clean_token_input(raw: str) -> str:
    raw = raw.strip().strip("'\"")
    match = re.search(
        r"(?:authorization|bearer)\s*[:=]?\s*(?:bearer\s+)?([a-zA-Z0-9_\-\.\+\/=]+)",
        raw,
        re.IGNORECASE,
    )
    if match and len(match.group(1)) > 10:
        return match.group(1).strip()
    if raw.lower().startswith("bearer "):
        return raw[7:].strip().strip("'\"")
    return raw


# Read-only GET routes (Phase 6): handlers never place, modify, or cancel an
# order. The position route does perform a fresh selected-account broker read
# so cached execution-ledger rows are never mislabeled as current broker truth.
# They exist solely so the Node/operator UI can render broker-authoritative
# position, protection, execution, and reconciliation state without inventing
# a second source of truth. Optional ledgers (protection_ledger/
# transition_ledger/ledger) mirror ExecutionEngine's own optionality: a
# caller that never wires one (see ExecutionEngine.__init__) makes the
# corresponding read honestly UNAVAILABLE rather than a fabricated empty
# result -- "unavailable" and "confirmed empty" must never be conflated here,
# exactly like the position/protection UI itself must never conflate them.
READ_ROUTES = frozenset(
    {
        "/private/v1/positions",
        "/private/v1/protection",
        "/private/v1/executions",
        "/private/v1/reconciliation",
        "/private/v1/submission-outcome",
    }
)


class CoreHttpServer(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, config: CoreConfig, engine: ExecutionEngine):
        config.validate()
        self.config = config
        self.engine = engine
        self.rh_launcher = RobinhoodLoginLauncher(engine.transport)
        super().__init__((config.http_host, config.http_port), _Handler)


class _Handler(BaseHTTPRequestHandler):
    server: CoreHttpServer

    def do_GET(self) -> None:  # noqa: N802
        parsed = urlsplit(self.path)
        path = parsed.path
        if path == "/health":
            self._json(200, {"status": "UP"})
            return
        if path == "/healthz":
            if not self._authorized():
                self._json(401, {"ready": False, "code": "CORE_AUTHENTICATION_FAILED"})
                return
            health = self.server.engine.health()
            self._json(200, health)
            return
        if path == "/private/v1/robinhood/session":
            if not self._authorized():
                self._json(401, {"ready": False, "code": "CORE_AUTHENTICATION_FAILED"})
                return
            self._robinhood_session()
            return
        if path == "/private/v1/robinhood/login-status":
            if not self._authorized():
                self._json(401, {"ready": False, "code": "CORE_AUTHENTICATION_FAILED"})
                return
            self._robinhood_login_status()
            return
        if path == "/private/v1/robinhood/accounts":
            if not self._authorized():
                self._json(401, {"available": False, "code": "CORE_AUTHENTICATION_FAILED"})
                return
            self._robinhood_accounts()
            return
        if path in READ_ROUTES:
            if not self._authorized():
                self._json(401, {"status": "BLOCKED", "code": "CORE_AUTHENTICATION_FAILED"})
                return
            query = parse_qs(parsed.query)
            correlation_id = (query.get("correlationId") or [None])[0] or None
            if path == "/private/v1/positions":
                self._get_positions(correlation_id)
            elif path == "/private/v1/protection":
                self._get_protection(correlation_id)
            elif path == "/private/v1/executions":
                self._get_executions(correlation_id)
            elif path == "/private/v1/submission-outcome":
                self._get_submission_outcome(correlation_id)
            else:
                self._get_reconciliation()
            return
        self._json(404, {"status": "NOT_FOUND"})
        return

    # ---- read-only GET handlers (Phase 6) --------------------------------

    def _get_positions(self, correlation_id: str | None) -> None:
        engine = self.server.engine
        if engine.ledger is None:
            self._json(503, {"status": "UNAVAILABLE", "code": "EXECUTION_LEDGER_UNAVAILABLE"})
            return
        try:
            items = engine.operator_positions(correlation_id)
        except ExecutionBlocked as error:
            self._json(503, {"status": "UNAVAILABLE", "code": error.code})
            return
        except Exception:
            self._json(503, {"status": "UNAVAILABLE", "code": "BROKER_POSITION_READ_UNAVAILABLE"})
            return
        self._json(200, {"status": "OK", "items": items})

    def _get_protection(self, correlation_id: str | None) -> None:
        if not correlation_id:
            self._json(400, {"status": "BLOCKED", "code": "CORRELATION_ID_REQUIRED"})
            return
        engine = self.server.engine
        if engine.protection_ledger is None or engine.transition_ledger is None:
            self._json(503, {"status": "UNAVAILABLE", "code": "PROTECTION_LEDGER_UNAVAILABLE"})
            return
        legs = engine.protection_ledger.legs_for_correlation(correlation_id)
        transitions = engine.transition_ledger.for_correlation(correlation_id)
        self._json(
            200,
            {
                "status": "OK",
                "correlationId": correlation_id,
                "protectionLegs": legs,
                "transitions": transitions,
            },
        )

    def _get_executions(self, correlation_id: str | None) -> None:
        if not correlation_id:
            self._json(400, {"status": "BLOCKED", "code": "CORRELATION_ID_REQUIRED"})
            return
        engine = self.server.engine
        if engine.ledger is None:
            self._json(503, {"status": "UNAVAILABLE", "code": "EXECUTION_LEDGER_UNAVAILABLE"})
            return
        self._json(
            200,
            {
                "status": "OK",
                "correlationId": correlation_id,
                "executions": engine.ledger.executions_for_correlation(correlation_id),
                "commissions": engine.ledger.commissions_for_correlation(correlation_id),
            },
        )

    def _get_submission_outcome(self, correlation_id: str | None) -> None:
        """Lets the Node ingress sync its own SUBMISSION_UNKNOWN alerts once
        this core's own reconciliation has resolved them -- Node's
        signal_intents row is a separate durable store from this core's
        broker_submissions and never updates itself; without this route a
        Node-side ambiguous-submission alert can never clear even after the
        underlying broker order is fully reconciled here.

        correlation_id here is the wire idempotencyKey (e.g.
        "tradingview:<alertId>" / "manual:<requestId>"), the same string
        this route's other siblings use and the same one SubmissionRegistry
        keys broker_submissions by -- never Node's own separate UUID
        correlationId field."""
        if not correlation_id:
            self._json(400, {"status": "BLOCKED", "code": "CORRELATION_ID_REQUIRED"})
            return
        evidence = self.server.engine.registry.submission_evidence(correlation_id)
        if evidence is None:
            self._json(404, {"status": "NOT_FOUND", "correlationId": correlation_id})
            return
        self._json(
            200,
            {
                "status": "OK",
                "correlationId": correlation_id,
                "submissionStatus": evidence["status"],
                "reconciliationOutcome": evidence["reconciliation_outcome"],
                "reconciledAt": evidence["reconciled_at"],
            },
        )

    def _get_reconciliation(self) -> None:
        engine = self.server.engine
        ledger_available = engine.ledger is not None
        recent_runs = engine.ledger.recent_reconciliation_runs() if ledger_available else []
        protection_available = engine.protection_ledger is not None
        transition_available = engine.transition_ledger is not None
        self._json(
            200,
            {
                "status": "OK",
                "recentRuns": recent_runs,
                "recentRunsStatus": "OK" if ledger_available else "UNAVAILABLE",
                "unresolved": {
                    "hasUnresolvedSubmission": engine.registry.has_unresolved_unknown(),
                    "hasUnresolvedProtection": (
                        engine.protection_ledger.has_unresolved_unknown() if protection_available else None
                    ),
                    # Mirrors hasUnresolvedProtection: null (never a fabricated
                    # false) when transition_ledger isn't wired -- otherwise
                    # true when a management transition (e.g.
                    # MOVE_STOP_TO_BREAKEVEN) landed FAILED_UNKNOWN, including
                    # one that only ever reached mark_applying() before a
                    # crash -- see ExecutionEngine._verify_readiness's
                    # UNRESOLVED_TRANSITION_FAILURE block.
                    "hasUnresolvedTransition": (
                        engine.transition_ledger.has_unresolved_unknown() if transition_available else None
                    ),
                    "closeSubmissionUnknownCount": len(engine.registry.unresolved_close_submissions()),
                    "protectionCancelUnknownCount": (
                        len(engine.protection_ledger.unresolved_cancel_unknown_legs())
                        if protection_available
                        else None
                    ),
                },
            },
        )

    def do_POST(self) -> None:  # noqa: N802
        if self.path not in {
            "/private/v1/preview-trade",
            "/private/v1/place-trade",
            "/private/v1/close-trade",
            "/private/v1/robinhood/login",
            "/private/v1/robinhood/token",
            "/private/v1/robinhood/logout",
            "/private/v1/robinhood/launch-login",
            "/private/v1/robinhood/cancel-login",
            "/private/v1/strike-selection",
        }:
            self._json(404, {"status": "NOT_FOUND"})
            return
        if not self._authorized():
            self._json(401, {"status": "BLOCKED", "code": "CORE_AUTHENTICATION_FAILED"})
            return
        if self.headers.get_content_type() != "application/json":
            self._json(415, {"status": "BLOCKED", "code": "CONTENT_TYPE_REQUIRED"})
            return
        try:
            length = int(self.headers.get("Content-Length", ""))
        except ValueError:
            length = -1
        if length <= 0 or length > MAX_BODY_BYTES:
            self._json(413, {"status": "BLOCKED", "code": "BODY_SIZE_INVALID"})
            return
        raw = self.rfile.read(length)
        try:
            request: Any = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            self._json(400, {"status": "BLOCKED", "code": "INVALID_JSON"})
            return
        if self.path == "/private/v1/robinhood/login":
            self._robinhood_login(request)
            return
        if self.path == "/private/v1/robinhood/token":
            self._robinhood_token(request)
            return
        if self.path == "/private/v1/robinhood/logout":
            self._robinhood_logout(request)
            return
        if self.path == "/private/v1/robinhood/launch-login":
            self._robinhood_launch_login(request)
            return
        if self.path == "/private/v1/robinhood/cancel-login":
            self._robinhood_cancel_login()
            return
        if self.path == "/private/v1/strike-selection":
            self._set_strike_selection(request)
            return
        # Defense in depth (the engine's own _parse_request validates the
        # full signal shape regardless): a mis-routed request never reaches
        # the wrong broker side effect just because it landed on the wrong
        # path -- place-trade only ever opens, close-trade only ever
        # closes/flattens. Two distinct, separately-invokable operator
        # actions stay distinct at the transport boundary too.
        action = _signal_action(request)
        if self.path == "/private/v1/close-trade" and not (isinstance(action, str) and action.startswith("CLOSE_")):
            self._json(400, {"status": "BLOCKED", "code": "CLOSE_TRADE_REQUIRES_CLOSE_ACTION"})
            return
        if self.path == "/private/v1/place-trade" and not (isinstance(action, str) and action.startswith("OPEN_")):
            self._json(400, {"status": "BLOCKED", "code": "PLACE_TRADE_REQUIRES_OPEN_ACTION"})
            return
        try:
            result = (
                self.server.engine.preview(request)
                if self.path == "/private/v1/preview-trade"
                else self.server.engine.execute(request)
            )
        except ExecutionBlocked as error:
            self._json(400, {"status": "BLOCKED", "code": error.code, "message": str(error)})
            return
        except Exception:
            # This is pre-contract failure.  The caller still treats an
            # unclassified service failure conservatively and never retries.
            self._json(503, {"status": "SUBMISSION_UNKNOWN", "code": "CORE_OUTCOME_UNAVAILABLE"})
            return
        # Keep an explicit unknown outcome on 200 so the caller consumes the
        # durable ambiguity code rather than mistaking it for an HTTP failure.
        self._json(200, result.body, close=result.ambiguous)

    def _robinhood_login(self, request: Any) -> None:
        """Capture a Robinhood session using credentials the operator typed
        into the app's own dashboard, or delegate to token capture if token
        fields are supplied.
        """
        if isinstance(request, dict) and ("access_token" in request or "token" in request or "tokenData" in request):
            self._robinhood_token(request)
            return

        transport = self.server.engine.transport
        if not hasattr(transport, "login_with_credentials"):
            self._json(503, {"authenticated": False, "detail": "ROBINHOOD_TRANSPORT_UNAVAILABLE"})
            return
        if not isinstance(request, dict):
            self._json(400, {"authenticated": False, "detail": "INVALID_REQUEST_BODY"})
            return
        username = request.get("username")
        password = request.get("password")
        mfa_code = request.get("mfaCode") or None
        if not isinstance(username, str) or not isinstance(password, str) or not username or not password:
            self._json(400, {"authenticated": False, "detail": "USERNAME_AND_PASSWORD_REQUIRED"})
            return
        if mfa_code is not None and not isinstance(mfa_code, str):
            self._json(400, {"authenticated": False, "detail": "INVALID_MFA_CODE"})
            return
        try:
            result = transport.login_with_credentials(username=username, password=password, mfa_code=mfa_code)
        except Exception:
            # Never let a transport-internal failure leak exception text
            # (which could echo the submitted credentials in a traceback)
            # back over the wire.
            self._json(503, {"authenticated": False, "detail": "ROBINHOOD_LOGIN_INTERNAL_FAILURE"})
            return
        # A well-formed attempt that simply did not prove a session is a
        # legitimate outcome, not a server error -- 200 either way, exactly
        # like the durable-ambiguity convention above.
        self._json(200, result)

    def _robinhood_token(self, request: Any) -> None:
        """Capture a Robinhood session from OAuth tokens (e.g. intercepted from
        https://robinhood.com/oauth2/token/ or pasted from browser DevTools).

        Supports multiple input shapes:
        1. { "access_token": "...", "refresh_token": "...", "device_token": "...", "token_type": "Bearer" }
        2. { "token": "..." } (Bearer string or JSON string)
        3. { "tokenData": { "request": ..., "response": ... } } or { "request": ..., "response": ... }
           (matching ai-trade-bot's ROBINHOOD_TOKEN_INTERCEPTED payload format)
        4. Raw string or pasted JSON string
        """
        transport = self.server.engine.transport
        if not hasattr(transport, "save_token_session"):
            self._json(503, {"authenticated": False, "detail": "ROBINHOOD_TRANSPORT_UNAVAILABLE"})
            return

        if isinstance(request, str):
            clean = request.strip()
            if clean.startswith("{") and clean.endswith("}"):
                try:
                    request = json.loads(clean)
                except Exception:
                    request = {"access_token": clean}
            else:
                request = {"access_token": clean}

        if not isinstance(request, dict):
            self._json(400, {"authenticated": False, "detail": "INVALID_REQUEST_BODY"})
            return

        # Extract tokens from nested or flat payload
        token_data = request.get("tokenData") if isinstance(request.get("tokenData"), dict) else request
        req_part = token_data.get("request") if isinstance(token_data.get("request"), dict) else {}
        resp_part = token_data.get("response") if isinstance(token_data.get("response"), dict) else {}

        raw_access_token = (
            resp_part.get("access_token")
            or token_data.get("access_token")
            or token_data.get("token")
            or request.get("token")
        )
        if not isinstance(raw_access_token, str) or not raw_access_token.strip():
            self._json(400, {"authenticated": False, "detail": "ACCESS_TOKEN_REQUIRED"})
            return

        access_token = _clean_token_input(raw_access_token)
        if not access_token:
            self._json(400, {"authenticated": False, "detail": "ACCESS_TOKEN_REQUIRED"})
            return

        refresh_token = resp_part.get("refresh_token") or token_data.get("refresh_token")
        device_token = req_part.get("device_token") or resp_part.get("device_token") or token_data.get("device_token")
        token_type = resp_part.get("token_type") or token_data.get("token_type") or "Bearer"

        if refresh_token is not None and not isinstance(refresh_token, str):
            refresh_token = str(refresh_token)
        if device_token is not None and not isinstance(device_token, str):
            device_token = str(device_token)
        if token_type is not None and not isinstance(token_type, str):
            token_type = str(token_type)

        try:
            result = transport.save_token_session(
                access_token=access_token,
                refresh_token=refresh_token,
                device_token=device_token,
                token_type=token_type or "Bearer",
            )
        except Exception:
            self._json(503, {"authenticated": False, "detail": "ROBINHOOD_TOKEN_SAVE_FAILED"})
            return

        self._json(200, result)

    def _robinhood_logout(self, request: Any) -> None:  # noqa: ARG002
        transport = self.server.engine.transport
        if not hasattr(transport, "logout_session"):
            self._json(503, {"authenticated": False, "detail": "ROBINHOOD_TRANSPORT_UNAVAILABLE"})
            return
        try:
            result = transport.logout_session()
        except Exception:
            self._json(503, {"authenticated": False, "detail": "ROBINHOOD_LOGOUT_FAILED"})
            return
        self._json(200, result)

    def _robinhood_session(self) -> None:
        transport = self.server.engine.transport
        if not hasattr(transport, "session_status"):
            self._json(503, {"status": "UNAVAILABLE", "code": "ROBINHOOD_TRANSPORT_UNAVAILABLE"})
            return
        try:
            result = transport.session_status()
        except Exception:
            self._json(503, {"status": "UNAVAILABLE", "code": "ROBINHOOD_SESSION_STATUS_FAILED"})
            return
        self._json(200, {"status": "OK", **result})

    def _get_launcher(self) -> RobinhoodLoginLauncher:
        launcher = getattr(self.server, "rh_launcher", None)
        if launcher is None:
            transport = getattr(self.server.engine, "transport", None) if hasattr(self.server, "engine") else None
            launcher = RobinhoodLoginLauncher(transport)
            try:
                self.server.rh_launcher = launcher
            except Exception:
                pass
        return launcher

    def _robinhood_launch_login(self, request: Any) -> None:
        timeout = 300
        if isinstance(request, dict) and isinstance(request.get("timeoutSeconds"), int):
            timeout = request["timeoutSeconds"]
        launcher = self._get_launcher()
        if not launcher.is_available:
            self._json(503, {"launched": False, "detail": "PLAYWRIGHT_NOT_AVAILABLE"})
            return
        result = launcher.launch(timeout_seconds=timeout)
        self._json(200, result)

    def _robinhood_accounts(self) -> None:
        transport = self.server.engine.transport
        if not hasattr(transport, "list_accounts"):
            self._json(503, {"available": False, "reason": "ROBINHOOD_TRANSPORT_UNAVAILABLE", "accounts": []})
            return
        self._json(200, transport.list_accounts())

    def _robinhood_login_status(self) -> None:
        launcher = self._get_launcher()
        self._json(200, launcher.status())

    def _robinhood_cancel_login(self) -> None:
        launcher = self._get_launcher()
        self._json(200, launcher.cancel())

    def _set_strike_selection(self, request: Any) -> None:
        if not isinstance(request, dict):
            self._json(400, {"status": "BLOCKED", "code": "INVALID_REQUEST_BODY"})
            return
        # All fields are optional (any may be changed independently), but an
        # unrecognized key is rejected rather than silently ignored -- a
        # typo'd field name here must not read as "no change requested".
        if not set(request).issubset(
            {"metric", "listedOffsetRank", "maxOptionSpreadDollars", "maxOptionSpreadPercent",
             "maxContractPremiumDollars"}
        ):
            self._json(400, {"status": "BLOCKED", "code": "UNSUPPORTED_FIELD"})
            return
        metric = request.get("metric")
        if metric is not None and not isinstance(metric, str):
            self._json(400, {"status": "BLOCKED", "code": "INVALID_STRIKE_METRIC"})
            return
        rank = request.get("listedOffsetRank")
        if rank is not None and (isinstance(rank, bool) or not isinstance(rank, int)):
            self._json(400, {"status": "BLOCKED", "code": "INVALID_LISTED_OFFSET_RANK"})
            return
        # Wire values are strings (matching the rest of this app's decimal
        # fields, e.g. management-policy percentages) so a float-precision
        # JSON number is never silently rounded before it reaches Decimal.
        spread_dollars_raw = request.get("maxOptionSpreadDollars")
        if spread_dollars_raw is not None and not isinstance(spread_dollars_raw, str):
            self._json(400, {"status": "BLOCKED", "code": "INVALID_MAX_OPTION_SPREAD_DOLLARS"})
            return
        spread_percent_raw = request.get("maxOptionSpreadPercent")
        if spread_percent_raw is not None and not isinstance(spread_percent_raw, str):
            self._json(400, {"status": "BLOCKED", "code": "INVALID_MAX_OPTION_SPREAD_PERCENT"})
            return
        premium_dollars_raw = request.get("maxContractPremiumDollars")
        if premium_dollars_raw is not None and not isinstance(premium_dollars_raw, str):
            self._json(400, {"status": "BLOCKED", "code": "INVALID_MAX_CONTRACT_PREMIUM_DOLLARS"})
            return
        try:
            spread_dollars = Decimal(spread_dollars_raw) if spread_dollars_raw is not None else None
            spread_percent = Decimal(spread_percent_raw) if spread_percent_raw is not None else None
            premium_dollars = Decimal(premium_dollars_raw) if premium_dollars_raw is not None else None
        except (InvalidOperation, ValueError):
            self._json(400, {"status": "BLOCKED", "code": "INVALID_MAX_OPTION_SPREAD_VALUE"})
            return
        try:
            summary = self.server.engine.set_strike_selection(
                metric=metric,
                listed_offset_rank=rank,
                max_option_spread_dollars=spread_dollars,
                max_option_spread_percent=spread_percent,
                max_contract_premium_dollars=premium_dollars,
            )
        except ValueError as error:
            self._json(400, {"status": "BLOCKED", "code": "INVALID_STRIKE_SELECTION", "message": str(error)})
            return
        self._json(200, {"status": "OK", "strikeSelection": summary})

    def _authorized(self) -> bool:
        supplied = self.headers.get("Authorization", "")
        expected = f"Bearer {self.server.config.service_token}"
        return hmac.compare_digest(supplied.encode("utf-8"), expected.encode("utf-8"))

    def _json(self, status: int, body: dict[str, Any], *, close: bool = False) -> None:
        payload = json.dumps(body, separators=(",", ":"), sort_keys=True).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.send_header("Cache-Control", "no-store")
        if close:
            self.send_header("Connection", "close")
            self.close_connection = True
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, format: str, *args) -> None:  # noqa: A002
        # Avoid accidentally logging authorization or trading payload data.
        return


def _signal_action(request: Any) -> Any:
    """Best-effort, non-raising extraction of request["signal"]["action"] for
    the place-trade/close-trade action-family guard above. Any malformed
    shape here is deliberately left for the engine's own full _parse_request
    validation to reject with a precise code -- this helper only ever needs
    to know "is it unambiguously OPEN_/CLOSE_", never validate the rest."""
    if not isinstance(request, dict):
        return None
    signal = request.get("signal")
    if not isinstance(signal, dict):
        return None
    return signal.get("action")
