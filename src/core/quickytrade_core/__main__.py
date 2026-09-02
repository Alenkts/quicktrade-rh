"""Run the long-lived loopback Robinhood execution core service."""

from __future__ import annotations

import logging
import os
import signal
import threading
import time
from pathlib import Path

from .config import CoreConfig
from .domain import BrokerTransport
from .engine import ExecutionEngine
from .execution_ledger import ExecutionLedger
from .http_service import CoreHttpServer
from .protection import ProtectionLedger, TransitionLedger
from .registry import SubmissionRegistry
from .rh_transport import RobinhoodTransport

logger = logging.getLogger(__name__)


def _load_env_file(path: Path) -> None:
    """Load project-local `.env` (gitignored) into os.environ for keys that
    aren't already set, so a real shell export always takes precedence. No
    python-dotenv dependency — this package deliberately stays stdlib-only.
    """
    try:
        content = path.read_text()
    except OSError:
        return
    for line in content.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or "=" not in stripped:
            continue
        key, _, value = stripped.partition("=")
        key = key.strip()
        value = value.strip()
        if len(value) >= 2 and value[0] in "\"'" and value[0] == value[-1]:
            value = value[1:-1]
        os.environ.setdefault(key, value)


def _run_periodic_reconciliation(
    transport: BrokerTransport,
    engine: ExecutionEngine,
    ledger: ExecutionLedger,
    stopping: threading.Event,
    interval_seconds: float,
) -> None:
    """Background broker reconciliation, protection, and transition sweep."""
    while not stopping.wait(interval_seconds):
        try:
            if hasattr(transport, "reconcile"):
                transport.reconcile("PERIODIC")
        except Exception:
            logger.exception("Periodic reconciliation sweep failed; will retry next interval")
        try:
            # H7: resolve working protection legs against broker execution
            # evidence, so the ledger stops holding SUBMITTED legs for
            # positions that closed hours ago.
            resolved = engine.reconcile_protection_legs()
            if resolved["filled"] or resolved["cancelled"]:
                logger.info(
                    "Protection reconciliation resolved %d filled and %d OCA-cancelled leg(s)",
                    resolved["filled"], resolved["cancelled"],
                )
        except Exception:
            logger.exception("Protection-leg reconciliation failed; will retry next interval")
        try:
            stale_entries = engine.stale_working_entries()
            if stale_entries:
                logger.warning(
                    "%d app-owned entry order(s) have rested unfilled longer than the signal age budget; "
                    "a fill now executes a signal this app would itself reject as expired: %s",
                    len(stale_entries), stale_entries,
                )
        except Exception:
            logger.exception("Stale-entry check failed; will retry next interval")
        try:
            candidates = ledger.sweep_candidate_correlation_ids()
        except Exception:
            logger.exception("Listing protection/transition candidates failed; will retry next interval")
            candidates = []
        for correlation_id in candidates:
            try:
                engine.ensure_protection(correlation_id)
            except Exception:
                logger.exception(
                    "Protection sweep failed for correlation_id %s; will retry next interval", correlation_id
                )
            try:
                engine.ensure_transitions(correlation_id)
            except Exception:
                logger.exception(
                    "Transition sweep failed for correlation_id %s; will retry next interval", correlation_id
                )


def _run_synthetic_stop_supervision(
    engine: ExecutionEngine,
    stopping: threading.Event,
    interval_seconds: float,
) -> None:
    """Evaluate app-held stop triggers on their own low-latency cadence.

    Reconciliation can perform several Robinhood reads and is intentionally
    much slower. Coupling stops to that sweep made the worst-case detection
    delay roughly the full reconciliation interval plus sweep duration.
    """
    while not stopping.wait(interval_seconds):
        try:
            synthetic = engine.run_synthetic_stop_supervisor()
            if synthetic["fired"] or synthetic["blocked"]:
                logger.warning(
                    "Synthetic stop supervisor: %d evaluated, %d fired, %d blocked/unresolved",
                    synthetic["evaluated"], synthetic["fired"], synthetic["blocked"],
                )
        except Exception:
            logger.exception("Synthetic stop supervision failed; will retry next interval")


def _configure_logging() -> None:
    """Attach a handler so this process's log output actually goes somewhere.

    Nothing in this package ever configured logging, so Python's last-resort
    handler applied: WARNING and above went to stderr with no timestamp, and
    every logger.info -- order submissions, reconciliation sweeps, session
    capture, the risk breakers below -- was dropped on the floor. The app's
    own core-process log panel showed "(no output yet)" for exactly that
    reason, and a live order left no operator-visible trace at all.

    stdout/stderr are what the parent server.mjs captures for that panel, so
    a stream handler is the whole requirement; QT_CORE_LOG_FILE additionally
    keeps a durable copy for after the process is gone. Level is
    QT_CORE_LOG_LEVEL (default INFO).
    """
    level_name = os.environ.get("QT_CORE_LOG_LEVEL", "INFO").upper().strip()
    level = getattr(logging, level_name, logging.INFO)
    root = logging.getLogger()
    root.setLevel(level)
    root.handlers.clear()

    formatter = logging.Formatter("%(asctime)s %(levelname)s [%(name)s] %(message)s")
    stream_handler = logging.StreamHandler()
    stream_handler.setFormatter(formatter)
    root.addHandler(stream_handler)

    log_file = os.environ.get("QT_CORE_LOG_FILE", "").strip()
    if log_file:
        try:
            path = Path(log_file).expanduser()
            path.parent.mkdir(parents=True, exist_ok=True)
            file_handler = logging.FileHandler(path, encoding="utf-8")
            file_handler.setFormatter(formatter)
            root.addHandler(file_handler)
        except OSError:
            # An unwritable log path must never stop the core from starting;
            # the stream handler above already guarantees output survives.
            logger.warning("Could not open QT_CORE_LOG_FILE; continuing with console logging only")


def main() -> None:
    _configure_logging()
    # __main__.py now lives at src/core/quickytrade_core/__main__.py (one
    # directory deeper than the pre-restructuring core/quickytrade_core/__main__.py),
    # so the repo root is parents[3] (src/core/quickytrade_core -> src/core ->
    # src -> root), not parents[2] -- that used to silently resolve to src/.env
    # (which never existed) instead of the real root .env, so QT_CORE_TOKEN,
    # Robinhood credentials, etc. configured only via .env (not a shell
    # export) were never actually loaded into the core process.
    _load_env_file(Path(__file__).resolve().parents[3] / ".env")
    config = CoreConfig.from_environment()
    registry = SubmissionRegistry(config.state_db_path)
    ledger = ExecutionLedger(registry.connection, registry.lock)
    protection_ledger = ProtectionLedger(
        registry.connection,
        registry.lock,
        # Robinhood has no one-cancels-all, so a filled sibling proves nothing
        # about the paired leg. The ledger hard-refuses mark_cancelled_by_oca;
        # the engine actively cancels and requires confirmation.
        broker_oca_guaranteed=False,
    )
    transition_ledger = TransitionLedger(registry.connection, registry.lock)

    # Robinhood has no fill-callback stream: the transport polls executions
    # into the ledger itself (RobinhoodTransport.reconcile).
    transport: BrokerTransport = RobinhoodTransport(config, ledger)

    server: CoreHttpServer | None = None
    stopping = threading.Event()
    reconciliation_thread: threading.Thread | None = None
    synthetic_stop_thread: threading.Thread | None = None
    try:
        transport.start()
        engine = ExecutionEngine(
            config=config,
            transport=transport,
            registry=registry,
            ledger=ledger,
            protection_ledger=protection_ledger,
            transition_ledger=transition_ledger,
        )
        server = CoreHttpServer(config, engine)

        def stop(signum, frame) -> None:  # noqa: ARG001
            stopping.set()
            if server is not None:
                threading.Thread(target=server.shutdown, daemon=True).start()

        signal.signal(signal.SIGINT, stop)
        signal.signal(signal.SIGTERM, stop)

        reconciliation_thread = threading.Thread(
            target=_run_periodic_reconciliation,
            args=(transport, engine, ledger, stopping, config.reconciliation_interval_seconds),
            name="quickytrade-reconciliation",
            daemon=True,
        )
        reconciliation_thread.start()
        synthetic_stop_thread = threading.Thread(
            target=_run_synthetic_stop_supervision,
            args=(engine, stopping, config.synthetic_stop_interval_seconds),
            name="quickytrade-synthetic-stops",
            daemon=True,
        )
        synthetic_stop_thread.start()

        server.serve_forever(poll_interval=0.25)
    finally:
        stopping.set()
        # A shared 5-second deadline for both joins, not 5 seconds each --
        # two threads to join no longer means twice the worst-case shutdown
        # stall if one of them is hung on a slow broker call.
        shutdown_deadline = time.monotonic() + 5
        if reconciliation_thread is not None:
            reconciliation_thread.join(timeout=max(0.0, shutdown_deadline - time.monotonic()))
        if synthetic_stop_thread is not None:
            synthetic_stop_thread.join(timeout=max(0.0, shutdown_deadline - time.monotonic()))
        if server is not None:
            server.server_close()
        transport.stop()
        registry.close()


if __name__ == "__main__":
    main()
