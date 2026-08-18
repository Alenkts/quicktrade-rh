"""Run the long-lived loopback TWS core service."""

from __future__ import annotations

import logging
import os
import signal
import threading
from pathlib import Path

from .config import CoreConfig
from .domain import BrokerTransport
from .engine import ExecutionEngine
from .execution_ledger import ExecutionLedger
from .http_service import CoreHttpServer
from .ibapi_transport import OfficialIbapiTransport
from .protection import ProtectionLedger
from .registry import SubmissionRegistry
from .rh_transport import RobinhoodTransport
from .transitions import TransitionLedger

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
    """Background reconciliation + protection + transition sweep, on the same
    interval and the same thread."""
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
            # Robinhood has no option stop order, so every stop-loss leg is a
            # synthetic (app-held) trigger. This pass is the entire stop
            # mechanism there; it is a no-op for IBKR, where the broker holds
            # the stop itself.
            synthetic = engine.run_synthetic_stop_supervisor()
            if synthetic["fired"] or synthetic["blocked"]:
                logger.warning(
                    "Synthetic stop supervisor: %d evaluated, %d fired, %d blocked/unresolved",
                    synthetic["evaluated"], synthetic["fired"], synthetic["blocked"],
                )
        except Exception:
            logger.exception("Synthetic stop supervision failed; will retry next interval")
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


def main() -> None:
    _load_env_file(Path(__file__).resolve().parent.parent / ".env")
    config = CoreConfig.from_environment()
    registry = SubmissionRegistry(config.state_db_path)
    ledger = ExecutionLedger(registry.connection, registry.lock)
    protection_ledger = ProtectionLedger(
        registry.connection,
        registry.lock,
        # Robinhood has no one-cancels-all, so a filled sibling proves nothing
        # about the paired leg. The ledger hard-refuses mark_cancelled_by_oca
        # there; the engine actively cancels and requires confirmation.
        broker_oca_guaranteed=(config.broker_mode != "robinhood"),
    )
    transition_ledger = TransitionLedger(registry.connection, registry.lock)

    transport: BrokerTransport
    if config.broker_mode == "robinhood":
        # Robinhood has no fill-callback stream: the transport polls
        # executions into the ledger itself (RobinhoodTransport.reconcile).
        transport = RobinhoodTransport(config, ledger)
    else:
        transport = OfficialIbapiTransport(config, ledger)

    server: CoreHttpServer | None = None
    stopping = threading.Event()
    reconciliation_thread: threading.Thread | None = None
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

        server.serve_forever(poll_interval=0.25)
    finally:
        stopping.set()
        if reconciliation_thread is not None:
            reconciliation_thread.join(timeout=5)
        if server is not None:
            server.server_close()
        transport.stop()
        registry.close()


if __name__ == "__main__":
    main()

