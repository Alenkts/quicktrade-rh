"""Interactive Robinhood login window launcher with automated OAuth token capture.

Uses Playwright with Google Chrome (channel='chrome') or Chromium to open a dedicated
login window navigated to https://robinhood.com/login. Intercepts network responses
on /oauth2/token/ and Authorization headers, persists session pickle via
RobinhoodTransport.save_token_session, and closes the browser automatically.
"""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable
from typing import Any

logger = logging.getLogger(__name__)

_PLAYWRIGHT_AVAILABLE = False
try:
    from playwright.sync_api import sync_playwright  # type: ignore

    _PLAYWRIGHT_AVAILABLE = True
except ImportError:
    _PLAYWRIGHT_AVAILABLE = False


class RobinhoodLoginLauncher:
    """Manages the background execution of the Robinhood interactive login window."""

    def __init__(self, transport: Any) -> None:
        self.transport = transport
        self._lock = threading.Lock()
        self._thread: threading.Thread | None = None
        self._status: str = "IDLE"  # IDLE, LAUNCHING, AWAITING_LOGIN, CAPTURED, CLOSED_BY_USER, TIMED_OUT, ERROR
        self._detail: str = ""
        self._started_at: float | None = None
        self._captured_token: str | None = None
        self._cancel_requested: bool = False
        self._browser: Any = None

    @property
    def is_available(self) -> bool:
        return _PLAYWRIGHT_AVAILABLE

    def status(self) -> dict[str, Any]:
        with self._lock:
            return {
                "available": _PLAYWRIGHT_AVAILABLE,
                "status": self._status,
                "detail": self._detail,
                "startedAt": self._started_at,
                "authenticated": self.transport.readiness().connected if self.transport else False,
            }

    def launch(self, timeout_seconds: int = 300, on_success: Callable[[], None] | None = None) -> dict[str, Any]:
        if not _PLAYWRIGHT_AVAILABLE:
            return {"launched": False, "detail": "PLAYWRIGHT_NOT_INSTALLED"}

        with self._lock:
            if self._status in ("LAUNCHING", "AWAITING_LOGIN") and self._thread and self._thread.is_alive():
                return {"launched": True, "status": self._status, "detail": "LOGIN_WINDOW_ALREADY_ACTIVE"}

            self._status = "LAUNCHING"
            self._detail = "Opening Robinhood login window..."
            self._started_at = time.time()
            self._cancel_requested = False
            self._captured_token = None

            self._thread = threading.Thread(
                target=self._run_login_flow,
                args=(timeout_seconds, on_success),
                name="robinhood-login-launcher",
                daemon=True,
            )
            self._thread.start()

        return {"launched": True, "status": "LAUNCHING", "detail": "LOGIN_WINDOW_SPAWNED"}

    def cancel(self) -> dict[str, Any]:
        with self._lock:
            self._cancel_requested = True
            if self._browser:
                try:
                    self._browser.close()
                except Exception:
                    pass
            if self._status in ("LAUNCHING", "AWAITING_LOGIN"):
                self._status = "IDLE"
                self._detail = "Login cancelled by operator."
        return {"cancelled": True, "status": "IDLE"}

    def _run_login_flow(self, timeout_seconds: int, on_success: Callable[[], None] | None) -> None:
        logger.info("RobinhoodLoginLauncher: starting login window session...")
        captured_data: dict[str, Any] = {}
        stop_event = threading.Event()

        try:
            with sync_playwright() as p:
                # Launch headful Chrome or fallback to Chromium
                browser = None
                try:
                    browser = p.chromium.launch(
                        headless=False,
                        channel="chrome",
                        args=[
                            "--disable-blink-features=AutomationControlled",
                            "--window-size=520,780",
                        ],
                    )
                except Exception as e:
                    logger.info("RobinhoodLoginLauncher: channel='chrome' launch fallback: %s", e)
                    browser = p.chromium.launch(
                        headless=False,
                        args=[
                            "--disable-blink-features=AutomationControlled",
                            "--window-size=520,780",
                        ],
                    )

                self._browser = browser

                context = browser.new_context(
                    viewport={"width": 500, "height": 740},
                    user_agent=(
                        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36"
                    ),
                )

                page = context.new_page()

                def on_response(response: Any) -> None:
                    url = response.url or ""
                    if "/oauth2/token/" in url:
                        try:
                            if response.status in (200, 201):
                                body = response.json()
                                if body and body.get("access_token"):
                                    logger.info("RobinhoodLoginLauncher: intercepted /oauth2/token/ response!")
                                    captured_data["response"] = body
                                    stop_event.set()
                        except Exception as ex:
                            logger.debug("RobinhoodLoginLauncher: response json parse error: %s", ex)

                def on_request(request: Any) -> None:
                    headers = request.headers or {}
                    auth = headers.get("authorization") or headers.get("Authorization")
                    url = request.url or ""
                    if auth and ("api.robinhood.com" in url or "bonfire.robinhood.com" in url):
                        clean = auth.replace("Bearer ", "").replace("bearer ", "").strip()
                        if len(clean) > 20 and not captured_data.get("access_token"):
                            logger.info("RobinhoodLoginLauncher: intercepted Authorization header on %s", url)
                            captured_data["access_token"] = clean

                page.on("response", on_response)
                page.on("request", on_request)

                def on_page_close(_: Any) -> None:
                    stop_event.set()

                page.on("close", on_page_close)

                with self._lock:
                    self._status = "AWAITING_LOGIN"
                    self._detail = "Waiting for operator login & MFA approval in browser window..."

                try:
                    page.goto("https://robinhood.com/login", wait_until="domcontentloaded")
                except Exception as e:
                    if self._cancel_requested:
                        return
                    logger.warning("RobinhoodLoginLauncher: page.goto warning: %s", e)

                # Wait for token capture, cancellation, close, or timeout
                start_time = time.time()
                while not stop_event.is_set():
                    if self._cancel_requested:
                        break
                    if time.time() - start_time > timeout_seconds:
                        with self._lock:
                            self._status = "TIMED_OUT"
                            self._detail = f"Login timed out after {timeout_seconds} seconds."
                        break
                    time.sleep(0.5)

                try:
                    browser.close()
                except Exception:
                    pass

        except Exception as e:
            logger.error("RobinhoodLoginLauncher: unexpected error in browser session: %s", type(e).__name__)
            with self._lock:
                self._status = "ERROR"
                self._detail = f"Browser session error: {type(e).__name__}"
            return

        # Process token capture
        token_payload = captured_data.get("response") or captured_data
        access_token = token_payload.get("access_token")
        if access_token and self.transport and hasattr(self.transport, "save_token_session"):
            refresh_token = token_payload.get("refresh_token")
            device_token = token_payload.get("device_token")
            token_type = token_payload.get("token_type", "Bearer")
            save_result = self.transport.save_token_session(
                access_token=access_token,
                refresh_token=refresh_token,
                device_token=device_token,
                token_type=token_type,
            )
            with self._lock:
                if save_result.get("authenticated"):
                    self._status = "CAPTURED"
                    self._detail = f"Successfully authenticated! Token saved to {self.transport.config.rh_pickle_path}."
                    logger.info("RobinhoodLoginLauncher: session saved and proven successfully!")
                    if on_success:
                        try:
                            on_success()
                        except Exception:
                            pass
                else:
                    self._status = "ERROR"
                    self._detail = f"Token saved but verification failed: {save_result.get('detail')}"
        else:
            with self._lock:
                if self._status == "AWAITING_LOGIN":
                    self._status = "CLOSED_BY_USER"
                    self._detail = "Browser window closed without completing login."
