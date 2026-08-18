"""POST /private/v1/robinhood/login -- credential capture through the app
itself, rather than ROBINHOOD_USERNAME/ROBINHOOD_PASSWORD environment
variables.

Covers: auth-required (401, matching every other endpoint), rejected when
broker_mode is not "robinhood", malformed/missing body, a proven login
updates readiness()/health() immediately without a restart, a failed login
never leaks the raw robin_stocks response or exception text, and the
password is never present anywhere in the JSON response.
"""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from test_execution import http_exchange  # noqa: E402 -- reuse the shared HTTP-exchange harness
from test_rh_transport import _FakeRobinStocks  # noqa: E402 -- reuse the shared robin_stocks fake

from quickytrade_core import rh_transport
from quickytrade_core.config import CoreConfig
from quickytrade_core.engine import ExecutionEngine
from quickytrade_core.registry import SubmissionRegistry
from quickytrade_core.rh_transport import RobinhoodTransport


class RobinhoodLoginEndpointTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.config = CoreConfig(
            broker_mode="robinhood",
            selected_account="RH_LOGIN_TEST",
            rh_account_number="RH_LOGIN_TEST",
            # rh_simulated=False so a failed login actually sets
            # blocking_reason (login_with_credentials only does that in live
            # mode -- simulated mode tolerates an unproven session since no
            # broker call is ever made). That requires satisfying
            # CoreConfig.validate()'s live-Robinhood confirmation gate too,
            # which is orthogonal to what these tests cover.
            rh_simulated=False,
            live_trading_confirmed=True,
            rh_pickle_path=Path(self.temp.name) / "robinhood.pickle",
            state_db_path=Path(self.temp.name) / "state.sqlite3",
            service_token="x" * 32,
        )
        self.registry = SubmissionRegistry(self.config.state_db_path)
        self.fake_rh = _FakeRobinStocks()
        patcher = mock.patch.multiple(rh_transport, rh=self.fake_rh, _ROBIN_STOCKS_AVAILABLE=True)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.transport = RobinhoodTransport(self.config)
        self.engine = ExecutionEngine(config=self.config, transport=self.transport, registry=self.registry)

    def tearDown(self):
        self.registry.close()
        self.temp.cleanup()

    def _request(self, body: dict | None, *, path="/private/v1/robinhood/login", authorized=True) -> bytes:
        payload = b"" if body is None else json.dumps(body).encode("utf-8")
        headers = f"Host: localhost\r\nContent-Type: application/json\r\nContent-Length: {len(payload)}\r\n"
        if authorized:
            headers += f"Authorization: Bearer {self.config.service_token}\r\n"
        return f"POST {path} HTTP/1.1\r\n{headers}\r\n".encode() + payload

    def test_requires_authorization(self):
        status, body = http_exchange(
            self.config, self.engine,
            self._request({"username": "u", "password": "p"}, authorized=False),
        )
        self.assertEqual(401, status)
        self.assertEqual("CORE_AUTHENTICATION_FAILED", body["code"])

    def test_rejected_when_broker_mode_is_not_robinhood(self):
        # http_exchange's fake server takes `config` and `engine` as two
        # independent attributes -- _robinhood_login reads only
        # self.server.config.broker_mode, so a bare, never-.validate()'d
        # CoreConfig is enough here without opening a second SQLite file
        # (SubmissionRegistry is owner-only-locked per database path).
        ibkr_config = CoreConfig(broker_mode="ibkr", service_token="x" * 32)
        status, body = http_exchange(
            ibkr_config, self.engine,
            self._request({"username": "u", "password": "p"}),
        )
        self.assertEqual(400, status)
        self.assertFalse(body["authenticated"])
        self.assertEqual("ROBINHOOD_MODE_NOT_ACTIVE", body["detail"])
        self.assertEqual(self.fake_rh.placed_orders, [])  # never even reached the transport

    def test_missing_password_is_rejected_without_calling_robin_stocks(self):
        status, body = http_exchange(self.config, self.engine, self._request({"username": "u"}))
        self.assertEqual(400, status)
        self.assertFalse(body["authenticated"])
        self.assertEqual("USERNAME_AND_PASSWORD_REQUIRED", body["detail"])

    def test_non_string_mfa_code_is_rejected(self):
        status, body = http_exchange(
            self.config, self.engine,
            self._request({"username": "u", "password": "p", "mfaCode": 123456}),
        )
        self.assertEqual(400, status)
        self.assertEqual("INVALID_MFA_CODE", body["detail"])

    def test_malformed_json_body_is_rejected(self):
        payload = b"not-json!"
        raw_request = (
            f"POST /private/v1/robinhood/login HTTP/1.1\r\n"
            f"Host: localhost\r\nContent-Type: application/json\r\n"
            f"Content-Length: {len(payload)}\r\n"
            f"Authorization: Bearer {self.config.service_token}\r\n\r\n"
        ).encode() + payload
        status, body = http_exchange(self.config, self.engine, raw_request)
        self.assertEqual(400, status)
        self.assertEqual("INVALID_JSON", body["code"])

    def test_proven_login_updates_readiness_immediately_without_a_restart(self):
        self.fake_rh._login_result = {"access_token": "tok"}
        before = self.transport.readiness()
        self.assertFalse(before.connected)  # start() was never called; live mode begins unproven.

        status, body = http_exchange(
            self.config, self.engine,
            self._request({"username": "operator", "password": "hunter2"}),
        )

        self.assertEqual(200, status)
        self.assertTrue(body["authenticated"])
        self.assertEqual("AUTHENTICATED", body["detail"])
        after = self.transport.readiness()
        self.assertTrue(after.connected)
        self.assertIsNone(after.blocking_reason)

    def test_failed_login_sets_a_blocking_reason_and_never_leaks_the_password(self):
        self.fake_rh._login_result = {"detail": "incorrect"}

        status, body = http_exchange(
            self.config, self.engine,
            self._request({"username": "operator", "password": "hunter2-should-never-appear"}),
        )

        self.assertEqual(200, status)
        self.assertFalse(body["authenticated"])
        response_text = json.dumps(body)
        self.assertNotIn("hunter2", response_text)
        readiness = self.transport.readiness()
        self.assertFalse(readiness.connected)
        self.assertIsNotNone(readiness.blocking_reason)
        self.assertIn("ROBINHOOD_AUTHENTICATION_UNPROVEN", readiness.blocking_reason)

    def test_login_request_exception_returns_a_generic_detail_not_the_exception_text(self):
        self.fake_rh._login_result = RuntimeError("some internal robin_stocks detail with hunter2-password")

        with self.assertLogs("quickytrade_core.rh_transport", level="WARNING") as captured:
            status, body = http_exchange(
                self.config, self.engine,
                self._request({"username": "operator", "password": "hunter2-password"}),
            )

        self.assertEqual(200, status)
        self.assertFalse(body["authenticated"])
        self.assertNotIn("hunter2", json.dumps(body))
        # The exception text itself (which, in this test, deliberately
        # embeds the password to simulate a library that echoes request
        # detail) must never reach a log line either -- only the exception's
        # type name may.
        self.assertNotIn("hunter2", "\n".join(captured.output))

    def test_health_reports_robinhood_auth_required_until_a_session_is_proven(self):
        # Mirrors production: __main__.py always calls transport.start()
        # before the HTTP server is up. With no cached pickle and no
        # env-configured credentials, that leaves the session unproven --
        # exactly the state an operator opening the dashboard for the first
        # time would see.
        self.transport.start()
        self.assertTrue(self.engine.health()["robinhoodAuthRequired"])

        self.fake_rh._login_result = {"access_token": "tok"}
        http_exchange(self.config, self.engine, self._request({"username": "u", "password": "p"}))

        self.assertFalse(self.engine.health()["robinhoodAuthRequired"])


if __name__ == "__main__":
    unittest.main()
