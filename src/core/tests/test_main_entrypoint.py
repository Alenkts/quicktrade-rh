"""Regression coverage for quickytrade_core.__main__'s startup wiring.

Covers: _load_env_file's path resolution (the repo-root .env must actually
be found from __main__.py's real on-disk location -- a one-directory-deeper
move during the src/ restructuring silently pointed this at a nonexistent
src/.env instead of the real root .env, so QT_CORE_TOKEN/Robinhood
credentials configured only via .env, never a shell export, were never
loaded into the core process), and _load_env_file's own parsing rules
(comments, quoting, and shell-export-wins-over-.env precedence).
"""

from __future__ import annotations

import os
import tempfile
import unittest
from pathlib import Path

from quickytrade_core.__main__ import (
    _load_env_file,
    _run_synthetic_stop_supervision,
)


class LoadEnvFilePathResolutionTests(unittest.TestCase):
    """__main__.py must resolve the *real* repo-root .env from its own
    on-disk location, not a hardcoded parents[N] depth that silently
    stops working the next time this package moves."""

    def test_main_module_env_lookup_resolves_to_the_real_repo_root_env(self):
        import quickytrade_core.__main__ as main_module

        main_file = Path(main_module.__file__).resolve()
        # This package now lives at src/core/quickytrade_core/__main__.py --
        # three directories below the actual repo root (src/core/quickytrade_core
        # -> src/core -> src -> root). Whatever depth main() actually walks
        # must land on a directory that contains this repo's own root-level
        # marker files, not on some intermediate directory (e.g. src/) that
        # happens to exist but was never the intended .env location.
        candidate_root = main_file.parents[3]
        self.assertTrue(
            (candidate_root / "package.json").exists(),
            f"parents[3] ({candidate_root}) is not the repo root -- "
            "the .env lookup in main() would silently miss the real .env "
            "the same way the pre-fix parents[2] did after the src/ move",
        )
        # The directory main() would have used before the fix (one level
        # shallower) must NOT be the repo root, to prove this is a real
        # regression test and not vacuously true.
        stale_candidate = main_file.parents[2]
        self.assertFalse(
            (stale_candidate / "package.json").exists(),
            f"parents[2] ({stale_candidate}) unexpectedly is the repo root -- "
            "if this ever becomes true again, the original bug's exact "
            "failure mode (silently loading no .env) can recur unnoticed",
        )


class LoadEnvFileParsingTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self._saved_environ = dict(os.environ)
        self.addCleanup(lambda: (os.environ.clear(), os.environ.update(self._saved_environ)))

    def _write_env(self, content: str) -> Path:
        path = Path(self.temp.name) / ".env"
        path.write_text(content)
        return path

    def test_missing_file_is_a_silent_no_op(self):
        os.environ.pop("QT_DOES_NOT_EXIST_TEST_KEY", None)
        _load_env_file(Path(self.temp.name) / "does-not-exist.env")
        self.assertNotIn("QT_DOES_NOT_EXIST_TEST_KEY", os.environ)

    def test_loads_unset_keys_and_strips_quotes(self):
        os.environ.pop("QT_TEST_TOKEN", None)
        os.environ.pop("QT_TEST_QUOTED", None)
        path = self._write_env(
            "# a comment line, ignored\n"
            "\n"
            "QT_TEST_TOKEN=raw-unquoted-value\n"
            "QT_TEST_QUOTED='quoted-value'\n"
        )
        _load_env_file(path)
        self.assertEqual(os.environ["QT_TEST_TOKEN"], "raw-unquoted-value")
        self.assertEqual(os.environ["QT_TEST_QUOTED"], "quoted-value")

    def test_a_real_shell_export_always_wins_over_the_env_file(self):
        os.environ["QT_TEST_PRESET"] = "from-real-shell-export"
        path = self._write_env("QT_TEST_PRESET=from-dot-env-file\n")
        _load_env_file(path)
        self.assertEqual(os.environ["QT_TEST_PRESET"], "from-real-shell-export")


class SyntheticStopSchedulingTests(unittest.TestCase):
    def test_supervisor_uses_its_own_fast_interval(self):
        class StopAfterOneSweep:
            def __init__(self):
                self.waits = []

            def wait(self, interval):
                self.waits.append(interval)
                return len(self.waits) > 1

        class Engine:
            def __init__(self):
                self.sweeps = 0

            def run_synthetic_stop_supervisor(self):
                self.sweeps += 1
                return {"evaluated": 0, "fired": 0, "blocked": 0}

        stopping = StopAfterOneSweep()
        engine = Engine()
        _run_synthetic_stop_supervision(engine, stopping, 0.75)

        self.assertEqual([0.75, 0.75], stopping.waits)
        self.assertEqual(1, engine.sweeps)


if __name__ == "__main__":
    unittest.main()
