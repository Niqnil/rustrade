"""Tests for cargo_test_public_log.py: `python3 -I .github/scripts/test_cargo_test_public_log.py`."""

import os
import sys
import unittest

# Leave no __pycache__ beside the scripts.
sys.dont_write_bytecode = True
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from cargo_test_public_log import public_lines  # noqa: E402

# A failing run as cargo prints it, with printed figures, a panic message and stray logs.
RUN = """\
   Compiling rustrade-execution v0.25.0 (/home/runner/work/rustrade/rustrade-execution)
    Finished `test` profile [unoptimized + debuginfo] target(s) in 1m 02s
     Running tests/ibkr_execution.rs (target/debug/deps/ibkr_execution-0123abcd)

running 3 tests
test test_connection ... ok
test test_fetch_balances ... FAILED
test test_place_moo_order_premarket ... ignored, needs the pre-market
2026-12-19T00:00:00Z DEBUG ibapi: net liquidation 1003456.78 USD
    1003456.78

failures:

---- test_fetch_balances stdout ----
USD balance: 1003456.78
thread 'test_fetch_balances' (33633) panicked at rustrade-execution/tests/ibkr_execution.rs:512:9:
assertion `left == right` failed: account DU1234567 balance 1003456.78
  left: 1003456.78
 right: 0
note: run with `RUST_BACKTRACE=1` environment variable to display a backtrace


failures:
    test_fetch_balances

test result: FAILED. 1 passed; 1 failed; 1 ignored; 0 measured; 0 filtered out; finished in 4.20s

error: test failed, to rerun pass `-p rustrade-execution --test ibkr_execution`
"""


class PublicLines(unittest.TestCase):
    def setUp(self):
        self.out = list(public_lines(RUN.splitlines(keepends=True)))

    def test_keeps_names_results_and_panic_sites(self):
        self.assertEqual(
            self.out,
            [
                "     Running tests/ibkr_execution.rs (target/debug/deps/ibkr_execution-0123abcd)",
                "running 3 tests",
                "test test_connection ... ok",
                "test test_fetch_balances ... FAILED",
                "test test_place_moo_order_premarket ... ignored, needs the pre-market",
                "failures:",
                "thread 'test_fetch_balances' (33633) panicked at "
                "rustrade-execution/tests/ibkr_execution.rs:512:9",
                "failures:",
                "    test_fetch_balances",
                "test result: FAILED. 1 passed; 1 failed; 1 ignored; 0 measured; 0 filtered out; "
                "finished in 4.20s",
                "error: test failed, to rerun pass `-p rustrade-execution --test ibkr_execution`",
                "(17 line(s) of test output withheld from this public log)",
            ],
        )

    def test_no_figure_or_account_id_survives(self):
        text = "\n".join(self.out)
        for secret in ("1003456.78", "DU1234567", "USD"):
            self.assertNotIn(secret, text)

    def test_a_panic_message_on_the_same_line_is_cut(self):
        out = list(public_lines(["thread 'test_x' panicked at a/b.rs:1:2: price 101.5\n"]))
        self.assertEqual(out, ["thread 'test_x' panicked at a/b.rs:1:2"])

    def test_a_panic_without_a_thread_id_keeps_its_site(self):
        out = list(public_lines(["thread 'test_x' panicked at a/b.rs:1:2:\n"]))
        self.assertEqual(out, ["thread 'test_x' panicked at a/b.rs:1:2"])

    def test_a_spawned_threads_panic_keeps_its_site(self):
        out = list(public_lines(["thread '<unnamed>' panicked at a/b.rs:3:4:\n", "qty 7\n"]))
        self.assertEqual(
            out,
            [
                "thread '<unnamed>' panicked at a/b.rs:3:4",
                "(1 line(s) of test output withheld from this public log)",
            ],
        )

    def test_a_log_line_spliced_into_a_result_line_is_withheld(self):
        out = list(public_lines(["test test_x ... 2026-12-19 DEBUG bid 101.5\n"]))
        self.assertEqual(out, ["(1 line(s) of test output withheld from this public log)"])

    def test_an_indented_name_no_test_reported_is_withheld(self):
        out = list(public_lines(["test test_x ... FAILED\n", "    DU1234567\n", "    test_x\n"]))
        self.assertEqual(
            out,
            [
                "test test_x ... FAILED",
                "    test_x",
                "(1 line(s) of test output withheld from this public log)",
            ],
        )

    def test_nothing_withheld_prints_no_count(self):
        self.assertEqual(list(public_lines(["running 0 tests\n"])), ["running 0 tests"])


if __name__ == "__main__":
    unittest.main()
