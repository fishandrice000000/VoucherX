"""离线验证探索边界、固定长窗验收和无效重试预算。"""

from types import SimpleNamespace
import unittest

from batch import Batch, candidate_rates, next_screen_rate, recommendation


SETTINGS = {"initial_rates": [150, 175], "min_rate": 100, "max_rate": 225,
            "max_screen_rounds": 4, "cpu_min_pct": 50, "cpu_max_pct": 70}


def result(rate, cpu, *, failures=(), invalid=(), phase="screen"):
    return {"claim_rate": rate, "cpu_pct": cpu, "cpu_band_passed": 50 <= cpu <= 70,
            "failures": list(failures), "invalid": list(invalid), "phase": phase}


class BatchTest(unittest.TestCase):
    def test_search_starts_low_and_avoids_raising_a_failed_first_rate(self):
        self.assertEqual(next_screen_rate([], SETTINGS), 150)
        self.assertEqual(next_screen_rate([result(150, 60)], SETTINGS), 175)
        self.assertEqual(next_screen_rate([result(150, 75)], SETTINGS), 125)
        self.assertEqual(next_screen_rate([result(150, 60, failures=["terminal_p99"])], SETTINGS), 125)

    def test_search_bounds_and_midpoint(self):
        low = [result(150, 40), result(175, 45)]
        self.assertEqual(next_screen_rate(low, SETTINGS), 200)
        self.assertEqual(next_screen_rate(low + [result(200, 48)], SETTINGS), 225)
        self.assertIsNone(next_screen_rate(low + [result(200, 48), result(225, 49)], SETTINGS))
        self.assertEqual(next_screen_rate([result(150, 45), result(175, 75)], SETTINGS), 165)
        self.assertIsNone(next_screen_rate([result(150, 60), result(175, 75)], SETTINGS))

    def test_candidate_requires_all_three_outcomes(self):
        rows = [result(125, 45), result(150, 60), result(175, 65, failures=["pending_growth"]),
                result(200, 70, invalid=["wall_clock"])]
        self.assertEqual(candidate_rates(rows), [150])

    def test_confirmations_preserve_failure_and_ignore_invalid_replacement(self):
        rows = [result(150, 60, phase="confirm"), result(150, 61, phase="confirm"),
                result(150, 59, phase="confirm", failures=["terminal_p99"])]
        self.assertIsNone(recommendation(rows, 3)["recommended"])
        rows[-1]["failures"] = []
        rows.append(result(150, 40, phase="confirm", invalid=["wall_clock"]))
        self.assertEqual(recommendation(rows, 3)["recommended"]["claim_rate"], 150)

    def test_no_extra_valid_attempt_can_hide_a_failed_confirmation(self):
        rows = [result(150, 60, phase="confirm") for _ in range(4)]
        self.assertIsNone(recommendation(rows, 3)["recommended"])

    def batch(self, responses):
        batch = Batch.__new__(Batch)
        batch.settings = {"retry_invalid_per_round": 1, "retry_invalid_total": 3,
                          "stop_after_consecutive_invalid": 2}
        batch.attempts = []
        batch.retry_count = 0
        batch.consecutive_invalid = 0
        batch.stopped = None
        iterator = iter(responses)

        def attempt(*args):
            row = next(iterator)
            batch.attempts.append(row)
            batch.consecutive_invalid = batch.consecutive_invalid + 1 if row["invalid"] else 0
            return row

        batch.attempt = attempt
        batch.resolve_invalid = lambda row: True
        return batch

    def test_only_invalid_results_consume_retry_budget(self):
        failed = result(150, 60, failures=["terminal_p99"])
        batch = self.batch([failed])
        self.assertIs(batch.slot("confirm", "long", 150), failed)
        self.assertEqual(batch.retry_count, 0)
        valid = result(150, 60)
        batch = self.batch([result(150, 60, invalid=["pool_leases"]), valid])
        self.assertIs(batch.slot("confirm", "long", 150), valid)
        self.assertEqual(batch.retry_count, 1)

    def test_consecutive_invalid_stops_and_correctness_never_retries(self):
        invalid = result(150, 60, invalid=["pool_leases"])
        batch = self.batch([invalid, invalid])
        self.assertIsNone(batch.slot("confirm", "long", 150))
        self.assertEqual(batch.stopped, "consecutive_invalid")
        batch = self.batch([result(150, 60, failures=["stock_buckets"])])
        self.assertIsNone(batch.slot("confirm", "long", 150))
        self.assertEqual(batch.retry_count, 0)


if __name__ == "__main__":
    unittest.main()
