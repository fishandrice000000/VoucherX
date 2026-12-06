"""用合成逐笔回执验证 014 的配对计划、SQL 窗界、重试及尾券时刻。"""

from collections import Counter
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock

import experiment_014 as exp
from evidence import write_json
from tail_window import digest, make_plan, score, tail_balances

DEBIT = "UPDATE `stock_bucket` SET `remaining_quantity` = `remaining_quantity` - ?"
QUERY = "SELECT `bucket_no` FROM `stock_bucket` WHERE `remaining_quantity` > ?"
EPOCH = datetime(2026, 1, 1, tzinfo=timezone.utc)


def stamp(ms):
    return (EPOCH + timedelta(milliseconds=ms)).isoformat(timespec="microseconds")


class TailWindowTest(unittest.TestCase):
    def test_pair_inputs_and_offsets(self):
        rows = make_plan()
        self.assertEqual(rows, make_plan())
        self.assertEqual(2048, len({r["request_id"] for r in rows}))
        self.assertEqual(2048, len({r["user"] for r in rows}))
        prep = Counter(r["user"] % 128 for r in rows if r["phase"] == "prepare")
        self.assertEqual([16] * 64 + [12] * 64, [prep[i] for i in range(128)])
        tail = [r for r in rows if r["phase"] == "tail"]
        self.assertEqual(Counter({i: 2 for i in range(128)}), Counter(r["user"] % 128 for r in tail))
        self.assertEqual(Counter({i / 10: 16 for i in range(16)}), Counter(r["offset"] for r in tail))

    def test_random_accounts_and_natural_balances(self):
        rows = make_plan(True)
        self.assertEqual(rows, make_plan(True))
        self.assertEqual(2048, len({r["user"] for r in rows}))
        self.assertEqual(2048, len({r["request_id"] for r in rows}))
        tail = [r for r in rows if r["phase"] == "tail"]
        self.assertEqual(256, len(tail))
        self.assertEqual(Counter({i / 10: 16 for i in range(16)}), Counter(r["offset"] for r in tail))
        self.assertGreater(len(set(Counter(r["first_bucket"] for r in tail).values())), 1)
        stock = tail_balances(1, rows)
        self.assertEqual(256, sum(stock.values()))
        self.assertEqual(stock, tail_balances(1, reversed(rows)))
        self.assertNotEqual(stock, tail_balances(1, make_plan()))

    def archive(self, work, *, rejected=0, omit_confirmation=False):
        activity = 11
        logical = make_plan()
        rows = [{**r, "activity": activity} for r in logical]
        replies, claims, logs = [], {}, []
        for i, r in enumerate(row for row in rows if row["phase"] == "tail"):
            key, user = r["request_id"], r["user"]
            reply = {**r, "sent": True, "start_s": r["offset"], "done_s": r["offset"] + .01,
                     "sent_at": stamp(r["offset"] * 1000)}
            if i >= 256 - rejected:
                replies.append({**reply, "status": 409, "body": {"code": "NO_QUOTA_AVAILABLE"}})
                continue
            replies.append({**reply, "status": 202, "body": {"requestId": key, "activityId": activity,
                                                             "status": "PENDING"}})
            claims[key] = {"status": "SUCCEEDED", "accepted_at": "1", "user": user, "activity": activity,
                           "coupon": user, "coupon_activity": activity, "coupon_user": user,
                           "coupon_source": key.replace("-", "").upper()}
            logs.append(f'log event="claim_acceptance_confirmed" claim_request_id="{key}" first_acceptance="true" '
                        f'confirmed_at="{stamp(r["offset"] * 1000)}"')
            if not (i == 0 and omit_confirmation):
                logs.append(f'log event="claim_terminal_confirmed" claim_request_id="{key}" first_completion="true" '
                            f'granted="true" confirmed_at="{stamp(1630 + i)}"')
        start = tail_balances(activity, logical)
        after = {k: 0 for k in start}
        after["11/127"] = rejected
        end_counts = {"grant_contention": 3, "first_acceptance": 1792 + len(claims),
                      "new_reservation": 1792 + len(claims), "no_quota": rejected}
        for name, value in {
            "app-config": {"app": {exp.ATTEMPTS: 16}, "effective_app": {
                exp.ATTEMPTS: {"value": 16, "source": "process_override"}}},
            "fixture": {"passed": True},
            "entry-before": {"state": "ENABLED", "quota": 256, "holds": 0, "rate": 200, "observed_rate": 200,
                             "paused": 0, "available_credit": 100000},
            "plan": {"activity": activity, "logical_sha256": digest(logical), "rows": rows},
            "tail-responses": replies, "database-before": {"claims": {}, "stock_buckets": start},
            "database-after": {"claims": claims, "violations": {}, "stock_buckets": after, "redemptions": {}},
            "window": {"drained": True, "window_start_at": stamp(0), "window_end_at": stamp(1600)},
            "database-counters": {"before": {DEBIT: [1792, 1792, 1792, 1000]},
                                  "after": {DEBIT: [1792 + len(claims) + 131, 3000, 1792 + len(claims), 5000],
                                            QUERY: [131, 1000, 0, 1000]}},
            "event-counters": {"before": {"grant_contention": 0, "first_acceptance": 1792,
                                         "new_reservation": 1792, "no_quota": 0}, "after": end_counts},
            "unknown-rechecks": [], "clock": [1000, 1001],
        }.items():
            write_json(work / f"{name}.json", value)
        (work / "app.log").write_text("\n".join(logs))

    def test_cost_window_and_confirmations(self):
        with TemporaryDirectory() as tmp:
            work = Path(tmp)
            self.archive(work)
            result = score(work, 16)
            self.assertEqual([], result["invalid"])
            self.assertEqual(["grant_sla"], result["failures"])
            self.assertEqual(3, result["event_counts"]["grant_contention"])
            self.assertEqual(128, result["empty_first_success"])
            self.assertEqual(256, result["grant_p99_samples"])
            self.assertEqual(387 / 256, result["updates_per_grant"])
            self.assertEqual(131 / 256, result["queries_per_grant"])
            self.assertEqual(1885, result["last_coupon_ms"])
            self.assertEqual(32, result["last_32_ms"])
            self.assertEqual(285, result["drain_ms"])
            pair = exp.pair_report({16: result, 2: result})
            self.assertTrue(pair["full_tail_comparable"])
            self.assertEqual(0, pair["delta_2_minus_16"]["last_32_ms"])

    def test_short_delivery_is_visible(self):
        with TemporaryDirectory() as tmp:
            work = Path(tmp)
            self.archive(work, rejected=2)
            result = score(work, 16)
            self.assertEqual([], result["invalid"])
            self.assertEqual(2, result["remaining"])
            self.assertEqual(2, result["short_of_target"])
            self.assertEqual(2, result["rejected"]["NO_QUOTA_AVAILABLE"])
            self.assertIsNone(result["last_coupon_ms"])
            self.assertIsNone(result["last_32_ms"])
            self.assertFalse(exp.pair_report({16: result, 2: result})["full_tail_comparable"])

    def test_trio_uses_current_baseline_and_retains_sql_gap(self):
        with TemporaryDirectory() as tmp:
            work = Path(tmp)
            self.archive(work)
            baseline = score(work, 16)
            large = {**baseline, "grant_p99_ms": baseline["grant_p99_ms"] + 20}
            small = {**baseline, "grant_p99_ms": baseline["grant_p99_ms"] - 10, "invalid": ["stock_sql_coverage"]}
            partial = exp.pair_report({24: large}, exp.TRIO)
            self.assertFalse(partial["full_tail_comparable"])
            self.assertEqual({}, partial["delta_24_minus_16"])
            report = exp.pair_report({24: large, 16: baseline, 8: small}, exp.TRIO)
            self.assertFalse(report["full_tail_comparable"])
            self.assertEqual([24, 16, 8], report["order"])
            self.assertEqual(20, report["delta_24_minus_16"]["grant_p99_ms"])
            self.assertEqual(-10, report["delta_8_minus_16"]["grant_p99_ms"])
            self.assertEqual(0, report["rounds"][8]["waited_at_least_5s"])
            self.assertEqual(["stock_sql_coverage"], report["rounds"][8]["invalid"])

    def test_missing_terminal_and_sql_are_invalid(self):
        with TemporaryDirectory() as tmp:
            work = Path(tmp)
            self.archive(work, omit_confirmation=True)
            counters = json.loads((work / "database-counters.json").read_bytes())
            del counters["after"][QUERY]
            write_json(work / "database-counters.json", counters)
            result = score(work, 16)
            self.assertIn("stock_sql_coverage", result["invalid"])
            self.assertIn("confirmation_pairs", result["invalid"])
            self.assertEqual(255, result["grant_p99_samples"])
            self.assertIsNone(result["drain_ms"])
            self.assertIsNone(result["last_coupon_ms"])

    def test_sold_out_is_distinct_from_retry(self):
        with TemporaryDirectory() as tmp:
            work = Path(tmp)
            self.archive(work)
            db = json.loads((work / "database-after.json").read_bytes())
            claim = next(iter(db["claims"].values()))
            claim.update(status="FAILED", coupon=0, failure_reason="SOLD_OUT")
            db["stock_buckets"]["11/127"] = 1
            write_json(work / "database-after.json", db)
            result = score(work, 16)
            self.assertEqual({"SOLD_OUT": 1}, result["failed_terminals"])
            self.assertEqual(3, result["event_counts"]["grant_contention"])
            self.assertTrue(result["failures"])
            self.assertEqual(255, result["granted"])

    def test_sql_reset_preserves_business_evidence(self):
        with TemporaryDirectory() as tmp:
            work = Path(tmp)
            self.archive(work)
            counters = json.loads((work / "database-counters.json").read_bytes())
            counters["after"][DEBIT][0] = 1
            write_json(work / "database-counters.json", counters)
            result = score(work, 16)
            self.assertTrue(any(reason.startswith("stock_sql_counters") for reason in result["invalid"]))
            self.assertIsNone(result["updates_per_grant"])
            self.assertEqual(256, result["granted"])

    def test_review_rejects_mislabeled_budget_or_start(self):
        with TemporaryDirectory() as tmp:
            work = Path(tmp)
            self.archive(work)
            entry = json.loads((work / "entry-before.json").read_bytes())
            entry["quota"] -= 1
            write_json(work / "entry-before.json", entry)
            self.assertEqual(["budget_override", "fixture_or_entry"], score(work, 2)["invalid"])

    def test_start_requires_full_credit_at_redis_time(self):
        app = Mock()
        app.options.capacity, app.options.rate = 100, 200
        app.gauge.side_effect = lambda name: 0 if name.endswith(".paused") else 200
        clock = iter(("1\n994000", "1\n995000"))

        def query(*args):
            if args[-1] == "TIME":
                return Mock(stdout=next(clock))
            if args[-1] == "last":
                return Mock(stdout="200\n99000\n1990")
            return Mock(stdout="ENABLED\n256\n0")

        app.services.docker.side_effect = query
        self.assertIsNone(exp.ready_entry(app, 11, "run"))
        self.assertEqual(100000, exp.ready_entry(app, 11, "run")["available_credit"])


if __name__ == "__main__":
    unittest.main()
