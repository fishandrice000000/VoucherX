"""纯离线检查。全量合成原件可走正式 review 入口，所有反例均只改动一项证据。"""

from contextlib import redirect_stdout
from copy import deepcopy
from datetime import datetime, timezone
import io
import json
from pathlib import Path
import tempfile
import tomllib
import unittest
from unittest.mock import MagicMock, patch
from zipfile import ZipFile

import experiment_a2 as a2
import a2_review as score
from experiment_a1 import RESOURCE


def stamp(seconds):
    return datetime.fromtimestamp(seconds, timezone.utc).isoformat(timespec="microseconds")


def receipt(row, status, body, at, *, method="POST", step=None):
    result = {**row, "sent": True, "method": method, "status": status, "body": body,
              "sent_at": stamp(at), "reply_at": stamp(at + .02)}
    if step:
        result["step"] = step
    return result


def body(row, status):
    return {"activityId": row["activity"], "requestId": row["request_id"], "status": status}


def grant_fact(row):
    rid, user, activity = row["request_id"], row["user"], row["activity"]
    coupon = 10000 + user
    fact = dict(activity=activity, user=user, coupon=coupon, accepted_at="1", status="SUCCEEDED",
                coupon_user=user, coupon_activity=activity, coupon_source=rid.replace("-", "").upper())
    found = {**body(row, "SUCCEEDED"), "coupon": dict(id=coupon, claimRequestId=rid, userId=user, activityId=activity)}
    return fact, found


def orphan(row, at):
    rid, user, activity = row["request_id"], row["user"], row["activity"]
    now = int(at * 1_000_000)
    deadline = str(now // 1000 + 15000)
    base = dict(request=rid, user=str(user), activity=str(activity), version="1")
    new = dict(**base, op="reserve", result="NEW:1", at_us=str(now), before="1", after="0",
               holder=rid, binding=f"{activity}:1:{user}", due_ms=deadline, dropped=True)
    due = dict(**base, op="due", at_us=str(now + 15_000_000), cutoff_ms=deadline)
    settle = dict(**base, op="settle", result="SETTLED", action="CLOSED", at_us=str(now + 15_500_000),
                  before="0", after="1", holder=False, binding=False, due_ms=False)
    first = receipt(row, 503, {"code": "OUTCOME_UNKNOWN"}, at - .005)
    window = dict(request_id=rid, holder=rid, binding=new["binding"], claim_rows=0, coupon_rows=0,
                  due_ms=deadline, observe_start=stamp(at + .1), observe_end=stamp(at + .16),
                  lookup=receipt(row, 404, {"code": "CLAIM_NOT_FOUND"}, at + .2, method="GET"))
    closed = receipt(row, 200, body(row, "CLOSED"), at + 16, method="GET", step="closed")
    stored = dict(status="CLOSED", activity=activity, user=user, coupon=0, accepted_at=None,
                  completed_at=str(at + 15.2))
    return [first], [window], [new, due, settle], [closed], stored


def write_lines(path, rows):
    with path.open("w") as stream:
        for row in rows:
            stream.write(json.dumps(row) + "\n")


class TargetEvidenceTest(unittest.TestCase):
    def setUp(self):
        self.row = score.extra_rows(1, 100)[0]
        self.parts = orphan(self.row, 100)

    def inspect(self):
        return score.inspect_original(self.row, *self.parts)

    def test_two_clocks_and_natural_inspection(self):
        r = self.inspect()
        self.assertTrue(r["passed"], r)
        self.assertEqual((r["reserve_to_return_ms"], r["due_to_return_ms"]), (15500, 500))

    def test_missing_preacceptance_and_missing_scheduler_evidence(self):
        self.parts[1][0]["claim_rows"] = 1
        del self.parts[2][1]
        r = self.inspect()
        self.assertFalse(r["hit"])
        self.assertIn("scheduler_witness", r["invalid"])

    def test_wrong_receipt_preserves_hit(self):
        self.parts[0][0]["status"] = 202
        r = self.inspect()
        self.assertTrue(r["hit"])
        self.assertIn("first_receipt", r["failures"])

    def test_duplicate_return_even_if_final_balance_matches(self):
        self.parts[2].append(deepcopy(self.parts[2][-1]))
        self.assertIn("incorrect_return", self.inspect()["failures"])

    def test_wrong_quota_or_stale_global_binding(self):
        settle = self.parts[2][-1]
        for field, value in (("after", "2"), ("binding", "1:1:1"), ("action", "GRANTED")):
            with self.subTest(field=field), patch.dict(settle, {field: value}):
                self.assertIn("incorrect_return", self.inspect()["failures"])

    def test_mysql_close_must_precede_return_and_no_accepted_row(self):
        self.parts[4].update(completed_at="119", accepted_at="100")
        self.assertCountEqual(self.inspect()["failures"], ["mysql_close_order", "wrong_mysql_outcome"])

    def test_original_retry_or_late_return(self):
        self.parts[0].append(self.parts[0][0])
        self.parts[2][-1]["at_us"] = "161000000"
        self.assertIn("original_replayed", self.inspect()["failures"])
        self.assertIn("return_outside_window", self.inspect()["failures"])

    def test_no_final_or_wrong_closed_id(self):
        with patch.dict(self.parts[3][0]["body"], {"requestId": "another"}):
            self.assertIn("closed_lookup", self.inspect()["failures"])
        self.parts[3].clear()
        self.assertFalse(self.inspect()["passed"])


class FullArchiveTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        scratch = tempfile.TemporaryDirectory()
        cls.addClassCleanup(scratch.cleanup)
        out = Path(scratch.name)
        jar = out / "synthetic.jar"
        with ZipFile(jar, "w") as archive:
            archive.write(a2.run.ROOT / "src/main/resources/application.properties", "BOOT-INF/classes/application.properties")
            archive.write(a2.run.ROOT / "src/main/resources/redis/reservations.lua", RESOURCE)
        cls.jar, cls.out = jar, out
        _, trial = a2.prepare(out / "unused", jar)
        load = trial.options.workload
        work = out / "a2"
        work.mkdir()
        cls.work = work
        rows = list(load.rows)
        targets = score.target_rows(rows)
        extras = score.extra_rows(1, 27750)
        abandoned, winner = extras[-2:]
        first, checks, ev, traces = [], [], [], []
        db = {"claims": {}, "redemptions": {}, "violations": {}}

        def add_orphan(row, at, last=False):
            posts, windows, events, finals, fact = orphan(row, at)
            if last:
                posts[0]["step"] = "abandon"
            (checks if last else first).extend(posts)
            checks.extend(finals)
            traces.extend(windows)
            ev.extend(events)
            db["claims"][score.key(row)] = fact

        def add_redemption(row, at, last=False):
            no, coupon = score.key(row), row["coupon"]
            payload = {"requestNo": no, "couponId": coupon, "redeemedAt": stamp(1)}
            db["redemptions"][no] = {"coupon": coupon, "redeemed_at": "1"}
            if last:
                checks.extend(receipt(row, 200, payload, at + i, method=m, step="redeem") for i, m in enumerate(("POST", "GET")))
            else:
                first.append(receipt(row, 200, payload, at))
        for row in rows:
            rid = score.key(row)
            at = 1000 + row["offset"]
            if rid in targets:
                add_orphan(row, at)
            elif row["kind"] == "claim":
                db["claims"][rid], _ = grant_fact(row)
                first.append(receipt(row, 202, body(row, "PENDING"), at))
            else:
                add_redemption(row, at)
        add_orphan(abandoned, 2000, last=True)
        checks.append(receipt(winner, 409, {"code": "NO_QUOTA_AVAILABLE"}, 2001, step="deny"))
        for row in [*extras[:-2], winner]:
            rid = score.key(row)
            db["claims"][rid], found = grant_fact(row)
            at = 2016 if row == winner else 1300 + (row["user"] - 27750) / 10
            checks.extend([receipt(row, 202, body(row, "PENDING"), at, step="grant"),
                           receipt(row, 200, found, at + 1, method="GET", step="query")])
        for at, result, before, after in ((2001, "NO_QUOTA_AVAILABLE", "0", "0"), (2016, "NEW:1", "1", "0")):
            ev.append(dict(request=score.key(winner), user=str(winner["user"]), activity="1", version="1",
                           dropped=False, op="reserve", result=result, at_us=str(at * 1000000 + 1), before=before, after=after))
        add_redemption(dict(kind="redeem", request_no="a2-last-redemption", coupon=db["claims"][score.key(winner)]["coupon"]), 2018, True)
        points = []
        for name, stock, quota, closed, held, at in (("start", 27750, 27750, 0, 0, 900), ("bulk", 600, 600, 600, 0, 1230),
                                                     ("last_one", 1, 1, 600, 0, 1999), ("held", 1, 0, 600, 1, 2000.5), ("released", 1, 1, 601, 0, 2015.8),
                                                     ("quiet_start", 0, 0, 601, 0, 2020), ("quiet_end", 0, 0, 601, 0, 2050)):
            points.append(dict(name=name, quota=quota, buckets={f"1/{i}": stock // 128 + int(i < stock % 128) for i in range(128)},
                               statuses={k: v for k, v in (("SUCCEEDED", 27750 - stock), ("CLOSED", closed)) if v},
                               holders=held, due=held, bindings=held, ledger_count=held, state="ENABLED", version="1",
                               mono=at, at=stamp(at)))
        a2.write_json(out / "environment.json", {"logical_sha256": load.logical_sha256,
                                                 "driver_cpus": [8, 9], "config_sha256": a2.digest(a2.CONFIG)})
        a2.write_json(work / "app-config.json", {"app": tomllib.loads(a2.CONFIG.read_text())["app"],
                                                 "cpu": {"effective_cpus": "4-7"}, "otel": None})
        a2.write_json(work / "plan.json", {"rows": rows, "logical_sha256": load.logical_sha256})
        a2.write_json(work / "preflight.json", {"passed": True, "initial_quantity": 27750, "bucket_count": 128,
                                                "redemption_inputs": {"issued": 2100, "activities": 1, "eligible": 2100, "already_redeemed": 0}})
        a2.write_json(work / "database.json", db)
        ids = [*targets, score.key(abandoned)]
        for name, data in (("redis-events", ev), ("targets", ids), ("dropped", ids)):
            a2.write_json(work / (name + ".json"), data)
        for name, data in (("first", first), ("checks", checks), ("windows", traces), ("points", points), ("issues", [])):
            write_lines(work / (name + ".jsonl"), data)

    def test_full_round_uses_normal_review_entry(self):
        with redirect_stdout(io.StringIO()):
            self.assertTrue(a2.report(self.out, save=True))
        result = a2.read(self.out / "review.json")
        self.assertEqual([result[k] for k in ("sent", "cut", "hit", "returned", "passed_targets")], [600] * 5)
        self.assertEqual(result["reserve_to_return"]["samples"], 600)
        self.assertTrue(result["last_original"]["passed"])

    def test_partial_archive_counts_omissions_and_keeps_hits(self):
        original = score.lines

        def omit(path):
            rows = original(path)
            return rows[1:] if path.name == "first.jsonl" else rows
        with patch.object(score, "lines", omit):
            result = score.review(self.work)
        self.assertFalse(result["passed"])
        self.assertIn("dispatch", [i["reason"] for i in result["invalid"]])

    def test_rejects_extra_refund_and_wrong_winner_even_at_zero_stock(self):
        original = score.lines

        def change(path):
            rows = original(path)
            if path.name == "points.jsonl":
                rows[-1]["mono"] -= .1
            if path.name == "checks.jsonl":
                denial = next(r for r in rows if r["step"] == "deny")
                denial["user"] += 1
                rows[-1]["coupon"] += 1
            return rows
        with patch.object(score, "lines", change):
            result = score.review(self.work)
        self.assertIn("quiet_window_short", [i["reason"] for i in result["invalid"]])
        self.assertIn("winner_flow", [i["reason"] for i in result["failures"]])
        self.assertIn("winner_redemption", [i["reason"] for i in result["failures"]])

    def test_run_prepares_fresh_output_before_any_service_starts(self):
        # 构建真实的派生 JAR 和配置，服务生命周期全部换成内存替身。
        out = self.out / "mock-run"
        services = MagicMock()
        services.__enter__.return_value.redis_config.return_value = {}
        services.__enter__.return_value.observe_cpus.return_value = {
            "mock-mysql": {"docker_cpuset_cpus": "4-7", "effective_cpus": "4-7"}}
        with (patch.object(a2.run, "Services", return_value=services),
              patch.object(a2.run, "bind_driver", return_value={8, 9}),
              patch.object(a2.run, "run_round") as round_entry,
              patch.object(a2, "report", return_value=True)):
            self.assertTrue(a2.execute(out, self.jar))
            self.assertEqual(round_entry.call_args.args[1].name, "a2")
            self.assertIs(round_entry.call_args.kwargs["measure"], a2.measure)
            self.assertEqual(a2.read(out / "environment.json")["config_sha256"], a2.digest(a2.CONFIG))

    def test_physical_activity_id_survives_last_quota_probe(self):
        rows = score.extra_rows(2129878417695506433, 27750)
        scripted = MagicMock()
        scripted.stop.is_set.return_value = False
        scripted.stop.wait.return_value = False
        _, winner = rows[-2:]
        no = "a2-last-redemption"
        scripted.receipt.side_effect = [
            {"status": 503, "body": {"code": "OUTCOME_UNKNOWN"}},
            {"status": 409, "body": {"code": "NO_QUOTA_AVAILABLE"}},
            {"status": 200, "body": {"couponId": 893, "requestNo": no}},
            {"status": 200, "body": {"couponId": 893, "requestNo": no}}]
        with (patch.object(a2, "observe_window") as observe,
              patch.object(a2, "grant", return_value=893) as grant):
            stages = MagicMock(return_value=True)
            watch = MagicMock()
            a2.last_coupon(object(), scripted, watch, rows, stages, "server")
            self.assertEqual(grant.call_count, 600)
            self.assertEqual(grant.call_args.args[-1], winner)
            self.assertEqual(observe.call_args.args[2], rows[-2])
            self.assertEqual([c.args[0] for c in stages.call_args_list],
                             ["last_one", "held", "released", "quiet_start", "quiet_end"])
            self.assertEqual(scripted.receipt.call_args_list[1].args[1], winner)
            self.assertEqual(scripted.receipt.call_args_list[-1].args[3], "GET")
            watch.wait_closed.assert_called_once_with([score.key(rows[-2])])

    def test_missing_files_fail_closed(self):
        with tempfile.TemporaryDirectory() as missing, redirect_stdout(io.StringIO()):
            self.assertFalse(a2.report(Path(missing)))

    def test_instrument_only_the_disposable_jar(self):
        derived = self.out / "instrumented.jar"
        before = a2.digest(self.jar)
        a2.instrument(self.jar, derived, a2.HERE / "observe-inspection.lua")
        self.assertEqual(a2.digest(self.jar), before)
        with ZipFile(derived) as archive:
            script = archive.read(RESOURCE)
            self.assertIn(b"local function voucherx_original()", script)
            self.assertTrue(script.endswith((a2.HERE / "observe-inspection.lua").read_bytes()))


if __name__ == "__main__":
    unittest.main()
