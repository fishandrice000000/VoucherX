"""全量合成原件与逐项反例走正式复核入口，可显式启用真实两张券联调。"""

from contextlib import redirect_stdout
from copy import deepcopy
from datetime import datetime, timezone
from decimal import Decimal
import io
import os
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
    original = f"{31557014167219200 + int(at):017d}{int((Decimal(str(at)) % 1) * 1_000_000_000):09d}"
    new.update(arrived=original, original_arrival=original)
    due["arrived"] = original
    settle = dict(**base, op="settle", result="SETTLED", action="GRANTED", at_us=str(now + 15_500_000),
                  before="0", after="0", arrived=False, holder=False, binding=False, due_ms=False)
    first = receipt(row, 503, {"code": "OUTCOME_UNKNOWN"}, at - .005)
    window = dict(request_id=rid, holder=rid, binding=new["binding"], claim_rows=0, coupon_rows=0,
                  due_ms=deadline, arrived=original, observe_start=stamp(at + .1), observe_end=stamp(at + .16),
                  lookup=receipt(row, 404, {"code": "CLAIM_NOT_FOUND"}, at + .2, method="GET"))
    stored, found = grant_fact(row)
    final = receipt(row, 200, found, at + 16, method="GET", step="recovered")
    stored.update(arrived_at=str(at), completed_at=str(at + 15.2), accepted_at=str(at + 15.1))
    return [first], [window], [new, due, settle], [final], stored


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
        self.assertEqual((r["reserve_to_settlement_ms"], r["due_to_settlement_ms"]), (15500, 500))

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

    def test_duplicate_settlement_even_if_final_balance_matches(self):
        self.parts[2].append(deepcopy(self.parts[2][-1]))
        self.assertIn("incorrect_settlement", self.inspect()["failures"])

    def test_wrong_quota_or_stale_global_binding(self):
        settle = self.parts[2][-1]
        for field, value in (("after", "2"), ("binding", "1:1:1"), ("action", "CLOSED")):
            with self.subTest(field=field), patch.dict(settle, {field: value}):
                self.assertIn("incorrect_settlement", self.inspect()["failures"])

    def test_grant_order_and_original_arrival(self):
        self.parts[4].update(completed_at="119", arrived_at="101")
        self.assertCountEqual(self.inspect()["failures"], ["mysql_grant_order", "wrong_original_arrival"])

    def test_original_retry_or_late_settlement(self):
        self.parts[0].append(self.parts[0][0])
        self.parts[2][-1]["at_us"] = "161000000"
        self.assertIn("original_replayed", self.inspect()["failures"])
        self.assertIn("settlement_outside_window", self.inspect()["failures"])

    def test_no_final_or_wrong_coupon_request_id(self):
        with patch.dict(self.parts[3][0]["body"], {"requestId": "another"}):
            self.assertIn("coupon_lookup", self.inspect()["failures"])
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
        abandoned, challenger, probe = extras
        probe = {**probe, "activity": 2}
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
            at = round(1000 + row["offset"], 6)
            if rid in targets:
                add_orphan(row, at)
            elif row["kind"] == "claim":
                db["claims"][rid], _ = grant_fact(row)
                first.append(receipt(row, 202, body(row, "PENDING"), at))
            else:
                add_redemption(row, at)
        add_orphan(abandoned, 2000, last=True)
        checks.append(receipt(challenger, 409, {"code": "NO_QUOTA_AVAILABLE"}, 2001, step="deny"))
        rid = score.key(probe)
        db["claims"][rid], found = grant_fact(probe)
        checks.extend([receipt(probe, 202, body(probe, "PENDING"), 2017, step="grant"),
                       receipt(probe, 200, found, 2018, method="GET", step="query")])
        ev.append(dict(request=score.key(challenger), user=str(challenger["user"]), activity="1", version="1",
                       dropped=False, op="reserve", result="NO_QUOTA_AVAILABLE", at_us="2001000001", before="0", after="0"))
        add_redemption(dict(kind="redeem", request_no="a2-recovery-redemption", coupon=db["claims"][rid]["coupon"]), 2019, True)
        points = []
        for name, stock, quota, held, at in (("start", 27751, 27751, 0, 900), ("bulk", 1, 1, 0, 1230),
                                            ("held", 1, 0, 1, 2000.5), ("granted", 0, 0, 0, 2016.5),
                                            ("quiet_start", 0, 0, 0, 2021), ("quiet_end", 0, 0, 0, 2051)):
            points.append(dict(name=name, quota=quota, buckets={f"1/{i}": stock // 128 + int(i < stock % 128) for i in range(128)},
                               statuses={"SUCCEEDED": 27751 - stock} if stock < 27751 else {},
                               holders=held, due=held, bindings=held, ledger_count=held, state="ENABLED", version="1",
                               mono=at, at=stamp(at)))
        a2.write_json(out / "environment.json", {"logical_sha256": load.logical_sha256,
                                                 "driver_cpus": [8, 9], "config_sha256": a2.digest(a2.CONFIG)})
        a2.write_json(work / "app-config.json", {"app": tomllib.loads(a2.CONFIG.read_text())["app"],
                                                 "cpu": {"effective_cpus": "4-7"}, "otel": None})
        a2.write_json(work / "plan.json", {"rows": rows, "logical_sha256": load.logical_sha256})
        a2.write_json(work / "preflight.json", {"passed": True, "initial_quantity": 27751, "bucket_count": 128,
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
        self.assertEqual([result[k] for k in ("sent", "cut", "hit", "issued", "passed_targets")], [600] * 5)
        self.assertEqual(result["reserve_to_settlement"]["samples"], 600)
        self.assertTrue(result["last_original"]["passed"])

    def test_partial_archive_counts_omissions_and_keeps_hits(self):
        original = score.lines

        missing = next(iter(score.target_rows(a2.read(self.work / "plan.json")["rows"])))

        def omit(path):
            rows = original(path)
            return [r for r in rows if score.key(r) != missing] if path.name == "first.jsonl" else rows
        with patch.object(score, "lines", omit):
            result = score.review(self.work)
        self.assertFalse(result["passed"])
        self.assertEqual((result["planned_targets"], result["sent"], result["cut"], result["hit"]), (600, 599, 600, 599))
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
        self.assertIn("last_quota_ownership", [i["reason"] for i in result["failures"]])
        self.assertIn("recovery_redemption", [i["reason"] for i in result["failures"]])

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
        abandoned, challenger, probe = rows
        no = "a2-recovery-redemption"
        scripted.receipt.side_effect = [
            {"status": 503, "body": {"code": "OUTCOME_UNKNOWN"}},
            {"status": 409, "body": {"code": "NO_QUOTA_AVAILABLE"}},
            {"status": 200, "body": {"couponId": 893, "requestNo": no}},
            {"status": 200, "body": {"couponId": 893, "requestNo": no}}]
        with (patch.object(a2, "observe_window") as observe,
              patch.object(a2, "grant", return_value=893) as grant):
            stages = MagicMock(return_value=True)
            watch = MagicMock()
            app = MagicMock()
            app.publish.return_value = 239955501
            a2.last_coupon(app, scripted, watch, rows, stages, "server")
            self.assertEqual(grant.call_count, 1)
            self.assertEqual(grant.call_args.args[-1], {**probe, "activity": 239955501})
            self.assertEqual(observe.call_args.args[2], abandoned)
            self.assertEqual([c.args[0] for c in stages.call_args_list],
                             ["held", "granted", "quiet_start", "quiet_end"])
            self.assertEqual(scripted.receipt.call_args_list[1].args[1], challenger)
            self.assertEqual(scripted.receipt.call_args_list[-1].args[3], "GET")
            watch.wait_recovered.assert_called_once_with([score.key(abandoned)])

    def test_missing_final_snapshot_keeps_independent_denominators(self):
        def missing_snapshot(path):
            if path.name == "database.json":
                raise FileNotFoundError(path)
            return a2.read(path)

        with patch.object(score, "read", side_effect=missing_snapshot), redirect_stdout(io.StringIO()):
            self.assertFalse(a2.report(self.out, save=True))
        counts = a2.read(self.out / "review.json")
        self.assertEqual([counts[k] for k in ("planned_targets", "sent", "cut", "hit")], [600] * 4)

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


@unittest.skipUnless(os.getenv("VOUCHERX_A2_COMPONENT") == "1", "显式启用真实中间件的两张券定向验证")
class TwoCouponComponentTest(unittest.TestCase):
    def test_natural_scheduler_and_independent_redemption(self):
        with tempfile.TemporaryDirectory() as scratch:
            base = Path(os.getenv("VOUCHERX_RESULT_DIR", scratch)) / "two-coupon-check"
            base.mkdir()
            jar = Path(scratch) / "a2.jar"
            a2.instrument(a2.run.ROOT / "target/voucherx-0.1.0-SNAPSHOT.jar", jar, a2.HERE / "observe-inspection.lua")
            args, trial = a2.prepare(Path(scratch) / "unused", jar)
            # 两张实际库存分别由普通目标原号、末张原号消耗。其余账号用于争末张与独立恢复探针。
            rows = (dict(kind="claim", phase="steady", offset=0, activity=1, user=1, seq=18,
                         request_id="00000000-0000-4000-8000-000000001707"),
                    dict(kind="redeem", phase="steady", offset=.1, seq=1, request_no="a2-background", coupon=1))
            trial.options.buckets = 2
            trial.options.workload = a2.replace(trial.options.workload, rows=rows, claim_users=4,
                                                quantity_per_activity=2, redemption_coupons=1)
            with a2.run.Services(base, args.redis, args.cpu) as db:
                a2.run.run_round(db, trial, measure=a2.measure)
            work = base / "a2"
            self.assertEqual(score.lines(work / "issues.jsonl"), [])
            db = a2.read(work / "database.json")
            plan = a2.read(work / "plan.json")["rows"]
            target = next(r for r in plan if r["kind"] == "claim")
            last, denied, probe = score.extra_rows(target["activity"], 1)
            first = score.lines(work / "first.jsonl")
            checks = score.lines(work / "checks.jsonl")
            events = score.group(a2.read(work / "redis-events.json"), "request")
            windows = score.group(score.lines(work / "windows.jsonl"), "request_id")
            evidence = []
            for row in (target, last):
                rid = score.key(row)
                posts = [p for p in first + checks if score.key(p) == rid and p.get("method", "POST") == "POST"]
                finals = [p for p in checks if score.key(p) == rid and p["step"] == "recovered"]
                result = score.inspect_original(row, posts, windows[rid], events[rid], finals, db["claims"].get(rid))
                self.assertTrue(result["hit"] and result["passed"], result)
                evidence.append({**result, "user": row["user"], "activity": row["activity"],
                                 "coupon": db["claims"][rid]["coupon"]})
            self.assertNotIn(score.key(denied), db["claims"])
            self.assertNotEqual(db["claims"][score.key(probe)]["activity"], target["activity"])
            self.assertEqual(db["claims"][score.key(probe)]["coupon"], db["redemptions"]["a2-recovery-redemption"]["coupon"])
            self.assertFalse(any(db["violations"].values()))
            self.assertFalse(a2.inspect_receipts(first + checks, db))
            phases = score.lines(work / "points.jsonl")
            self.assertEqual([p["name"] for p in phases], ["start", "bulk", "held", "granted", "quiet_start", "quiet_end"])
            stock = [sum(p["buckets"].values()) for p in phases]
            self.assertEqual(stock, [2, 1, 1, 0, 0, 0])
            a2.write_json(base / "component-review.json", {
                "passed": True, "planned_targets": 1, "target": evidence[0], "last_original": evidence[1],
                "denied_request": score.key(denied), "hot_stock": stock, "recovery": db["claims"][score.key(probe)],
                "redemption": db["redemptions"]["a2-recovery-redemption"],
            })


if __name__ == "__main__":
    unittest.main()
