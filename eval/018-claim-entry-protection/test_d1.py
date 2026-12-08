"""D1 离线检查，使用临时文件与合成 SQL、HTTP、主库记录。"""
import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import call, patch
from zipfile import ZipFile

import d1
from d1_review import READY, pair_report, plan_hash, quantify, read_entries


class DriverTest(unittest.TestCase):
    def test_pair_can_run_current_first(self):
        trial = SimpleNamespace(options=SimpleNamespace(workload=SimpleNamespace(logical_sha256="shared")))
        with TemporaryDirectory() as temp, patch.object(d1, "check_build", return_value={}), \
                patch.object(d1, "settings", return_value=(None, trial)), \
                patch.object(d1, "run_arm", side_effect=lambda path, *_: path.mkdir()) as execute, \
                patch.object(d1, "review", return_value={"invalid": [], "violations": []}), \
                patch.object(d1, "pair_report", return_value={"valid_pair": True}):
            out = Path(temp) / "pair"
            self.assertEqual(0, d1.run_pair(out, Path(temp), first="current"))
            self.assertEqual(["current", "old"], json.loads((out / "order.json").read_text()))
            self.assertEqual([call(out / arm, arm, None, trial) for arm in ("current", "old")], execute.call_args_list)

    def test_control_probe_opens_fresh_connection(self):
        app = object.__new__(d1.Application)
        path = "/api/activities/11/claims"
        with patch.object(d1.run.Application, "request", return_value=(202, {})) as request:
            self.assertEqual(app.request(path, 7, {"requestId": READY}), (202, {}))
        request.assert_called_once_with(path, 7, {"requestId": READY}, False)

    def test_arm_restores_caller_cpus_on_failure(self):
        caller = {4, 5, 8, 9, 10, 11}
        with TemporaryDirectory() as temp, patch.object(d1.os, "sched_getaffinity", return_value=caller), \
                patch.object(d1.os, "sched_setaffinity") as restore, \
                patch.object(d1.run, "bind_driver", side_effect=ValueError("simulated")):
            with self.assertRaisesRegex(ValueError, "simulated"):
                d1.run_arm(Path(temp) / "old", "old", SimpleNamespace(cpu=None), None)
        restore.assert_called_once_with(0, caller)


class ReviewTest(unittest.TestCase):
    def setUp(self):
        self.rid = "01800000-0000-4000-8000-000000000001"
        self.row = dict(request_id=self.rid, user=7, activity=11, seq=1, offset=90.)
        self.reply = self.row | dict(offset=0, sent=True, start_s=0.001, done_s=.01, status=503, body={"code": "BUSY"})
        self.trace = {"enter": [1000], "token": [1001], "hot": [1000], "negative": [1000]}

    def score(self, arm="current", db=None, rechecks=None):
        return quantify(arm, [self.row], [self.reply], {self.rid: [self.trace]}, {"claims": db or {}},
                        rechecks or {}, 1000)

    def test_hot_negative_and_old_sql(self):
        new = self.score()
        self.assertEqual((1, 1, 1), (new["planned"], new["sent"], new["received"]))
        self.assertEqual([], new["violations"] + new["invalid"])
        self.assertEqual(new["sql_per_10000"], dict(request_sql=0, activity_sql=0))
        self.trace.update(activity_sql=[1000], request_sql=[1001])
        old = self.score("old")
        self.assertFalse(old["invalid"] or old["violations"])
        self.assertEqual(old["sql_per_10000"], dict(request_sql=10000, activity_sql=10000))
        self.assertTrue(self.score()["violations"])

    def test_missing_proof_and_omitted_send(self):
        self.trace.pop("token")
        self.assertTrue(self.score()["invalid"])
        self.reply["sent"] = False
        self.assertEqual(self.score()["sent"], 0)
        self.assertTrue(self.score()["invalid"])

    def test_unknown_and_bloom_positive(self):
        self.trace.pop("negative")
        self.trace.update(maybe=[1000], request_sql=[2001])
        result = self.score()
        self.assertEqual(result["seconds"]["1"]["request_sql"], 1)
        self.assertFalse(result["violations"] or result["invalid"])
        self.reply.update(status=None, body={})
        self.assertTrue(self.score()["invalid"])
        self.assertFalse(self.score(rechecks={self.rid: {"status": 404}})["invalid"])

    def test_wrong_coupon_or_busy_with_fact(self):
        stored = dict(status="SUCCEEDED", user=7, activity=11, coupon=5,
                      coupon_source=self.rid.replace("-", "").upper(), coupon_activity=11, coupon_user=7)
        self.assertTrue(self.score(db={self.rid: stored})["violations"])
        self.trace.pop("token")
        self.reply.update(status=202, body={"status": "PENDING", "requestId": self.rid, "activityId": 11})
        self.assertFalse(self.score(db={self.rid: stored})["violations"])
        self.assertTrue(self.score(db={self.rid: stored | {"coupon_user": 8}})["violations"])

    def test_physical_activity_and_timing(self):
        self.assertEqual(plan_hash([self.row]), plan_hash([self.row | {"activity": 99}]))
        self.assertNotEqual(plan_hash([self.row]), plan_hash([self.row | {"user": 8}]))
        self.reply["start_s"] = .2
        self.assertTrue(self.score()["invalid"])


    def test_complete_paired_archive_and_recovery_failure(self):
        with TemporaryDirectory() as temp, patch("d1_review.FORMAL", 2):
            root = Path(temp)
            for arm in ("old", "current"):
                work = root / arm / "d1"
                work.mkdir(parents=True)
                rid = self.rid
                accepted_id = rid[:-1] + "2"
                plan = [dict(self.row, phase="steady"), self.row | dict(phase="steady", request_id=accepted_id,
                        user=8, seq=2, offset=90.001)]
                replies = [self.reply, plan[1] | dict(offset=.001, sent=True, status=202, start_s=.002,
                           done_s=.004, body=dict(status="PENDING", activityId=11, requestId=accepted_id))]
                stored = dict(status="SUCCEEDED", activity=11, user=8, coupon=14, coupon_activity=11,
                              coupon_user=8, coupon_source=accepted_id.replace("-", "").upper())
                recovery_id = rid[:-1] + "3"
                recovered = stored | dict(user=9, coupon_user=9, coupon=15, coupon_source=recovery_id.replace("-", "").upper())
                recover = dict(kind="claim", request_id=recovery_id, activity=11, user=9)
                pending = dict(status="PENDING", activityId=11, requestId=recovery_id)
                coupon = dict(id=15, activityId=11, userId=9, claimRequestId=recovery_id)
                redeemed = dict(status=200, body=dict(couponId=15, requestNo="m1", redeemedAt="2020-01-01T00:00:00Z"))
                pool = dict(acquire=[dict(statistic="COUNT", value=10), dict(statistic="TOTAL_TIME", value=0.1)],
                            timeout=[dict(statistic="COUNT", value=0)])
                docs = {"plan": dict(rows=plan, logical_sha256=plan_hash(plan)),
                        "database": dict(claims={accepted_id: stored}, violations={}),
                        "window": {"window_start_at": "1970-01-01T00:00:01Z"}, "responses": replies,
                        "stock-before": {"0": 5}, "stock-after": {"0": 4}, "rechecks": {},
                        "drain": dict(drained=True, zero_lag=True, active_requests=[]),
                        "admission": [dict(at_s=1, waiters=0, paused=0, rate=210, collector_cpus=[10, 11])],
                        "app-config": dict(effective_app={}, run_environment={}, load={}, fixtures={}),
                        "probe": dict(claim=recover, submit=dict(status=202, body=pending), polls=[
                            dict(status=200, body=pending | dict(status="SUCCEEDED", coupon=coupon))],
                            redemption=dict(kind="redeem", request_no="m1", coupon=15), redeem=redeemed, readback=redeemed),
                        "probe-db": dict(claim=recovered, redemption=dict(coupon=15, redeemed_at="1577836800"),
                                         violations={}, stock={"0": 3})}
                for when in ("before", "after"):
                    docs["metrics-" + when] = {"pools": {"voucherx-ordinary": pool}}
                for name, doc in docs.items():
                    (work / (name + ".json")).write_text(json.dumps(doc))
                tags = ",request_sql@1001,activity_sql@1001" if arm == "old" else ",negative@1001,hot@1001"
                (work / "entries.csv").write_text(
                    f"{READY},enter@0,activity_sql@0\n{READY},enter@1,request_sql@1\n"
                    f"{rid},enter@1000{tags},token@1002\n{accepted_id},enter@1001{tags}\n")
            result = pair_report(root)
            self.assertTrue(result["valid_pair"], result)
            self.assertEqual(result["saved_sql_per_10000"]["request_sql"], 10000)
            work = root / "current/d1"
            (work / "drain.json").write_text(json.dumps(dict(drained=True, zero_lag=True, active_requests=[rid])))
            self.assertFalse(pair_report(root)["valid_pair"])


def check_artifact(jar):
    with TemporaryDirectory() as temp:
        base = Path(temp)
        with ZipFile(jar) as artifact:
            for name in artifact.namelist():
                if name.startswith("BOOT-INF/lib/") and name.endswith(".jar"):
                    (base / Path(name).name).write_bytes(artifact.read(name))
                if name.startswith("BOOT-INF/classes/com/voucherx/") and name.endswith(".class"):
                    dest = base / name.removeprefix("BOOT-INF/classes/")
                    dest.parent.mkdir(parents=True, exist_ok=True)
                    dest.write_bytes(artifact.read(name))
        cp = f"{base}:{base}/*"
        subprocess.run(["javac", "-proc:none", "-cp", cp, "-d", str(base),
                        str(Path(__file__).with_name("D1ProbeCheck.java"))], check=True)
        entries = base / "entries.csv"
        subprocess.run(["java", "-cp", cp, "-Dd1.entries=" + str(entries), "com.voucherx.claim.D1ProbeCheck"], check=True)
        traces = list(read_entries(entries).values())
        if len(traces) != 1 or len(traces[0]) != 1:
            raise ValueError("探针写入了额外的原号或事件行")
        events = traces[0][0]
        if {k: len(v) for k, v in events.items()} != {"enter": 1, "request_sql": 1, "activity_sql": 1}:
            raise ValueError(f"探针未准确隔离实际语句 {events}")


if __name__ == "__main__":
    import sys
    if sys.argv[1:2] == ["probe"]:
        for jar in sys.argv[2:]:
            check_artifact(Path(jar))
            print("MyBatis/JDBC probe OK", jar)
    else:
        unittest.main()
