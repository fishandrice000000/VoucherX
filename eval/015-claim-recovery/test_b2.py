"""无需中间件的 B2 设施回归：真实制品、合成漏投及配对反例。"""
from collections import Counter
from decimal import Decimal
import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch
from zipfile import ZipFile

import b2
from b2_review import delivery_events, dispatch_checks, pair, target_result

RID = "00000000-0000-4000-8000-000000000015"


def target(**overrides):
    row = {"kind":"claim","request_id":RID,"user":11,"activity":12}
    stored = dict(user=11, activity=12, coupon_activity=12, coupon_user=11, coupon=42,
                  accepted_at="1.000", coupon_source=RID.replace("-","").upper(), status="SUCCEEDED")
    coupon = {"id":42, "claimRequestId":RID, "activityId":12, "userId":11}
    lookup = {**row, "status":200, "method":"GET", "body":{"requestId":RID,"activityId":12,
              "status":"SUCCEEDED","coupon":coupon}}
    evidence = dict(arm="fault", row=row, first={"sent":True,"status":202}, actions=["true"],
                    window=dict(user=11, activity=12, status="PENDING", accepted="1", due="6", at="3", coupons=0),
                    attempts=[{"first":"false"}], wire=["retry"], messages=[{"origin":"retry","stored_ms":6210}],
                    scheduled=[Decimal("6.2")], history_ok=True, stored=stored, lookup=lookup,
                    accepted=Decimal("1.04"), completed=Decimal("6.3"))
    return target_result(**(evidence | overrides))


class B2Test(unittest.TestCase):
    def test_shared_finish_measurement_drains_the_load_activity(self):
        with TemporaryDirectory() as tmp:
            out = Path(tmp)
            db = Mock(out=out)
            db.snapshot.side_effect = [{"claims": {}}, {"claims": {}, "redemptions": {}, "violations": {}}]
            app = Mock(services=db, work=out, options=SimpleNamespace(workload=SimpleNamespace(claim_users=7)))
            app.publish.return_value = 23
            claim = {"kind": "claim", "request_id": RID, "activity": 23, "user": 7}
            probe = {"claim": claim, "submit": {"status": 503}, "polls": []}
            with (patch.object(b2.run, "drained", return_value=True) as drained,
                  patch.object(b2.b1, "balances", return_value={}),
                  patch.object(b2.b1, "recovery_probe", return_value=probe),
                  patch.object(b2.b1, "broker_lag", return_value=(True, "ready")) as broker_lag):
                b2.b1.finish_measurement(app, 22, [], [], {}, topic=b2.TOPIC, group=b2.GROUP)
            drained.assert_called_once_with(db, [22], 120)
            broker_lag.assert_called_once_with(db, b2.TOPIC, b2.GROUP)
            self.assertTrue(json.loads((out / "drain.json").read_text())["drained"])

    def test_real_probe_wiring_without_services(self):
        with TemporaryDirectory() as tmp:
            build = Path(tmp)
            copied = build/"b2.jar"
            b2.instrument(b2.JAR, copied, build)
            name = "BOOT-INF/classes/" + b2.PACKAGE + "B2FirstSendProbe.class"
            with ZipFile(copied) as probe, ZipFile(b2.JAR) as original:
                self.assertEqual({name}, set(probe.namelist()) - set(original.namelist()))
                self.assertNotIn(name, original.namelist())
            cp = f"{build}:{build}/*"
            subprocess.run(["javac","-proc:none","-cp",cp,"-d",str(build),str(b2.HERE/"B2ProbeCheck.java")],check=True)
            manifest = build/"targets"
            manifest.write_text(RID+"\n")
            subprocess.run(["java","-cp",cp,"com.voucherx.coupon.grant.B2ProbeCheck",str(manifest),RID],check=True)

    def test_frozen_plan_and_target_distribution(self):
        with TemporaryDirectory() as tmp:
            with patch("experiment.os.sched_getaffinity", return_value=set(range(12))):
                _, trial = b2.settings(Path(tmp)/"plan",b2.JAR)
            frozen = b2.plan(trial)
            self.assertEqual((21000,1200,600),(frozen["formal_claims"],frozen["formal_redemptions"],frozen["targets"]))
            targets = b2.target_rows(trial.options.workload.rows)
            self.assertEqual({s:5 for s in range(90,210)}, Counter(int(r["offset"]) for r in targets.values()))
            self.assertEqual(600,len({r["user"] for r in targets.values()}))
            self.assertTrue(all(k not in trial.options.app for k in b2.DEFAULTS))

    def test_successful_recovery_and_control(self):
        result = target()
        self.assertEqual([],result["errors"])
        self.assertTrue(result["hit"] and result["recovered"])
        self.assertEqual({"registration_to_due":5000,"due_to_schedule":200,"schedule_to_store":10,
                          "store_to_terminal":90,"accepted_to_terminal":5260},result["timing_ms"])
        control = target(arm="control",window=None,actions=["false"],wire=["first"],
                         attempts=[{"first":"true"}],messages=[{"origin":"first","stored_ms":1100}],scheduled=[])
        self.assertEqual([],control["errors"])
        self.assertFalse(control["hit"])

    def test_hit_denominator_survives_lost_retry_and_wrong_receipt(self):
        failed = target(attempts=[],wire=[],messages=[],scheduled=[],completed=None,lookup=None,
                        stored={"status":"PENDING","accepted_at":"1","coupon":0})
        self.assertTrue(failed["hit"])
        self.assertFalse(failed["recovered"])
        self.assertIn("missing_retry_path",failed["errors"])
        bad = target(first={"sent":True,"status":None},lookup=None)
        self.assertTrue(bad["hit"])
        self.assertIn("missing_202", bad["errors"])
        self.assertFalse(bad["read_back"])

    def test_no_hit_with_late_window_other_identity_first_send_or_incomplete_history(self):
        window = dict(user=11,activity=12,status="PENDING",accepted="1",due="6",at="3",coupons=0)
        for change in ({"window":None},{"window":window|{"user":22}},{"window":window|{"at":"6"}},
                       {"window":window|{"due":"16"}},{"attempts":[{"first":"true"}]},
                       {"wire":["first","retry"]},{"messages":[{"origin":"first","stored_ms":2100}]},
                       {"history_ok":False},{"actions":["true","true"]}):
            with self.subTest(change=change):
                self.assertFalse(target(**change)["hit"])
        self.assertIn("time_order",target(scheduled=[Decimal("5")])["errors"])

    def test_real_eight_queue_reader_and_wire_must_agree(self):
        with TemporaryDirectory() as tmp:
            base = Path(tmp)
            w = base/"b2"
            w.mkdir()
            log = [{"event":"b2_first_enqueue","claim_request_id":RID,"skipped":"true"},
                   {"event":"claim_message_sent","claim_request_id":RID,"first":"false","send_result":"CONFIRMED"}]
            (base/"wire.jsonl").write_text(json.dumps([0,0,RID,"retry",False])+"\n")
            (base/"link-errors.jsonl").touch()
            (w/"broker-reader.exit").write_text("0")
            history = ["QUEUE\t0\t0\t1", f"MESSAGE\t0\t0\t6210\t{RID}\told\tretry",
                       *(f"QUEUE\t{q}\t0\t0" for q in range(1,8)),"END\t8"]
            for content, ok in ((history,True),(history[:-1],False),
                                ([s.replace("old\tretry","old\tfirst") for s in history],False)):
                (w/"broker-messages.tsv").write_text("\n".join(content)+"\n")
                invalid = []
                result = delivery_events(w,log,{RID:None},invalid)
                self.assertEqual(ok,result[-1])
                self.assertEqual(ok,not invalid)

    def test_pair_cannot_pass_on_one_arm_or_configuration_drift(self):
        with TemporaryDirectory() as tmp:
            out = Path(tmp)
            meta = {"jar":"jar","logical_sha256":"load","manifest":"ids"}
            b2.write_json(out/"plan.json",meta)
            configs = {}
            for arm in b2.ARMS:
                w = out/arm/"b2"
                w.mkdir(parents=True)
                (w/"broker-reader.exit").touch()
                variable = {k:"fixture" for k in ("voucherx.eval.b2-arm","voucherx.eval.b2-manifest","server.port",
                            "management.server.port","voucherx.claim.redis.uri","spring.datasource.url",
                            "voucherx.claim.delivery.nameserver")}
                configs[arm] = dict(app=variable,effective_app=dict(b2.DEFAULTS), fixtures={},run_environment={},load={})
                b2.write_json(w/"app-config.json",configs[arm])
                summary = dict(input=meta,passed=True,timing_ms={"accepted_to_terminal":{"p50_ms":1,"p99_ms":2,"max_ms":3}})
                with patch("b2_review.review_arm",return_value=summary):
                    self.assertEqual(arm=="fault",pair(out)["passed"])
            configs["fault"]["effective_app"]["voucherx.claim.delivery.retry-batch"] = 32
            b2.write_json(out/"fault/b2/app-config.json",configs["fault"])
            with patch("b2_review.review_arm",return_value=summary):
                self.assertFalse(pair(out)["passed"])

    def test_missing_dispatch_clock_and_samples_fail(self):
        row = {"kind":"claim","phase":"steady","request_id":RID,"offset":90.0}
        invalid,_ = dispatch_checks([row],[row|{"sent":False}],[])
        self.assertEqual({"dispatch_or_identity","dispatch_p99","clock","sampling"},set(invalid))

    def test_complete_offline_pair_replays_from_raw_evidence(self):
        # 全量计划只生成本地文件。600 个目标成功，背景新号均获有证据的明确过载答复。
        from datetime import datetime, timezone
        from config import round_archive

        def stamp(seconds):
            return datetime.fromtimestamp(seconds,timezone.utc).isoformat(timespec="milliseconds")
        def emit(path, items):
            path.write_text("".join(json.dumps(i)+"\n" for i in items))
        def issued(row, coupon):
            rid, activity, user = row["request_id"],row["activity"],row["user"]
            body = dict(requestId=rid,activityId=activity,status="SUCCEEDED",
                        coupon=dict(id=coupon,claimRequestId=rid,activityId=activity,userId=user))
            stored = dict(user=user,activity=activity,coupon=coupon,coupon_user=user,coupon_activity=activity,
                          coupon_source=rid.replace("-","").upper(),status="SUCCEEDED",accepted_at="100")
            return {"status":200,"body":body},stored
        def redemption(no, coupon):
            return {"status":200,"body":{"requestNo":no,"couponId":coupon,"redeemedAt":stamp(100)}}

        with TemporaryDirectory() as tmp, patch("experiment.os.sched_getaffinity",return_value=set(range(12))):
            out = Path(tmp)
            _,trial = b2.settings(out/"unused",b2.JAR)
            opts = trial.options
            raw = opts.workload.rows
            wanted = b2.target_rows(raw)
            frozen = b2.plan(trial) | {"jar":"test-jar"}
            b2.write_json(out/"plan.json",frozen)
            for arm in b2.ARMS:
                base = out/arm
                w = base/"b2"
                w.mkdir(parents=True)
                manifest = base/"targets.txt"
                manifest.write_text("".join(k+"\n" for k in wanted))
                meta = {"arm":arm,"jar":"test-jar","manifest":b2.digest(manifest),"logical_sha256":frozen["logical_sha256"]}
                b2.write_json(base/"input.json",meta)
                config = round_archive(trial)
                config["app"] = dict(opts.app)
                for k in ("server.port","management.server.port","voucherx.claim.redis.uri","spring.datasource.url",
                          "voucherx.claim.delivery.nameserver","voucherx.eval.b2-manifest"):
                    config["app"][k] = "isolated"
                config["app"].update({"voucherx.eval.b2-arm":arm,"voucherx.claim.delivery.topic":b2.TOPIC,
                                      "voucherx.claim.delivery.consumer-group":b2.GROUP})
                b2.write_json(w/"app-config.json",config)
                b2.write_json(w/"plan.json",dict(rows=raw,logical_sha256=frozen["logical_sha256"]))
                responses,log,history,wire,windows,gets = [],[],[],[],[],[]
                db = dict(claims={},redemptions={},stock_buckets={"1/0":99400},violations={})
                fault = arm == "fault"
                log.append(f'{stamp(0)} event="b2_probe_ready" arm="{arm}" targets="600" pid="1"\n')
                for row in raw:
                    item = dict(row,sent=True,start_s=row["offset"],done_s=row["offset"]+.004)
                    if row["kind"] == "redeem":
                        no,coupon = row["request_no"],row["coupon"]
                        item.update(redemption(no,coupon))
                        db["redemptions"][no] = dict(coupon=coupon,redeemed_at="100")
                    else:
                        rid = row["request_id"]
                        def event(name, **fields):
                            text = " ".join(f'{k}="{v}"' for k,v in fields.items())
                            log.append(f'{stamp(105.1)} event="{name}" claim_request_id="{rid}" {text}\n')
                        if rid in wanted:
                            item.update(status=202,body=dict(requestId=rid,activityId=1,status="PENDING"))
                            found,stored = issued(row,3000+len(gets))
                            gets.append({**row,**found,"method":"GET"})
                            db["claims"][rid] = stored
                            event("claim_acceptance_confirmed",first_acceptance="true",confirmed_at=stamp(100))
                            event("b2_first_enqueue",skipped=str(fault).lower())
                            origin = "retry" if fault else "first"
                            if fault:
                                windows.append(dict(id=rid,user=row["user"],activity=1,status="PENDING",
                                                    accepted="100",due="105",coupons=0,at="102"))
                                event("claim_retry_scheduled")
                            event("claim_message_sent",first=str(not fault).lower(),send_result="CONFIRMED")
                            when = 105200 if fault else 100200
                            history.append(f"MESSAGE\t0\t{len(history)}\t{when}\t{rid}\told\t{origin}")
                            wire.append([0,0,rid,origin,False])
                            event("claim_terminal_confirmed",first_completion="true",confirmed_at=stamp(when/1000+.01))
                        else:
                            item.update(status=503,body={"code":"BUSY"})
                            event("claim_entry_outcome",outcome="OVERLOADED")
                    responses.append(item)
                (w/"app.log").write_text("".join(log))
                (w/"broker-messages.tsv").write_text("\n".join([f"QUEUE\t0\t0\t{len(history)}",*history,
                                            *(f"QUEUE\t{n}\t0\t0" for n in range(1,8)),"END\t8"])+"\n")
                (w/"broker-reader.exit").write_text("0")
                (base/"link-errors.jsonl").touch()
                emit(base/"wire.jsonl",wire)
                emit(w/"windows.jsonl",windows)
                emit(w/"target-get.jsonl",gets)
                probe_row = dict(kind="claim",request_id=RID,activity=44,user=90000)
                found,stored = issued(probe_row,999)
                redeem = redemption("probe",999)
                files = {"fixtures":{"activity":1,"initial":{"1/0":100000},"checks":{"passed":True}},
                         "database":db,"responses":responses,"rechecks":[], "drain":{"drained":True},
                         "broker-drain":{"zero_lag":True},"load":{"window_end_at":stamp(210)},
                         "admission":[dict(at_s=i+90,mono_ns=i,wall_ns=i,pending=0,paused=False,
                                           oldest_pending_seconds=0,**{"sample.age.seconds":0}) for i in range(60)],
                         "probe":{"claim":probe_row,"submit":{"status":202,"body":{"requestId":RID,"activityId":44,
                                  "status":"PENDING"}},"polls":[found],"redemption":{"kind":"redeem","request_no":"probe",
                                  "coupon":999},"redeem":redeem,"readback":redeem},
                         "probe-db":{"claim":stored,"redemption":{"coupon":999,"redeemed_at":"100"},
                                     "buckets":{"44/0":0},"violations":{},"errors":{}}}
                for name,value in files.items():
                    b2.write_json(w/(name+".json"),value)
            result = pair(out,save=True)
            for arm in b2.ARMS:
                self.assertEqual([],result["arms"][arm]["invalid"])
                self.assertEqual([],result["arms"][arm]["violations"])
            self.assertTrue(result["passed"])
            self.assertEqual(600,result["arms"]["fault"]["counts"]["recovered"])
            self.assertFalse(result["arms"]["fault"]["business_pass"])
            self.assertTrue(result["arms"]["control"]["business_pass"])


if __name__ == "__main__":
    unittest.main()
