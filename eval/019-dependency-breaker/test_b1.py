import json
from pathlib import Path
import struct
import tempfile
import unittest
from uuid import UUID

from archive import receipt
from b1 import JAR, cases, settings
from broker_link import grant
from review import cohort

TOPIC = "VoucherX_S06_b1"
RID = str(UUID(int=1901))


def frame(code=310, topic=TOPIC, origin="first"):
    props = f"KEYS\x01{RID}\x02VX_GENERATION\x01old\x02VX_DELIVERY\x01{origin}\x02"
    keys = ("b","i") if code == 310 else ("topic","properties")
    header = json.dumps(dict(code=code, extFields={keys[0]:topic, keys[1]:props})).encode()
    return struct.pack(">I",len(header))+header+RID.encode()


class TestB1(unittest.TestCase):
    def test_proxy_classifies_only_our_sends(self):
        for code in [10,310]:
            for origin in ["first","retry"]:
                self.assertEqual((RID,origin), grant(frame(code,origin=origin),TOPIC))
        self.assertIsNone(grant(frame(11),TOPIC))
        self.assertIsNone(grant(frame(topic="another"),TOPIC))
        with self.assertRaises(ValueError):
            grant(frame(origin="untagged"),TOPIC)

    def test_all_21_inputs_and_paired_configs(self):
        by_group = {}
        self.assertEqual(21,len(cases()))
        with tempfile.TemporaryDirectory() as parent:
            for case in cases():
                args, trial = settings(case,Path(parent)/case["name"],JAR)
                opts = trial.options
                arm = case["arm"]
                conf = dict(opts.effective_app)
                self.assertFalse(opts.environment["otel"]["enabled"])
                self.assertFalse(conf["voucherx.audit.enabled"])
                self.assertEqual(210 if arm=="C" else 200, conf.pop("voucherx.claim.redis.tokens-per-second"))
                self.assertEqual(arm!="C",conf.pop("voucherx.claim.admission.adaptive"))
                self.assertEqual(1000000 if arm=="B" else 8,conf.pop("voucherx.claim.delivery.breaker-minimum"))
                key = case["name"][:2]
                pair = (opts.workload.logical_sha256,conf,case["offset"],case["duration"])
                self.assertEqual(by_group.setdefault(key,pair),pair)
                if key.startswith("R"):
                    start = 90 + case["offset"]
                    count = sum(row["kind"]=="claim" and start<=row["offset"]<start+30 for row in opts.workload.rows)
                    self.assertEqual([5246,7206,7270,8569,6424][int(key[1])-1],count)
        self.assertEqual(8,len(by_group))

    def test_success_code_without_batch_cannot_authorize_hibernation(self):
        with tempfile.TemporaryDirectory() as parent:
            archive = Path(parent)
            (archive / "exit.status").write_text("0")
            with self.assertRaisesRegex(ValueError, "归档缺少正式试次"):
                receipt(archive, "sample", "019-1")

    def test_cooldown_pair_changes_only_mq_cooldown(self):
        baseline, tuned = cases("cooldown")
        key = "voucherx.claim.delivery.breaker-cooldown"
        with tempfile.TemporaryDirectory() as parent:
            _, old = settings(baseline, Path(parent) / baseline["name"], JAR)
            _, new = settings(tuned, Path(parent) / tuned["name"], JAR)
        self.assertEqual(old.options.workload.logical_sha256, new.options.workload.logical_sha256)
        self.assertEqual(old.options.seconds, new.options.seconds)
        self.assertEqual((30, 30), (baseline["offset"], baseline["duration"]))
        self.assertEqual((baseline["offset"], baseline["duration"]), (tuned["offset"], tuned["duration"]))
        previous = dict(old.options.effective_app)
        candidate = dict(new.options.effective_app)
        self.assertEqual(("3s", "1s"), (previous.pop(key), candidate.pop(key)))
        self.assertEqual(8, candidate["voucherx.claim.delivery.breaker-minimum"])
        self.assertEqual(previous, candidate)

    def test_retry_pair_holds_mq_cooldown_and_workload_constant(self):
        configurations = []
        with tempfile.TemporaryDirectory() as parent:
            for case in cases("retry"):
                _, trial = settings(case, Path(parent) / case["name"], JAR)
                config = dict(trial.options.effective_app)
                batch = config.pop("voucherx.claim.delivery.retry-batch")
                delay = config.pop("voucherx.claim.delivery.scan-delay")
                self.assertEqual("1s", config["voucherx.claim.delivery.breaker-cooldown"])
                configurations.append((batch, delay, config, trial.options.workload.logical_sha256))
        baseline, candidate = configurations
        self.assertEqual((32, "1s"), baseline[:2])
        self.assertEqual((64, "500ms"), candidate[:2])
        self.assertEqual(baseline[2:], candidate[2:])

    def test_cohort_waiting_at_deadline(self):
        row = dict(kind="claim",request_id=RID,status=202,start_s=0,done_s=.01)
        summary = cohort([row],{RID:1},{RID:31},30,{})
        self.assertEqual(0,summary["cohort_granted_before_end"])
        self.assertEqual(1,summary["granted_final"])
        self.assertEqual(30000,summary["grant_p99_ms"])
