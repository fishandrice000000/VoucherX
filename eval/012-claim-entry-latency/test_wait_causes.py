"""012-3 的离线边界用例，使用合成数据库事件和独立 JDK 进程。"""

from pathlib import Path
import subprocess
import tempfile
import unittest

from group_probe import NEXT_OFFSET, installed, trace_counts
from group_review import match_commit, overlaps_with_condition, rebuild
from java_waits import recording, read_waits, match_waits


def fixture():
    def u(ts, tid, event, **fields):
        return dict(ts_ns=ts*1000, tid=tid, event=event, detail=" ".join(f"{k}={v:#x}" for k,v in fields.items()))

    def os_event(ts, event, **fields):
        return dict(ts_ns=ts*1000, tid=41, event=event, **fields)

    rows = [u(2,40,"vx_order",thd=100), u(3,41,"vx_order",thd=200),
            u(4,41,"vx_sync",head=100,tail_slot=200+NEXT_OFFSET,count=2),
            u(5,41,"vx_bin_begin",head=100), os_event(6,"sys_enter_fdatasync",fd=7),
            os_event(7,"ext4_sync_file_enter",dev="8:1",ino=12),
            os_event(15,"ext4_sync_file_exit",dev="8:1",ino=12,ret=0),
            os_event(16,"sys_exit_fdatasync",ret=0), u(17,41,"vx_bin_end",head=100),
            u(19,42,"vx_notify",head=100,stage=0), u(20,42,"vx_member",thd=100,next=200),
            u(21,42,"vx_member",thd=200,next=0), u(22,42,"vx_broadcast",stage=0)]
    fd = {"7":["/var/lib/mysql/binlog.000001", "8:1", 12]}
    return rows, {"group_file_ids":[fd.copy(), fd.copy()]}


class GroupEvidence(unittest.TestCase):
    def test_member_leader_notifier_and_sync(self):
        rows, meta = fixture()
        index, hits = rebuild(rows, meta)
        self.assertEqual(hits["vx_member"], 2)
        for tid in (40, 41):
            result = match_commit(index, tid, dict(server_start_epoch_bounds_ns=[0,0],
                                                   server_end_epoch_bounds_ns=[24000,24000]), (0,0))
            group, = result["groups"]
            self.assertEqual((41,42,2), (group["leader_tid"], group["notifying_tid"], group["count"]))
            wait = dict(kind="waits", name="binlog::COND_done", event=89, start_bounds_ns=[0,0], end_bounds_ns=[20000,20000])
            overlap, = overlaps_with_condition(result, [wait], (0,0))
            self.assertEqual((89, .008), (overlap["wait_event"], overlap["lower_ms"]))
        self.assertFalse(match_commit(index, 40, dict(server_start_epoch_bounds_ns=[0,3000],
                         server_end_epoch_bounds_ns=[24000,24000]), (0,0)).get("groups"))

    def test_missing_member_changed_inode_wrong_tail(self):
        rows, meta = fixture()
        self.assertFalse(rebuild(rows[:-3]+rows[-2:],meta)[0])
        bad = [dict(r,detail="head=100 tail_slot=1 count=2") if r["event"]=="vx_sync" else r for r in rows]
        self.assertFalse(rebuild(bad,meta)[0])
        meta["group_file_ids"][1]["7"] = ["x","8:1",34]
        self.assertFalse(rebuild(rows,meta)[0][40][0][2]["operation"]["files"])

    def test_reused_thd_needs_new_order(self):
        rows, meta = fixture()
        later = [dict(r,ts_ns=r["ts_ns"]+40000) for r in rows[2:]]
        index, _ = rebuild(rows+later,meta)
        self.assertEqual(len(index[40]),1)
        self.assertEqual(len(index[41]),1)

    def test_wrong_binary_fails_before_registration(self):
        with self.assertRaisesRegex(ValueError, "mysqld"):
            with installed(None,None,Path(__file__)):
                self.fail("unexpected registration")

    def test_raw_trace_receipt(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp)/"trace"
            path.write_bytes(b"abc: vx_order: x=1\nabc: vx_sync_alt: x=2\n")
            counts = trace_counts(path)
            self.assertEqual((1,0,1), tuple(counts[k] for k in ("vx_order","vx_sync","vx_sync_alt")))


class TrialSelection(unittest.TestCase):
    def test_two_diagnostic_directories_are_distinct(self):
        import json
        import review
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            (root/"inputs").mkdir()
            order = ["reference","diagnostic","diagnostic"]
            schedule = dict(experiment="012-3", orders=[order], max_replacements=0)
            (root/"inputs/schedule.json").write_text(json.dumps(schedule))
            trials = [dict(arm=arm, directory=f"trial-{n}", correctness=True, invalid=[], cleaned_at=1)
                      for n,arm in enumerate(order)]
            progress = dict(status="completed", completed_pairs=1, attempts=[dict(trials=trials)])
            (root/"pairs.json").write_text(json.dumps(progress))
            for n in (1,2):
                selected = review.entry_review.select_trials(root, [], experiment="012-3", diagnostic_round=n)
                self.assertEqual(["trial-0", f"trial-{n}"], [t["directory"] for _,t in selected])
            trials[-1]["invalid"] = ["collector"]
            (root/"pairs.json").write_text(json.dumps(progress))
            with self.assertRaises(ValueError):
                review.entry_review.select_trials(root, [], experiment="012-3", diagnostic_round=1)


    def test_retry_replaces_only_the_omitted_probe_with_original_inputs(self):
        import json
        import review
        from run_011 import digest, prepare_wait_probe_retry

        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            parent, extra = root / "original", root / "retry"
            inputs = parent / "inputs"
            inputs.mkdir(parents=True)
            order = ["reference", "diagnostic", "diagnostic"]
            schedule = dict(experiment="012-3", orders=[order], max_replacements=0, inputs={})
            for arm in ("reference", "diagnostic"):
                path = inputs / f"{arm}.toml"
                path.write_text(f'arm = "{arm}"\n')
                (inputs / f"preview-{arm}.json").write_text("{}")
                schedule["inputs"][arm] = dict(file=path.name, sha256=digest(path))
            (inputs / "schedule.json").write_text(json.dumps(schedule))
            trials = [dict(arm=arm, directory=f"pair-01-attempt-1/trial-{n}-{arm}-pool-40",
                           correctness=True, invalid=[], cleaned_at=1)
                      for n,arm in enumerate(order, 1)]
            failed = trials[-1]
            failed.update(correctness=None, invalid=["driver", "stage:burst-2:driver"],
                          entry_collector={"status":"complete"}, worker="worker")
            progress = dict(status="stopped", stop_reason="pair_retry_budget_exhausted", attempts=[dict(trials=trials)])
            (parent / "pairs.json").write_text(json.dumps(progress))
            work = parent / failed["directory"] / "worker/report/repeated-burst"
            work.mkdir(parents=True)
            source = inputs / "diagnostic.toml"
            (parent / failed["directory"] / "input.toml").write_bytes(source.read_bytes())
            report = work / "steady-summary.json"
            report.write_text('{"generator_omissions":{"claim":156}}')
            prepare_wait_probe_retry(extra / "inputs", parent)
            self.assertEqual(source.read_bytes(), (extra / "inputs/diagnostic.toml").read_bytes())
            retry = dict(trials[1], directory="pair-01-attempt-1/trial-1-diagnostic-pool-40")
            receipt = dict(status="completed", completed_single_arm="diagnostic",
                           valid_in_completed_pairs={"diagnostic":1}, attempts=[dict(trials=[retry])])
            (extra / "pairs.json").write_text(json.dumps(receipt))
            for n, want in ((1, (parent, trials[1])), (2, (extra, retry))):
                reference, diagnostic = review.entry_review.select_trials(
                    parent, [extra], experiment="012-3", diagnostic_round=n)
                self.assertEqual((parent, trials[0]), reference)
                self.assertEqual(want, diagnostic)
            report.write_text('{"generator_omissions":{}}')
            with self.assertRaises(ValueError):
                review.entry_review.select_trials(parent, [extra], experiment="012-3", diagnostic_round=2)


class JavaEvidence(unittest.TestCase):
    def test_real_recording_with_owner_stack_and_park(self):
        source = """
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.locks.LockSupport;
class WaitFixture {
    static final Object lock = new Object();
    public static void main(String[] args) throws Exception {
        System.out.println("ready");
        System.in.read();
        var acquired = new CountDownLatch(1);
        var owner = new Thread(() -> {
            synchronized (lock) {
                acquired.countDown();
                LockSupport.parkNanos(lock, 120_000_000L);
            }
        });
        owner.start();
        acquired.await();
        synchronized (lock) { System.out.println("complete"); }
        owner.join();
        System.in.read();
    }
}
"""
        with tempfile.TemporaryDirectory() as temp:
            work = Path(temp)
            target = work / "WaitFixture.java"
            target.write_text(source)
            subprocess.run(["javac",target],check=True)
            with subprocess.Popen(["java","-cp",work,"WaitFixture"],stdin=subprocess.PIPE,stdout=subprocess.PIPE) as java:
                try:
                    self.assertEqual(java.stdout.readline(), b"ready\n")
                    receipt = {}
                    with recording(java.pid,work,receipt):
                        java.stdin.write(b"x")
                        java.stdin.flush()
                        self.assertEqual(java.stdout.readline(), b"complete\n")
                finally:
                    java.stdin.close()
                    java.wait(10)
            waits = read_waits(work/"claim-waits.jfr")
            found = [w for items in waits.values() for w in items if any("WaitFixture" in f for f in w["stack"])]
            monitor, = [w for w in found if w["kind"]=="jdk.JavaMonitorEnter" and w["object_class"]=="java/lang/Object"]
            park, = [w for w in waits[monitor["previous_owner_tid"]] if w["kind"]=="jdk.ThreadPark"]
            self.assertGreater(park["address"],0)
            match = match_waits(waits,None,monitor["previous_owner_tid"],park["start_ns"],park["end_ns"])
            self.assertGreater(match["matches"][0]["overlap_ms"],5)
            self.assertEqual(0,receipt["events"]["jdk.DataLoss"])
