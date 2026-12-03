"""纯离线夹具。采集进程测试只运行输出空锁计数的本地替身客户端。"""

import json
import os
import shutil
import subprocess
from pathlib import Path
import sys
import threading
from tempfile import TemporaryDirectory
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import review
from chain_os import capture
from database import Inserts, proven_resources, select_cluster
from entry_capture import Collector, check_receipt, peak_windows, window_capture
from scheduler import Scheduler

MS = 1_000_000


def meta():
    return dict(status="complete", lost=0, scheduler_scope="all_switches", service_cpus=[4,5,6,7],
                clock=[dict(mono_ns=t, wall_before_ns=t, wall_after_ns=t) for t in (0,30*MS)],
                start_mono_ns=0, end_mono_ns=30*MS, map_before=[], map_after=[],
                peer_threads={"app":[dict(distro_tid=12, host_tid=312, comm="http", comm_after="http")],
                              "broker":[dict(distro_tid=16, host_tid=316, comm="send", comm_after="send")]})


def switch(t, before, state, after, name):
    return dict(ts_ns=t*MS, cpu=4, event="sched_switch", prev_tid=before, next_tid=after, state=state,
                detail=f"next_comm={name} next_pid={after}")


def events():
    return [switch(1,0,"R",312,"http"), switch(4,312,"R+",316,"send"), switch(6,316,"S",999,"some task"),
            switch(8,999,"S",312,"http"), switch(12,312,"S",316,"send"),
            dict(ts_ns=16*MS,cpu=5,tid=316,event="sched_waking",target_tid=312),
            dict(ts_ns=16*MS,cpu=5,tid=881,event="sched_wakeup",target_tid=312),
            switch(20,316,"S",312,"http"), switch(25,312,"S",0,"idle")]


class SchedulerTest(unittest.TestCase):
    def test_preemption_sleep_wake_and_unmapped_competitor(self):
        trace = Scheduler(meta(), events(), [12])
        s = trace.segment(12,2*MS,24*MS)
        self.assertAlmostEqual(8, s["lower_ms"]["runnable"], places=2)
        self.assertAlmostEqual(4, s["lower_ms"]["sleeping"], places=2)
        self.assertAlmostEqual(10, s["lower_ms"]["on_cpu"], delta=.025)
        self.assertAlmostEqual(22, sum(s["lower_ms"].values())+s["unknown_ms"])
        waking, wake = [r for r in s["transitions"] if r["event"].startswith("sched_wak")]
        self.assertEqual((316,16*MS),(waking["peer_tid"],wake["mono_ns"]))
        owners = s["running_during_queue_by_cpu"][4]
        self.assertEqual([(316,"broker/send"),(999,"unmapped/some task")], [(v["tid"],v["thread"]) for v in owners])
        self.assertAlmostEqual(6,owners[0]["ms"],delta=.02)

    def test_missing_wakeup_and_edge_stay_unknown(self):
        trace = Scheduler(meta(), [e for e in events() if e["event"] != "sched_wakeup"], [12])
        result = trace.segment(12, 13*MS,19*MS)
        self.assertEqual(6, result["unknown_ms"])
        self.assertEqual("unmapped_tid", trace.segment(111,1,3)["status"])
        self.assertEqual("outside_capture", trace.segment(12,1,40*MS)["status"])

    def test_running_on_another_cpu_cannot_be_charged_to_the_queue(self):
        switches = events() + [dict(switch(26,0,"R",312,"http"),cpu=8)]
        trace = Scheduler(meta(), switches, [12])
        self.assertEqual("outside_service_cpus", trace.segment(12,2*MS,24*MS)["status"])

    def test_loss_clock_and_discontinuity_rejected(self):
        for altered in (dict(lost=3),dict(scheduler_scope="mysql_only"),dict(service_cpus=[4])):
            with self.subTest(altered=altered), self.assertRaises(ValueError):
                Scheduler(dict(meta(),**altered),events(),[12])
        with self.assertRaises(ValueError):
            Scheduler(meta(), events()[:2]+[switch(8,14,"S",312,"http")], [12])
        with self.assertRaises(ValueError):
            Scheduler(dict(meta(),clock=[dict(mono_ns=0,wall_before_ns=0,wall_after_ns=900000)]*2),[],[])

    def test_control_upper_bound_removes_unknown_time(self):
        def sample(ms, runnable, unknown):
            s = dict(status="measured",lower_ms={"runnable":runnable},unknown_ms=unknown)
            return dict(phases_ms={"pre":ms},root_detail={"scheduler":{"segments":{"filter_to_reservation":s}}})
        d = review.delta(sample(70,37,1),sample(20,4,10),"pre")
        self.assertEqual([23,34],d["measured_excess_ms"]["runnable"])
        self.assertFalse(d["majority"])
        self.assertEqual(27,d["unexplained_after_each_ms"]["runnable"])


def marker(t):
    return dict(type="calibration", start_ps=t*MS*1000, end_ps=t*MS*1000, sent_ns=t*MS, received_ns=t*MS)


def insertion(event=200, thread=20):
    return dict(type="event",kind="claim_insert",thread=thread,event=event,session=33,
                start_ps=10*MS*1000,end_ps=30*MS*1000,errors=0,affected=1)


def insert_records(rows, enabled=True):
    return [marker(1),marker(50),dict(type="batch",from_ps=MS*1000,to_ps=50*MS*1000,claim_inserts=enabled,rows=rows)]


def request():
    return dict(insert_ns=13*MS,dependency_spans=[dict(name="INSERT voucherx.claim_request",span="abcdef",
                      start_ns=9*MS,end_ns=36*MS)],post_detail=dict(status="paired",jdbc_ms=8,session=33,server_thread=20,
                      server_event=210,start_ns=37*MS))


class DatabaseTest(unittest.TestCase):
    def test_same_session_event_and_subdivision(self):
        child = dict(type="event",kind="waits",name="file",thread=20,event=201,parent_type="STATEMENT",
                     parent_event=200,start_ps=11*MS*1000,end_ps=14*MS*1000)
        result = Inserts(insert_records([insertion(),child]), []).split(request())
        self.assertEqual("paired",result["status"])
        self.assertEqual(dict(before_server=[0,0],remaining_in_mysql=[17,17],after_server_to_jdbc=[6,6]),result["split_ms"])
        self.assertEqual(201,result["children"][0]["event"])

    def test_ambiguity_session_and_coverage(self):
        for rows,gaps,status in (
                ([insertion(),insertion(201)],[],"ambiguous"),
                ([insertion(thread=21)],[],"statement_identity_mismatch"),
                ([dict(insertion(),session=34)],[],"server_event_missing"),
                ([insertion()],[dict(kind="statements",from_ps=MS*1000,to_ps=50*MS*1000)],"history_gap"),
                ([],[],"server_event_missing")):
            with self.subTest(status=status):
                self.assertEqual(status, Inserts(insert_records(rows),gaps).split(request())["status"])
        self.assertEqual("history_gap",Inserts(insert_records([],False),[]).split(request())["status"])

    def test_write_lease_identifies_insert_without_commit_server_event(self):
        r = request()
        r["post_detail"] = dict(status="server_event_missing", session=33, jdbc_ms=8, start_ns=37*MS)
        self.assertEqual("paired", Inserts(insert_records([insertion()]),[]).split(r)["status"])

    def test_missing_trace_and_wrong_time(self):
        self.assertEqual("missing_insert_span_or_write_session",Inserts(insert_records([]),[]).split({})["status"])
        row = dict(insertion(),end_ps=37*MS*1000)
        self.assertEqual("clock_mismatch",Inserts(insert_records([row]),[]).split(request())["status"])

    def test_resource_projection_requires_confirmed_session_and_statement(self):
        chain = dict(kind="redo_governor_resource_chain")
        members = [dict(session=s, statement=40, directory_overlap_ns=s*MS) for s in (2, 3)]
        redo = dict(evidence_sufficient=True, confirmed_sessions=[2], chains=[{"members":members}])
        result = proven_resources(dict(decision="sufficient", chains=[chain], redo=redo))
        self.assertEqual({(2, 40):{"redo_directory_sync":2}}, result)
        self.assertFalse(proven_resources(dict(decision="blind_spot", chains=[chain], redo=redo)))

    def test_resource_excess_uses_whole_control_commit_as_upper_bound(self):
        def row(phase, jdbc, measured):
            return dict(phases_ms={"post":phase}, post_detail=dict(status="paired", jdbc_ms=jdbc, server_ms=jdbc),
                        root_detail=dict(insert={"status":"missing"}, commit_resource_lower_ms=measured))
        result = review.delta(row(75,70,{"redo_directory_sync":52}),row(25,20,{}),"post")
        self.assertEqual([32,70], result["measured_excess_ms"]["redo_directory_sync"])
        self.assertEqual(18, result["unexplained_after_each_ms"]["redo_directory_sync"])

    def test_only_truly_overlapping_sessions(self):
        def sample(a,b,session):
            return dict(client={"session":session},jdbc_ns=b-a,server_start_epoch_bounds_ns=[a,a],
                        server_end_epoch_bounds_ns=[b,b])
        left, target, right = sample(1,10,1),sample(5,15,2),sample(11,20,3)
        _, group, moment = select_cluster([left,target,right],[target])
        self.assertEqual(2,len(group))
        self.assertEqual(5,moment)


class ArchiveTest(unittest.TestCase):
    def test_pair_directory_can_coexist_with_supplement_without_overwrite(self):
        with TemporaryDirectory() as folder:
            root = Path(folder)
            script = root/"scripts/remote-test/collect.sh"
            script.parent.mkdir(parents=True)
            shutil.copy(review.HERE.parents[1]/"scripts/remote-test/collect.sh",script)
            fake = root/"rsync"
            fake.write_text('#!/bin/bash\nset -eu\nout=${!#}\necho 0 > "$out/exit.status"\necho fixture > "$out/task.log"\n')
            fake.chmod(0o700)
            env = dict(os.environ, PATH=str(root)+os.pathsep+os.environ["PATH"])
            args = ["bash",str(script),"offline-fixture","012-claim-entry-latency","012-2"]
            for name in ("pair-01","pair-01-supplement-diagnostic-01"):
                subprocess.run([*args,name],env=env,check=True,capture_output=True)
                dest = root/"eval/012-claim-entry-latency/raw/012-2"/name
                self.assertEqual("fixture", (dest/"task.log").read_text().strip())
            for duplicate_or_invalid in ("pair-01","../pair-02"):
                result = subprocess.run([*args,duplicate_or_invalid],env=env,capture_output=True)
                self.assertNotEqual(0,result.returncode)

    def test_partial_evidence_preserves_population_and_same_request(self):
        with TemporaryDirectory() as folder:
            stages = [dict(role=k,seconds=n) for k,n in [("burst",20),("recovery",60)]*3]
            locations = {}
            for arm in ("reference","diagnostic"):
                work = Path(folder)/arm/"report"/"repeated-burst"
                work.mkdir(parents=True)
                locations[arm] = work
                (work/"app-config.json").write_text(json.dumps(dict(observation={"isolated_mysql":True},stages=stages)))
                windows = [{"offsets_s":v} for v in peak_windows(stages)] if arm == "diagnostic" else []
                (work/"entry-collector.json").write_text(json.dumps(dict(status="complete",diagnostic=arm=="diagnostic",
                    effective_cpus=[10,11],driver_cpus=[8,9],pid=2,driver_pid=1,windows=windows)))
                (work/"pool-lease-clock.json").write_text('{"steadyStartNs":10000000000}')
            request = dict(id="a",peak=1,phase="pre",tail=True,pre_detail={"status":"unsampled_http"},
                           post_detail={"status":"missing_client"})
            rows = [dict(arm=arm,slow={"id":"a"},same_request_other_arm={"id":"a"},
                         ordinary=None,detailed_ordinary=None) for arm in locations]
            report = dict(requests=rows,repeated_explanation_for_both=False)
            review.augment(report, {"diagnostic":{"a":request}}, locations, {"samples":[],"coverage_gaps":[]}, [])
            self.assertEqual(1, report["diagnostic_counts"]["pre"]["all_tail_cases"])
            self.assertEqual("unsampled_http",rows[0]["same_request_other_arm"]["root_detail"]["scheduler"]["status"])
            self.assertEqual("missing_control",rows[1]["root_comparison"]["status"])
            self.assertTrue(all(p["commit_chain"]["decision"]=="insufficient" for p in report["peak_evidence"]))


class CaptureTest(unittest.TestCase):
    def test_specialized_trace_output_uses_open_descriptors(self):
        with TemporaryDirectory() as root:
            folder = Path(root)

            def kernel(args, **kwargs):
                self.assertEqual(subprocess.DEVNULL, kwargs["stdout"])
                first = args.index("--outputs") + 1
                trace, metadata = (Path(arg) for arg in args[first:first+2])
                trace.write_bytes(b"fixture trace\n")
                metadata.write_text(json.dumps(dict(status="complete", lost=0, directory_sidecars={"renames": []})))
                return subprocess.CompletedProcess(args, 0, stderr=b"")

            namespace = os.readlink(f"/proc/{os.getpid()}/ns/pid").encode()
            with (patch("chain_os.subprocess.check_output", return_value=namespace),
                  patch("chain_os.subprocess.run", side_effect=kernel)):
                capture(folder, 1, 100, 200, 24, peers=[("app", 2)])
            self.assertEqual(b"fixture trace\n", (folder/"mysql-chain-os.trace").read_bytes())
            record = json.loads((folder/"mysql-chain-os.json").read_bytes())
            self.assertEqual(("complete", 0, 200), (record["status"], record["lost"], record["scheduled_start_epoch_ns"]))
            self.assertTrue((folder/"mysql-redo-renames.jsonl").is_file())

    def test_history_calibration_retries_with_fresh_marker(self):
        mysql = review.entry_review.run_path(str(review.HERE.parent/"005-grant-latency/mysql_commit.py"))
        refresh = mysql["capture_calibration"]
        missing = mysql["MissingCalibration"]
        log = []
        with patch.dict(refresh.__globals__, {"calibrate": unittest.mock.Mock(side_effect=[missing("gone"), {"end_ps":10}])}):
            result = refresh(object(), 3, {}, log.append, True)
            retries = [args[1] for args, _ in refresh.__globals__["calibrate"].call_args_list]
        self.assertEqual([3,"3-retry-1"], retries)
        self.assertEqual({"end_ps":10}, result)
        self.assertEqual(["calibration_retry"], [row["type"] for row in log])

    def test_sql_scope_preserves_old_history_and_uses_wait_clock(self):
        collect = review.entry_review.run_path(str(review.HERE.parent/"005-grant-latency/mysql_commit.py"))
        sql = collect["event_query"](100,200,wait_bounds=(900,999),claim_inserts=True)
        self.assertIn("e.SQL_TEXT LIKE '%accepted_at%'", sql)
        self.assertIn("e.TIMER_END > 900 AND e.TIMER_END <= 999", sql)
        self.assertIn("'kind','claim_insert'", sql)
        self.assertNotIn("'kind','claim_insert'", collect["event_query"](100,200))
        self.assertNotIn("'sql_text',", sql.lower())

    def test_windows_use_business_origin(self):
        stages = [dict(role=k,seconds=n) for k,n in [("burst",20),("recovery",60)]*3]
        self.assertEqual([(-2,22),(78,102),(158,182)],peak_windows(stages))

    def test_three_independent_windows_keep_a_failed_peak(self):
        offsets = [(-2,22),(78,102),(158,182)]
        with TemporaryDirectory() as root:
            work = Path(root)
            (work/"pool-lease-clock.json").write_text('{"steadyStartNs":10000000000}')
            config = dict(java_pid=170, containers={k:k for k in ("mysql","redis","broker","namesrv")}, windows=offsets)
            def docker(args, **kwargs):
                if args[1] == "inspect":
                    return b"132"
                return "PID COMMAND\n 163 " + ("redis-server" if args[2] == "redis" else "java") + "\n"
            def current(app, stop, factory, *, folder, window):
                rows = [dict(type="setup", offsets=window), dict(type="complete", samples=3)]
                (folder/"mysql-chain-current.jsonl").write_text("".join(json.dumps(r)+"\n" for r in rows))
            def capture(folder, pid, anchor, start, duration, *, peers, work):
                self.assertEqual(132,pid)
                self.assertEqual([("app",170),("redis",163),("broker",163),("namesrv",163)], peers)
                self.assertEqual(24,duration)
                if folder.name == "peak-2":
                    raise ValueError("fixture error")
                (folder/"mysql-chain-os.json").write_text('{"status":"complete","lost":0}')
            with patch("entry_capture.subprocess.check_output",side_effect=docker):
                rows = window_capture(SimpleNamespace(work=work), config, threading.Event(), current, None, capture)
            self.assertEqual(["complete","error","complete"], [r["os"] for r in rows])
            self.assertEqual([3,3,3], [r["current_samples"] for r in rows])
            for i,r in enumerate(rows,1):
                path = work/"entry-windows"/f"peak-{i}"/"mysql-chain-current.jsonl"
                self.assertEqual(r["offsets_s"],json.loads(path.read_text().splitlines()[0])["offsets"])

    def test_reference_process_uses_isolated_interpreter_and_cpu(self):
        old = os.sched_getaffinity(0)
        if not {8,9,10,11}.issubset(old):
            self.skipTest("需要 WSL 冻结的 CPU 分组")
        try:
            os.sched_setaffinity(0,{8,9})
            with TemporaryDirectory() as root:
                work = Path(root)
                # 每个查询都从 stdin 读入，替身不连接 MySQL 或 Docker。
                args = [sys.executable,"-c","import sys; q=sys.stdin.read(); print('{}' if 'JSON_OBJECT' in q else 'locks\\t0')"]
                svc = SimpleNamespace(mysql_command=lambda:(args,os.environ),name=lambda role:"fixture-"+role)
                app = SimpleNamespace(work=work,services=svc,process=SimpleNamespace(pid=os.getpid()),
                                      claim_entry_details=False,lock_interval_seconds=.05)
                collector = Collector(app,[],SimpleNamespace(collector={10,11}))
                try:
                    collector.start()
                    deadline = time.monotonic()+3
                    path = work/"mysql-waits.jsonl"
                    while time.monotonic() < deadline and not (path.is_file() and path.stat().st_size):
                        time.sleep(.02)
                    collector.end_load()
                finally:
                    collector.close()
                result = check_receipt(work,dict(observation={"isolated_mysql":True},stages=[]),"reference")
                self.assertEqual([10,11],result["effective_cpus"])
                self.assertEqual(0,json.loads(path.read_text().splitlines()[0])["data"]["locks"])
                self.assertFalse((work/"mysql-commits.jsonl").exists())
                self.assertFalse((work/"entry-windows").exists())
        finally:
            os.sched_setaffinity(0,old)


if __name__ == "__main__":
    unittest.main()
