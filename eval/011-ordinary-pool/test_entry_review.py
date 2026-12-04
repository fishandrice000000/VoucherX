"""合成 CPU、调度、JDBC 与数据库时钟边界，验证 011-2 能判定和必须留空的情况。"""

from pathlib import Path
import json
from tempfile import TemporaryDirectory
import unittest

import entry_review as review


class EntryReviewTest(unittest.TestCase):

    def test_supplement_selects_only_missing_arm_with_same_inputs(self):
        with TemporaryDirectory() as temp:
            base = Path(temp) / "original"
            redo = Path(temp) / "supplement"
            common = dict(experiment="011-2", max_replacements=0, cooldown_seconds=60,
                          baseline_sha256="base", inputs={"reference": "R", "diagnostic": "D"}, artifacts={"jar": "J"})
            reference = dict(arm="reference", cleaned_at=10, correctness=True, invalid=[])
            invalid = dict(arm="diagnostic", cleaned_at=20, correctness=True, invalid=["stage:burst-2:driver"])
            diagnostic = dict(arm="diagnostic", cleaned_at=30, correctness=True, invalid=[])
            for root, schedule, receipt in (
                    (base, dict(common, orders=[["reference", "diagnostic"]]),
                     dict(status="stopped", stop_reason="pair_retry_budget_exhausted", attempts=[{"trials": [reference, invalid]}])),
                    (redo, dict(common, orders=[["diagnostic"]], entry_arm="diagnostic"),
                     dict(status="completed", completed_single_arm="diagnostic", attempts=[{"trials": [diagnostic]}]))):
                (root / "inputs").mkdir(parents=True)
                (root / "inputs/schedule.json").write_text(json.dumps(schedule))
                (root / "pairs.json").write_text(json.dumps(receipt))
            self.assertEqual([(base, reference), (redo, diagnostic)], review.select_trials(base, [redo]))
            with self.assertRaisesRegex(ValueError, "缺失组"):
                review.select_trials(base, [redo, redo])
            with self.assertRaisesRegex(ValueError, "正式配对或有效"):
                review.select_trials(base, [])
            schedule["artifacts"] = {"jar": "different"}
            (redo / "inputs/schedule.json").write_text(json.dumps(schedule))
            with self.assertRaisesRegex(ValueError, "冻结输入"):
                review.select_trials(base, [redo])

    def test_counter_bounds_and_missing_clock(self):
        window = review.interval((10, 3, 8, 12), (22, 10, 14, 24))
        self.assertEqual([3e-6, 7e-6], window["cpu_ms"])
        self.assertEqual([2e-6, 6e-6], window["runqueue_ms"])
        missing = review.interval((0, -1, 0, 1), (12, -1, 0, 13))
        self.assertNotIn("cpu_ms", missing)
        self.assertNotIn("runqueue_ms", missing)
        with self.assertRaises(ValueError):
            review.interval((10, 1, 1, 13), (12, 2, 1, 14))

    def test_probe_identity_rank_and_wall_clock(self):
        base = "1970-01-01T00:00:01Z"
        # UTC 对齐单调时钟，1020..1300 的微小 delta 用整数纳秒复核。
        probe = dict(entry_trace="T", entry_span="H", arrived_at=base, tid="9", compared="2", read_lease="1",
                     line=42, clock_before_ns="1000", clock_after_ns="1000", clock_at=base,
                     requested_ns="1302", acquired_ns="1399", first_method="setReadOnly")
        for i,name in enumerate(review.TICKS):
            before = 1000+i*100
            probe[name] = f"{before},{20+i*30},{10+i*45},{before+2}"
        r = dict(user=1, probe=probe, trace="T", entry_span="H", arrived_ns=review.NS,
                 first_span="sql", first_operation="set read only", first_ns=review.NS+520, first_ms=.00052)
        # 收尾校时发生在最后一次快照之后。
        probe["clock_before_ns"] = probe["clock_after_ns"] = "2000"
        probe["clock_at"] = "1970-01-01T00:00:01.000001Z"
        result = review.pre_detail(r, [], "parsed")
        self.assertEqual("measured", result["status"])
        self.assertEqual([18e-6,18e-6], result["jdbc_hook_to_span_ms"])
        self.assertEqual(0, result["safepoint_upper_ms"])
        self.assertAlmostEqual(5*98e-6, result["filter_to_jdbc"]["wall_ms"])
        probe["compared"] = "3"
        self.assertEqual("credential_position_mismatch", review.pre_detail(r, [], "missing_file")["status"])
        probe["compared"] = "2"
        probe.update(auth_lookup="indexed", auth_user="1", compared="1")
        self.assertEqual("indexed", review.pre_detail(r, [], "parsed")["auth_lookup"])
        probe["auth_user"] = "8"
        self.assertEqual("credential_identity_mismatch", review.pre_detail(r, [], "parsed")["status"])
        probe["entry_span"] = "sibling"
        self.assertEqual("identity_mismatch", review.pre_detail(r, [], "parsed")["status"])

    def test_commit_respects_feasible_offsets_and_partial_evidence(self):
        ms = review.MS
        client = dict(startNs=10*ms,endNs=40*ms,session=7,succeeded=True,lease=4,ordinal=1,
                      entryTrace="T",entrySpan="H")
        child = dict(kind="stages", name="stage/sql/waiting for handler commit", thread=8, event=9,
                     parent_event=3, start_ps=3*ms*1000, end_ps=18*ms*1000)
        server = dict(session=7, thread=8,event=3,start_ps=2*ms*1000,end_ps=22*ms*1000)
        ev = dict(status="paired",client=client,server=server,clock_offset_bounds_ns=[9*ms,11*ms],nested=[child])
        r = dict(probe={"line":20},confirm_context=("T","H"),insert_ns=9*ms,confirmed_ns=42*ms,
                 jdbc_trace=dict(start_ns=10*ms,end_ns=40*ms))
        gaps = [dict(kind="waits",from_ps=0,to_ps=3*ms*1000)]
        out = review.post_detail(r,[ev],gaps)
        self.assertEqual(("paired", 20, [1,3], [7,9]), (out["status"],out["server_ms"],out["before_server_ms"],out["after_server_ms"]))
        self.assertEqual(["waits"], out["history_gaps"])
        self.assertEqual(15, out["children"][0]["duration_ms"])
        self.assertEqual("ambiguous_client", review.post_detail(r,[ev,ev],[])["status"])
        self.assertEqual("history_gap", review.post_detail(r,[dict(ev,status="history_gap")],[])["status"])
        r["confirm_context"]=("other","H")
        self.assertEqual("missing_sampled_commit_identity", review.post_detail(r,[ev],[])["status"])

    def test_cause_needs_positive_matched_excess_in_both_intervals(self):
        case = dict(phases_ms={"post":100}, post_detail=dict(status="paired",jdbc_ms=97,server_ms=88,
                    before_server_ms=[3,5],after_server_ms=[4,6]))
        normal = dict(phases_ms={"post":32}, post_detail=dict(status="paired",jdbc_ms=30,server_ms=24,
                      before_server_ms=[2,5],after_server_ms=[1,4]))
        self.assertEqual(["mysql"], review.comparisons(case,normal,"post")["explains_majority"])
        case["phases_ms"]["post"]=200
        self.assertEqual([], review.comparisons(case,normal,"post")["explains_majority"])
        normal["post_detail"]["status"]="timing_insufficient"
        self.assertEqual({}, review.comparisons(case,normal,"post"))

    def test_controls_do_not_cross_peak_rank_or_reuse(self):
        def row(i, second, user=100, peak=1, tail=False):
            return dict(id=i, at_s=second, user=user, peak=peak, tail=tail, phase="pre", central=not tail, phases_ms={},
                        first_ns=4,probe={})
        g = {x["id"]:x for x in [row("s1",1,tail=True),row("s2",2,tail=True),row("a",1.1),
                                  row("b",3),row("wrong_rank",1.01,user=10000),row("wrong_peak",2.01,peak=2)]}
        self.assertEqual({"s1":"a","s2":"b"}, {k:v["id"] for k,v in review.choose_controls(g,detailed=True).items()})

    def test_wait_watermark_without_full_group_commit_sampler(self):
        from runpy import run_path
        mysql = run_path(str(review.HERE.parent/"005-grant-latency/mysql_commit.py"))
        sql = mysql["event_query"](1, 2, wait_bounds=(901, 902))
        self.assertIn("e.TIMER_END > 901 AND e.TIMER_END <= 902", sql)
        self.assertIn("e.TIMER_END > 1 AND e.TIMER_END <= 2", sql)
        self.assertNotIn("e.OBJECT_INSTANCE_BEGIN", sql)
        with self.assertRaises(ValueError):
            mysql["event_query"](1, 2, wait_bounds=(902,901))

    def test_sufficient_evidence_requires_a_repeated_cause_for_each_path(self):
        rows = {}
        for peak in (1, 2):
            for phase, user in (("pre", 10), ("post", 10000)):
                for tail in (False, True):
                    ident = f"{peak}-{phase}-{tail}"
                    cpu = 45 if tail else 4
                    commit = 76 if tail else 20
                    rows[ident] = dict(id=ident, peak=peak, user=user, at_s=peak*80+int(tail),
                        http_ms=140 if tail else 40, tail=tail, central=not tail, phase=phase,
                        phases_ms={"pre": 60 if tail else 10, "post": 82 if tail else 23},
                        first_ns=1, probe={}, pre_detail=dict(status="measured", first_ms=cpu+6,
                            parts={"auth":{"cpu_ms":[cpu,cpu]}}, filter_to_jdbc={}, borrow_ms=.1),
                        post_detail=dict(status="paired", jdbc_ms=commit, server_ms=commit-2,
                            before_server_ms=[1,1], after_server_ms=[1,1]))
        arms = {"reference": rows, "diagnostic": rows}
        cuts = {"reference": 100, "diagnostic": 100}
        result = review.summarize(arms, cuts)
        self.assertTrue(result["repeated_explanation_for_both"])
        self.assertEqual([1,2], result["coverage"]["post"]["mysql"]["peaks"])
        rows["2-post-True"]["post_detail"]["status"] = "ambiguous"
        self.assertFalse(review.summarize(arms, cuts)["repeated_explanation_for_both"])

    def test_root_tree_excludes_detached_and_read_commits(self):
        import duckdb
        with TemporaryDirectory() as folder:
            db = Path(folder)/"entry.duckdb"
            with duckdb.connect(str(db)) as c:
                c.execute((review.OTEL/"schema.sql").read_text())
                c.execute("insert into business_events values ('diagnostic','r','A','claim_acceptance_confirmed',100,'T','h',2,null)")
                def span(sid,parent,name,scope,begin,end,kind=3):
                    c.execute("insert into spans (run_id,round,trace_id,span_id,parent_span_id,name,kind,scope,start_ns,end_ns) values ('diagnostic','r','T',?,?,?,?,?,?,?)",
                              [sid,parent,name,kind,scope,begin,end])
                span("h",None,"POST /api/activities/{activityId}/claims","server",0,110,2)
                span("1","h","Set transaction access mode 'read-only'","MySQL Connector/J",12,14)
                span("2","h","SELECT voucherx.claim_request","io.opentelemetry.jdbc",17,19)
                span("3","h","Commit","MySQL Connector/J",22,24)
                span("4","h","SELECT voucherx.coupon_activity","io.opentelemetry.jdbc",31,33)
                span("5","h","EVALSHA","io.opentelemetry.lettuce",38,40)
                span("lock","h","SELECT voucherx.coupon_activity","io.opentelemetry.jdbc",41,43)
                span("6","h","INSERT voucherx.claim_request","io.opentelemetry.jdbc",45,50)
                span("7","h","Commit","MySQL Connector/J",55,90)
                span("detached",None,"Commit","MySQL Connector/J",51,95)
            r=dict(confirm_context=("T","h"),confirmed_ns=100,arrived_ns=10,insert_ns=46,phases_ms={})
            review.entry_spans(db,{"diagnostic":{"A":r}})
            self.assertEqual("1",r["first_span"])
            self.assertEqual("7",r["jdbc_trace"]["span"])
            self.assertEqual(10e-6,r["jdbc_trace"]["after_commit_ms"])


if __name__ == "__main__":
    unittest.main()
