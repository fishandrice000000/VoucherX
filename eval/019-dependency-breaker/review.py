"""用冻结请求、明确的发送边界、主库与完整 Broker 队列复算每个 B1 试次。"""
from collections import Counter
from statistics import median
import json

from evidence import (epoch_seconds, events, inspect_receipts, confirmation_times, percentile,
                      reconcile_business, ReconciliationError, reply_code)
from recovery import broker_evidence


def read(path):
    return json.loads(path.read_text())


def milliseconds(values):
    return {"count": len(values), "p50_ms": percentile(values, .5), "p99_ms": percentile(values),
            "max_ms": max(values, default=None)}


def cohort(rows, accepted, finished, stop, entry_reasons):
    claims = [r for r in rows if r["kind"] == "claim"]
    redeems = [r for r in rows if r["kind"] == "redeem"]
    ids = {r["request_id"] for r in claims}
    issued = ids & finished.keys()
    rejected = [r for r in claims if r.get("status") == 503 and reply_code(r) == "BUSY"]
    reasons = Counter(entry_reasons.get(r["request_id"], "UNKNOWN") for r in rejected)

    def http(values):
        return percentile([(r["done_s"]-r["start_s"])*1000 for r in values])
    registered = [r for r in claims if r["request_id"] in accepted]
    return dict(sent=len(claims), accepted=len(registered), busy=len(rejected), busy_reasons=dict(reasons),
                busy_rate=len(rejected)/len(claims) if claims else None,
                granted_final=len(issued), cohort_granted_before_end=sum(finished[i] < stop for i in issued),
                confirmed_all_in_window=None, entry_p99_ms=http(claims), accepted_p99_ms=http(registered),
                busy_p99_ms=http(rejected), grant_p99_ms=percentile([(finished[i]-accepted[i])*1000
                         for i in issued if i in accepted]), redemption_sent=len(redeems),
                redemption_ok=sum(r["status"] == 200 for r in redeems), redemption_p99_ms=http(redeems))


def review(out):
    meta = read(out/"inputs.json")
    case = meta["case"]
    w = out/"b1"
    window = read(out/"window.json")
    zero = float(epoch_seconds(read(w/"load.json")["window_start_at"]))
    t0, t1 = [(window[k]+window["epoch_offset_ns"])/1e9 for k in ("start_ns","end_ns")]
    end = zero + meta["seconds"]
    start = zero + case["warmup"]
    plan, rows = read(w/"plan.json"), read(w/"responses.json")
    samples = read(w/"admission.json")
    db, rechecks = read(w/"database.json"), read(w/"rechecks.json")
    fixture = read(w/"fixtures.json")
    activity = fixture["activity"]
    initial = {k:v for k,v in fixture["initial"].items() if k.startswith(f"{activity}/")}
    records = list(events(w/"app.log"))
    entry_reasons = {e["claim_request_id"]:e["outcome"] for e in records if e["event"]=="claim_entry_outcome"}

    invalid, violations = [], []
    errs = inspect_receipts(rows + rechecks, db)
    if errs:
        violations.append({"receipts":errs})
    sent = [r for r in rows if r["sent"]]
    ids = {r["request_id"] for r in sent if r["kind"] == "claim"}
    try:
        reconcile_business(w, plan, activity, initial, rows, db, rechecks=rechecks)
    except ReconciliationError as exc:
        violations.append(str(exc))
    registered = {i for i,r in db["claims"].items() if r["activity"] == activity and r["accepted_at"] is not None}
    ac, fc = confirmation_times(records, registered)
    accepted = {i:float(t) for i,t in ac.items()}
    finished = {i:float(t) for i,t in fc.items()}
    if registered != accepted.keys() or registered != finished.keys() or any(finished[i]<accepted[i] for i in accepted.keys() & finished.keys()):
        invalid.append("confirmations")
    if registered - ids:
        violations.append({"unexpected_accepted": sorted(registered-ids)})
    if any(entry_reasons.get(r.get("request_id")) != "OVERLOADED" for r in sent
           if r["kind"] == "claim" and r["status"] == 503 and reply_code(r) == "BUSY"):
        invalid.append("busy_attribution")
    bad = [r.get("request_id",r.get("request_no")) for r in sent if
           (r["kind"] == "claim" and not (r["status"] == 202 and r["request_id"] in registered or
             r["status"] == 503 and reply_code(r) == "BUSY" and r["request_id"] not in registered))
           or (r["kind"]=="redeem" and r["status"] != 200)]
    if bad:
        violations.append({"unexpected_first_receipt":bad})
    if len(sent) != len(plan["rows"]):
        invalid.append("dispatch")
    lag = percentile([(r["start_s"]-r["offset"])*1000 for r in sent if r["start_s"]>=case["warmup"]])
    if lag is None or lag > 20:
        invalid.append("dispatch_p99")
    sample_set = [s for s in samples if s["at_s"] >= case["warmup"]]
    marks = [(s["wall_ns"]-s["mono_ns"])/1e6 for s in samples if "wall_ns" in s]
    clock_jump = max((abs(a-b) for a,b in zip(marks,marks[1:])),default=None)
    if clock_jump is None or clock_jump > 10:
        invalid.append("clock")
    if (len(sample_set)<55 or any(s.get(k) is None for s in sample_set for k in
            ("pending","paused","oldest_pending_seconds","sample.age.seconds"))
            or any((s.get("sample.age.seconds") or 0)>5 for s in sample_set)):
        invalid.append("sample")
    probe, proof = read(w/"probe.json"), read(w/"probe-db.json")
    if (not read(w/"drain.json")["drained"] or not read(w/"broker-drain.json")["zero_lag"]
            or probe["submit"]["status"] != 202 or probe.get("redeem",{}).get("status") != 200
            or probe.get("readback",{}).get("status") != 200 or not proof["claim"] or not proof["redemption"]
            or proof["claim"]["status"]!="SUCCEEDED" or proof["claim"]["coupon"]!=proof["redemption"]["coupon"]
            or any(proof["buckets"].values()) or any(proof["violations"].values()) or proof["errors"]):
        violations.append("recovery_probe_or_drain")
    wire = [json.loads(l) for l in (out/"wire.jsonl").read_text().splitlines()]
    dropped = [r for r in wire if r[4]]
    sends = [r for r in records if r["event"]=="claim_message_sent"]
    sent_ok = Counter(("old",r["claim_request_id"]) for r in sends if r["send_result"]=="CONFIRMED")
    if int((w/"broker-reader.exit").read_text()) or (out/"link-errors.jsonl").stat().st_size:
        invalid.append("broker_reader_or_link")
    ends, messages = broker_evidence(w/"broker-messages.tsv",8,ids,t1,sent_ok)
    if sum(ends.values()) != sum(not r[4] for r in wire):
        invalid.append("forwarded_vs_stored")
    unknown = Counter((r["claim_request_id"],r["first"]=="true") for r in sends
                      if r["send_result"]=="CONFIRMATION_UNKNOWN")
    hits = Counter((r[2],r[3]=="first") for r in dropped)
    if not hits or hits-unknown or any(r[4] != (window["start_ns"] <= r[0] < window["end_ns"]) for r in wire):
        invalid.append("fault_delivery")
    source = {r["breaker_id"] for r in records if r["event"]=="grant_breaker_created"}
    states = [r for r in records if r["event"]=="dependency_transition" and r["breaker_id"] in source]
    if len(source)!=1:
        invalid.append("breaker_identity")
    if case["arm"]=="B" and states:
        invalid.append("bypass")
    closed = [r for r in states if r["to"]=="CLOSED" and int(r["mono_ns"]) >= window["end_ns"]]
    opened = [r for r in states if r["to"]=="OPEN"]
    if case["arm"]!="B" and (not opened or not closed):
        violations.append("breaker_cycle_incomplete")
    recovery_ids = {i for i,v in messages.items() if i in finished and {m["origin"] for m in v}=={"retry"}}
    pending = {i for i in accepted if accepted[i] <= t1 and finished.get(i,float("inf")) >= t1}
    pending_start = {i for i in accepted if accepted[i] <= t0 and finished.get(i,float("inf")) >= t0}
    write_detail = {"no_first_broker_and_recovered":sorted(recovery_ids), "pending_at_release":sorted(pending),
                    "snapshot_at_release":read(w/"pending-end.json")["pending"],
                    "hit_ids":sorted({r[2] for r in dropped})}
    if registered - messages.keys():
        invalid.append("registered_without_broker_history")
    ranges = {"formal":(start,end if case["name"][0]!="R" else start+180),
              "before":(start,t0),"fault":(t0,t1),"post30":(t1,min(t1+30,end)),"all":(zero,end)}
    if case["name"][0]=="R":
        ranges["valley"]=(start+180,end)
    if case["name"].startswith("R5"):
        ranges["spike"]=(start+32,start+38)
    groups = {}
    for name,(lo,hi) in ranges.items():
        selected = [r for r in sent if lo<=zero+r["start_s"]<hi]
        result = cohort(selected,accepted,finished,hi,entry_reasons)
        result["planned_claims"] = sum(r["kind"]=="claim" and lo<=zero+r["offset"]<hi for r in plan["rows"])
        result["confirmed_all_in_window"] = sum(lo<=t<hi for t in finished.values())
        result["quality"] = {k: v is None or v<=limit for k,limit in (("entry_p99_ms",150),
                ("accepted_p99_ms",150),("busy_p99_ms",150),("grant_p99_ms",500),("redemption_p99_ms",150))
                for v in [result[k]]}
        result["quality"]["redemption_success"] = result["redemption_ok"] >= .99*result["redemption_sent"]
        groups[name] = result
    rejected = [r for r in records if r["event"]=="grant_send_rejected" and t0 <= float(epoch_seconds(r["line_time"])) < t1]
    decisions = [r for r in records if r["event"]=="admission_decision"]
    times = [(float(epoch_seconds(r["line_time"])),r) for r in decisions]
    def span(paused):
        return sum(max(0,min(end,b)-max(t0,a)) for (a,r),(b,_) in zip(times,times[1:]) if r["paused"]==paused)
    fault_calls = [r for r in sends if window["start_ns"] <= int(r["started_ns"]) < window["end_ns"]]
    first_open = (int(opened[0]["mono_ns"])-window["origin_ns"])/1e9-case["warmup"] if opened else None
    lookup = {r["request_id"]:r for r in sent if r["kind"]=="claim"}
    release = milliseconds([(finished[i]-t1)*1000 for i in pending if i in finished])
    lag_final = max(0,max(finished.values(), default=end)-end)
    schedule = [r for r in records if r["event"]=="claim_retry_scheduled"]
    attempted = [r for r in sends if r["first"]=="false"]
    if Counter(r["claim_request_id"] for r in schedule) != Counter(r["claim_request_id"] for r in attempted):
        invalid.append("postpone_send_pair")
    scans, active = [], None
    for r in records:
        if r["event"] == "claim_retry_scan":
            active = dict(start=float(epoch_seconds(r["line_time"])), attempts=0, confirmed=0, local_rejections=0)
        elif active is not None:
            if r["event"] == "claim_retry_scan_end":
                active["end"] = float(epoch_seconds(r["line_time"]))
                scans.append(active)
                active = None
            elif r["event"] == "claim_message_sent" and r["first"]=="false":
                active["attempts"] += 1
                active["confirmed"] += r["send_result"] == "CONFIRMED"
            elif r["event"] == "grant_send_rejected" and r["first"]=="false":
                active["local_rejections"] += 1
    fault_scans = [s for s in scans if s["start"]<t1 and s["end"]>=t0]
    since_release = [(finished[i]-t1)*1000 for i in recovery_ids & pending]
    def first_time(items):
        return min(items, default=None)
    first_healthy = first_time((r[0]-window["end_ns"])/1e9 for r in wire
                               if r[0]>=window["end_ns"] and not r[4])
    first_success = first_time(float(epoch_seconds(r["line_time"]))-t1 for r in sends
                               if int(r["started_ns"])>=window["end_ns"] and r["send_result"]=="CONFIRMED")
    rate_steps = []
    for i,(t,r) in enumerate(times):
        if i and t0<=t<end and any(r[k]!=times[i-1][1][k] for k in ("tokens_per_second","paused")):
            rate_steps.append({"since_fault_s":t-t0,"rate":int(r["tokens_per_second"]),
                               "paused":r["paused"]=="true","pending":int(r["pending"])})
    periods_after = [r for r in fault_calls if float(epoch_seconds(r["line_time"]))>=t1]
    post30_old = sum(t1<=t<t1+30 for i,t in finished.items() if i in pending)
    return dict(case=case, inputs=meta["logical_sha256"], jar=meta["jar_sha256"], invalid=invalid, violations=violations,
                retry_scans_fault=fault_scans, retry_scan_spacing_ms=milliseconds([
                    (b["start"]-a["start"])*1000 for a,b in zip(scans,scans[1:]) if t0<=b["start"]<t1]),
                retry_scan_runtime_ms=milliseconds([(s["end"]-s["start"])*1000 for s in fault_scans]),
                rescued_release_delays=milliseconds(since_release), post30_resolved_old=post30_old,
                enabled_rate_steps=rate_steps, calls_started_in_fault_finished_after=len(periods_after),
                first_forwarded_after_s=first_healthy, first_confirmed_after_s=first_success,
                timeouts_by_origin=dict(Counter(r[3] for r in dropped)),
                local_rejections_by_origin=dict(Counter("first" if r["first"]=="true" else "retry" for r in rejected)),
                calls_per_1000_accepted=(1000*len(fault_calls)/groups["fault"]["accepted"]
                                         if groups["fault"]["accepted"] else None),
                periods=groups, dispatch_p99_ms=lag, clock_jump_ms=clock_jump, planned=len(rows), sent=len(sent),
                dispatch_omissions=dict(Counter(r.get("omission_reason") for r in rows if not r["sent"])),
                send_calls=len(fault_calls), send_by_result=dict(Counter(r["send_result"] for r in fault_calls)),
                send_by_origin=dict(Counter("first" if r["first"]=="true" else "retry" for r in fault_calls)),
                actual_wire_drops=len(dropped), distinct_timeouts=len(write_detail["hit_ids"]),
                local_denials=len(rejected), local_only_ids=len({r["claim_request_id"] for r in rejected}-{r[2] for r in dropped}),
                queue_full=sum(r["event"]=="grant_first_queue_full" and t0<=float(epoch_seconds(r["line_time"]))<t1 for r in records),
                breaker_transitions=states, first_open_formal_s=first_open,
                targeted_open=(None if not case["name"].startswith(("R4","R5")) or case["arm"]=="B" else
                               first_open is not None and (0<=first_open<34 if case["name"].startswith("R4") else 32<=first_open<38)),
                reopened_to_closed_s=(int(closed[0]["mono_ns"])-window["end_ns"])/1e9 if closed else None,
                backlog_start=len(pending_start), backlog_release=len(pending), drain_release=release,
                peak_pending=max((int(r["pending"]) for _,r in times),default=None),
                oldest_pending_s=max((s["oldest_pending_seconds"] for s in sample_set if s.get("oldest_pending_seconds") is not None),default=None),
                pause_after_fault_s=span("true"), rescued_total=len(recovery_ids), rescued_pending=len(recovery_ids&pending),
                rescued_fault_arrivals=sum(t0<=zero+lookup[i]["start_s"]<t1 for i in recovery_ids),
                last_drain_s=lag_final, drained_in_10s=lag_final<=10,
                business_pass=not violations and lag_final<=10 and all(all(g["quality"].values()) for g in groups.values()),
                confirmed_breaker_probes=[r for r in sends if r["phase"]=="HALF_OPEN"],
                evidence=write_detail)


def compare_delivery_settings(out, cases, directories, outcomes):
    before, after = [case["name"] for case in cases]
    comparison = "retry" if "retry" in cases[0] else "cooldown"
    pair = dict(case=after, against=before, comparison=comparison, eligible=False)
    if before not in outcomes or after not in outcomes:
        return pair
    baseline, tuned = [outcomes[name] for name in (before, after)]
    inputs = [read(out / directories[name] / "inputs.json") for name in (before, after)]
    configs = [meta["config"].copy() for meta in inputs]
    settings_match = True
    for config, case in zip(configs, cases):
        expected = {"breaker-cooldown": case["cooldown"], **case.get("retry", {})}
        for key, value in expected.items():
            if config.pop(f"voucherx.claim.delivery.{key}", None) != value:
                settings_match = False
    pair["eligible"] = (
        settings_match and all(meta["case"] == case for meta, case in zip(inputs, cases))
        and configs[0] == configs[1]
        and all(inputs[0][key] == inputs[1][key] for key in ("commit", "seconds"))
        and baseline["inputs"] == tuned["inputs"] and baseline["jar"] == tuned["jar"]
        and all(not row["invalid"] and not row["violations"] for row in (baseline, tuned))
    )
    if pair["eligible"]:
        pair.update(
            delta_wire_drops=tuned["actual_wire_drops"] - baseline["actual_wire_drops"],
            delta_first_confirmed_s=tuned["first_confirmed_after_s"] - baseline["first_confirmed_after_s"],
            delta_drain_release_s=(tuned["drain_release"]["max_ms"] - baseline["drain_release"]["max_ms"]) / 1000,
            delta_post30_new=(tuned["periods"]["post30"]["cohort_granted_before_end"]
                              - baseline["periods"]["post30"]["cohort_granted_before_end"]),
        )
    return pair


def comparisons(out, cases):
    outcomes = {}
    attempts = read(out/"attempts.json") if (out/"attempts.json").is_file() else []
    selected = {attempt["name"]:attempt["directory"] for attempt in attempts}
    directories = {case["name"]: selected.get(case["name"], case["name"]) for case in cases}
    for case in cases:
        p = out / directories[case["name"]] / "result.json"
        if p.is_file():
            outcomes[case["name"]] = read(p)
    if "cooldown" in cases[0]:
        return {"pairs": [compare_delivery_settings(out, cases, directories, outcomes)]}
    pairs = []
    for case in cases:
        if case["arm"]=="A":
            continue
        a = outcomes.get(case["name"][:-1]+"A")
        other = outcomes.get(case["name"])
        eligible = bool(a and other and not a["invalid"] and not other["invalid"]
                        and a["inputs"]==other["inputs"] and a["jar"]==other["jar"])
        row = {"case":case["name"], "eligible":eligible, "against":"A",
               "comparison":"MQ" if case["arm"]=="B" else "AIMD"}
        if eligible:
            row.update(call_reduction=1-a["send_calls"]/other["send_calls"] if other["send_calls"] else None,
                       delta_pending=a["peak_pending"]-other["peak_pending"],
                       delta_fault_busy=a["periods"]["fault"]["busy"]-other["periods"]["fault"]["busy"],
                       delta_post30_new=a["periods"]["post30"]["cohort_granted_before_end"]-other["periods"]["post30"]["cohort_granted_before_end"])
        pairs.append(row)
    medians = {}
    for kind in ["MQ","AIMD"]:
        randoms = [r for r in pairs if r["eligible"] and r["case"][:2] in ("R1","R2","R3") and r["comparison"]==kind]
        medians[kind] = {k:median([r[k] for r in randoms]) for k in ("delta_pending","delta_fault_busy","delta_post30_new")} if len(randoms)==3 else None
    return {"pairs":pairs,"three_random_medians":medians}
