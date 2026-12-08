"""从 B2 原件复算漏投命中、补发时间、唯一用户券和配对控制条件。"""
from collections import Counter, defaultdict
from decimal import Decimal
import hashlib
import json

from b2 import ARMS, DEFAULTS, TOPIC, GROUP, digest, target_rows
from a1_review import key, latency, read
from evidence import (confirmation_times, epoch_seconds, events, inspect_receipts, load_counts, percentile,
                      reconcile_business, ReconciliationError, reply_code, write_json)
from recovery import broker_evidence
from review import cohort


def lines(path):
    with path.open() as stream:
        return [json.loads(line) for line in stream]


def index_many(rows, field):
    result = defaultdict(list)
    for row in rows:
        result[row[field]].append(row)
    return result


def target_result(arm, row, first, window, actions, attempts, wire, messages, scheduled, history_ok,
                  stored, lookup, accepted, completed):
    rid = row["request_id"]
    fault = arm == "fault"
    skipped = actions == ["true"]
    sources = [m["origin"] for m in messages]
    accepted_db = stored and stored["accepted_at"] is not None
    due = Decimal(window["due"]) if window and window["due"] else None
    registration = Decimal(stored["accepted_at"]) if accepted_db else None
    early = bool(window and due is not None and registration is not None
                 and window["user"] == row["user"] and window["activity"] == row["activity"]
                 and window["status"] == "PENDING" and window["coupons"] == 0
                 and Decimal(window["accepted"]) == registration
                 and registration <= Decimal(window["at"]) < due and due - registration == 5)
    sent = bool(first and first.get("sent"))
    # 命中只取决于已受理、到期前的主库窗口、跳过和无首投证据。补发成功是另一个分子。
    hit = bool(fault and sent and skipped and early and history_ok and "first" not in sources
               and "first" not in wire and all(r["first"] == "false" for r in attempts))
    coupon_ok = bool(accepted_db and stored["status"] == "SUCCEEDED" and stored["coupon"]
                     and stored["coupon_source"] == rid.replace("-", "").upper()
                     and stored["user"] == stored["coupon_user"] == row["user"]
                     and stored["activity"] == stored["coupon_activity"] == row["activity"])
    body = lookup.get("body") if lookup else None
    got_coupon = bool(coupon_ok and lookup and lookup["status"] == 200
                      and lookup.get("method") == "GET" and lookup.get("user") == row["user"]
                      and lookup.get("activity") == row["activity"] and isinstance(body, dict)
                      and body.get("status") == "SUCCEEDED"
                      and not inspect_receipts([lookup], {"claims": {rid: stored}, "violations": {}}))
    errors = []
    if not sent or first.get("status") != 202:
        errors.append("missing_202")
    normal_first = actions == ["false"] and "first" in sources
    if (fault and not hit) or (not fault and not normal_first):
        errors.append("fault_window" if fault else "normal_first")
    if fault and (not scheduled or not sources or set(sources) != {"retry"}):
        errors.append("missing_retry_path")
    if not got_coupon:
        errors.append("missing_or_wrong_coupon")
    timing = {}
    if accepted is None or completed is None or completed < accepted:
        errors.append("commit_confirmations")
    else:
        timing["accepted_to_terminal"] = float((completed - accepted) * 1000)
    if hit and scheduled and "retry" in sources and completed is not None:
        broker_ms = min(m["stored_ms"] for m in messages if m["origin"] == "retry")
        scheduled_at = min(scheduled)
        stages = {"registration_to_due": due - registration, "due_to_schedule": scheduled_at - due,
                  "schedule_to_store": Decimal(broker_ms)/1000 - scheduled_at,
                  "store_to_terminal": completed - Decimal(broker_ms)/1000}
        # 日志行与 Broker 存储时刻精确到毫秒。在同一毫秒内的边界按零计。
        if min(stages.values()) <= Decimal("-.001"):
            errors.append("time_order")
        else:
            timing.update({k: max(0., float(v * 1000)) for k,v in stages.items()})
    return dict(request_id=rid, user=row["user"], activity=row["activity"], window=window,
                scheduled_at=[str(t) for t in scheduled], broker=messages, sent=sent,
                accepted=bool(accepted_db), skipped=skipped, hit=hit, broker_sources=sources,
                retry_stored="retry" in sources, unique_coupon=coupon_ok, read_back=got_coupon,
                recovered=bool(hit and scheduled and "retry" in sources and got_coupon),
                coupon=stored.get("coupon") if stored else None, errors=errors, timing_ms=timing)


def dispatch_checks(plan, rows, samples):
    errors = []
    records = {key(row): row for row in rows}
    if (len(records) != len(rows) or len(records) != len(plan) or any(
            key(r) not in records or not records[key(r)]["sent"]
            or any(records[key(r)].get(k) != v for k, v in r.items()) for r in plan)):
        errors.append("dispatch_or_identity")
    lag = percentile([(r["start_s"]-r["offset"])*1000 for r in rows if r["sent"] and r["phase"] == "steady"])
    if lag is None or lag > 20:
        errors.append("dispatch_p99")
    formal = [s for s in samples if s["at_s"] >= 90]
    marks = [(s["wall_ns"]-s["mono_ns"])/1e6 for s in samples]
    jump = max((abs(a-b) for a,b in zip(marks, marks[1:])), default=None)
    if jump is None or jump > 10:
        errors.append("clock")
    if len(formal) < 55 or any(s.get(k) is None for k in (
            "pending", "paused", "oldest_pending_seconds", "sample.age.seconds") for s in formal
            ) or any(s["sample.age.seconds"] > 5 for s in formal):
        errors.append("sampling")
    return errors, {"dispatch_p99_ms": lag, "max_clock_jump_ms": jump, "formal_samples": len(formal)}


def delivery_events(work, logs, targets, invalid):
    base = work.parent
    actions = index_many([r for r in logs if r["event"] == "b2_first_enqueue"], "claim_request_id")
    if actions.keys() - targets.keys():
        invalid.append("injected_non_target")
    sends = index_many([r for r in logs if r["event"] == "claim_message_sent"], "claim_request_id")
    retries = index_many([r for r in logs if r["event"] == "claim_retry_scheduled"], "claim_request_id")
    attempts = Counter((k, "first" if r["first"] == "true" else "retry") for k, rr in sends.items() for r in rr)
    wire = lines(base / "wire.jsonl")
    wire_counts = Counter((rid, origin) for _,_,rid,origin,_ in wire)
    broker_ok = False
    messages = {}
    try:
        ends, messages = broker_evidence(work / "broker-messages.tsv", 8, set(sends) | set(targets), 0)
        counts = Counter((k,m["origin"]) for k, mm in messages.items() for m in mm)
        broker_ok = (int((work/"broker-reader.exit").read_text()) == 0 and not (base/"link-errors.jsonl").stat().st_size
                     and sum(ends.values()) == len(wire) and counts == wire_counts
                     and not any(r[-1] for r in wire))
    except (ValueError, OSError) as exc:
        invalid.append(str(exc))
    if not broker_ok:
        invalid.append("incomplete_broker_or_wire_history")
    if (attempts != wire_counts or any(r["send_result"] != "CONFIRMED" for rr in sends.values() for r in rr)
            or any(r["event"] in ("grant_first_queue_full", "grant_send_rejected") for r in logs)):
        invalid.append("additional_delivery_fault")
    wire_origins = defaultdict(list)
    for _,_,rid,origin,_ in wire:
        wire_origins[rid].append(origin)
    return actions, sends, retries, messages, wire_origins, broker_ok


def recovery_passed(work, db, activity, rows):
    probe, proof = read(work/"probe.json"), read(work/"probe-db.json")
    claim, redemption = probe["claim"], probe.get("redemption", {})
    if (not proof["claim"] or not proof["redemption"] or not redemption or not probe["polls"]
            or not probe.get("redeem") or not probe.get("readback")):
        return False
    stored = {"claims": {claim["request_id"]: proof["claim"]},
              "redemptions": {redemption["request_no"]: proof["redemption"]}, "violations": proof["violations"]}
    receipts = [claim | probe["submit"], claim | probe["polls"][-1] | {"method":"GET"},
                redemption | probe["redeem"], redemption | probe["readback"] | {"method":"GET"}]
    return (read(work/"drain.json")["drained"] and read(work/"broker-drain.json")["zero_lag"]
            and [r["status"] for r in receipts] == [202,200,200,200]
            and isinstance(receipts[1]["body"], dict) and receipts[1]["body"].get("status") == "SUCCEEDED"
            and claim["activity"] != activity and claim["request_id"] not in db["claims"]
            and claim["user"] not in {r["user"] for r in rows if r["kind"] == "claim"}
            and proof["buckets"] and not any(proof["buckets"].values())
            and proof["claim"]["coupon"] == proof["redemption"]["coupon"]
            and not inspect_receipts(receipts, stored))


def review_arm(base, save):
    work, arm = base / "b2", base.name
    run_plan = read(work / "plan.json")
    rows = read(work / "responses.json")
    targets = target_rows(run_plan["rows"])
    manifest = (base / "targets.txt").read_text().splitlines()
    db = read(work / "database.json")
    fixture = read(work / "fixtures.json")
    activity = fixture["activity"]
    invalid, driver = dispatch_checks(run_plan["rows"], rows, read(work / "admission.json"))
    violations = []
    if manifest != list(targets) or len(targets) != 600:
        invalid.append("manifest")
    hot = {k:v for k,v in fixture["initial"].items() if k.startswith(f"{activity}/")}
    registered = {k for k,v in db["claims"].items() if v["activity"] == activity and v["accepted_at"] is not None}
    receipts = read(work / "rechecks.json")
    lookups = lines(work / "target-get.jsonl")
    by_id = {key(r):r for r in rows}
    if Counter(key(r) for r in lookups) != Counter(targets.keys()):
        invalid.append("target_get_coverage")
    problems = inspect_receipts(rows + receipts + lookups, db)
    if problems:
        violations.append({"receipts": problems})
    try:
        accepted, _, _ = reconcile_business(work, run_plan, activity, hot, rows, db, rechecks=receipts)
        if registered != accepted:
            violations.append({"unexpected_accepted": sorted(registered - accepted)})
    except ReconciliationError as exc:
        violations.append(str(exc))

    logs = list(events(work / "app.log"))
    ready = [r for r in logs if r["event"] == "b2_probe_ready"]
    if len(ready) != 1 or ready[0].get("arm") != arm or ready[0].get("targets") != str(len(targets)):
        invalid.append("probe_identity_or_restart")
    reasons = {r["claim_request_id"]:r["outcome"] for r in logs if r["event"] == "claim_entry_outcome"}
    bad = [key(r) for r in rows if r["sent"] and not (
        r["kind"] == "redeem" and r["status"] == 200 or r["kind"] == "claim" and (
            r["status"] == 202 and key(r) in registered or r["status"] == 503 and reply_code(r) == "BUSY"
            and key(r) not in registered and reasons.get(key(r)) == "OVERLOADED"))]
    if bad:
        violations.append({"unexpected_receipts": bad})
    ac, fc = confirmation_times(logs, registered)
    if ac.keys() != registered or fc.keys() != registered or any(fc[k] < ac[k] for k in ac.keys() & fc.keys()):
        invalid.append("confirmation_coverage")
    actions, sends, retries, messages, wire_origins, broker_ok = delivery_events(work, logs, targets, invalid)
    if (work / "window-error.json").exists():
        invalid.append({"window_sampler": read(work / "window-error.json")})
    window_file = work / "windows.jsonl"
    windows = lines(window_file) if window_file.exists() else []
    snapshots = {r["id"]:r for r in windows}
    if len(windows) != len(snapshots) or snapshots.keys() - targets.keys():
        invalid.append("window_identity")
    get = {key(r):r for r in lookups}
    details = {k: target_result(arm, r, by_id.get(k), snapshots.get(k),
                  [e["skipped"] for e in actions.get(k, [])], sends.get(k, []), wire_origins[k],
                  messages.get(k, []), [epoch_seconds(e["line_time"]) for e in retries.get(k, [])],
                  broker_ok, db["claims"].get(k), get.get(k), ac.get(k), fc.get(k)) for k,r in targets.items()}
    incomplete = [k for k,r in details.items() if r["errors"]]
    if incomplete:
        invalid.append({"target_evidence_or_quota": incomplete})
    wrong_outcome = [k for k,r in details.items() if r["accepted"] and not r["read_back"]]
    if wrong_outcome:
        violations.append({"accepted_without_matching_get": wrong_outcome})
    if save:
        write_json(work / "target-results.json", details)
    counts = {field:sum(r[field] for r in details.values()) for field in
              ("sent","accepted","skipped","hit","retry_stored","unique_coupon","read_back","recovered")}
    measured_targets = [r for r in details.values() if arm == "control" or r["hit"]]
    times = {stage:latency([r["timing_ms"][stage] for r in measured_targets if stage in r["timing_ms"]])
             for stage in ("accepted_to_terminal","registration_to_due","due_to_schedule",
                           "schedule_to_store","store_to_terminal")}
    if not fixture["checks"]["passed"] or not recovery_passed(work, db, activity, rows):
        violations.append("recovery_probe_or_drain")
    stop = float(epoch_seconds(read(work/"load.json")["window_end_at"]))
    end = {k:float(v) for k,v in fc.items()}
    starts = {k:float(v) for k,v in ac.items()}
    formal = [r for r in rows if r["phase"] == "steady"]
    groups = {}
    for name, selected in (("formal", formal), ("background", [r for r in formal if key(r) not in targets])):
        g = cohort([r for r in selected if r["sent"]], starts, end, stop, reasons)
        g["load"] = load_counts([r for r in run_plan["rows"] if r["phase"] == "steady"
                                and (name == "formal" or key(r) not in targets)], selected)
        g["rescheduled_ids"] = sum(key(r) in retries for r in selected if r["kind"] == "claim")
        groups[name] = g
    last_target = max((end[k] for k in targets if k in end), default=None)
    g = groups["formal"]
    drain = max(0, max(end.values(), default=stop) - stop)
    quality = {k:g[k] is None or g[k] <= limit for k,limit in (
        ("entry_p99_ms",150), ("accepted_p99_ms",150), ("busy_p99_ms",150),
        ("grant_p99_ms",500), ("redemption_p99_ms",150))}
    quality.update(redemption_success=g["redemption_ok"] >= .99*g["redemption_sent"], drain=drain <= 10)
    config = read(work/"app-config.json")
    meta = read(base/"input.json")
    logical = [{**r,"activity":1} if r["kind"] == "claim" else r for r in run_plan["rows"]]
    calculated = hashlib.sha256(json.dumps(logical,sort_keys=True,separators=(",",":")).encode()).hexdigest()
    if (meta["arm"] != arm or config["app"].get("voucherx.eval.b2-arm") != arm
            or calculated != meta["logical_sha256"] or calculated != run_plan["logical_sha256"]
            or calculated != config["logical_sha256"] or meta["manifest"] != digest(base/"targets.txt")
            or any(config["effective_app"].get(k,{}).get("value") != v for k,v in DEFAULTS.items())
            or config["app"].get("voucherx.claim.delivery.topic") != TOPIC
            or config["app"].get("voucherx.claim.delivery.consumer-group") != GROUP
            or g["load"]["planned"] != {"claim":21000,"redeem":1200}):
        invalid.append("frozen_inputs")
    return dict(passed=not invalid and not violations, invalid=invalid, violations=violations, input=meta,
                driver=driver, planned=len(targets), counts=counts, timing_ms=times, groups=groups,
                last_target_after_stop_s=max(0, last_target-stop) if last_target is not None else None,
                last_drain_s=drain, quality=quality, business_pass=not invalid and not violations and all(quality.values()))


def pair(out, *, save=False):
    arms = {arm:review_arm(out/arm, save) for arm in ARMS if (out/arm/"b2/broker-reader.exit").exists()}
    frozen = read(out / "plan.json")
    paired = len(arms) == 2
    configs = []
    for arm in arms:
        config = read(out/arm/"b2/app-config.json")
        meta = arms[arm]["input"]
        paired &= meta["jar"] == frozen["jar"] and meta["logical_sha256"] == frozen["logical_sha256"]
        actual = config["app"].copy()
        for k in ("voucherx.eval.b2-arm","voucherx.eval.b2-manifest","server.port","management.server.port",
                  "voucherx.claim.redis.uri","spring.datasource.url","voucherx.claim.delivery.nameserver"):
            actual.pop(k)
        configs.append([actual,config["effective_app"],config["fixtures"],config["run_environment"],config["load"],
                        meta["manifest"]])
    paired = bool(paired and configs[0] == configs[1])
    result = dict(arms=arms, paired_inputs=paired, passed=paired and all(a["passed"] for a in arms.values()))
    if result["passed"]:
        result["extra_target_latency_ms"] = {k: arms["fault"]["timing_ms"]["accepted_to_terminal"][k]
                                             - arms["control"]["timing_ms"]["accepted_to_terminal"][k]
                                             for k in ("p50_ms","p99_ms","max_ms")}
    if save:
        write_json(out / "pair.json", result)
    return result
