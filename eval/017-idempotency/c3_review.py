"""复算同账号换号争末张的窗口、返回原号和库存守恒。"""
from collections import Counter, defaultdict
from decimal import Decimal

from a1_review import key, read, state
from c1_review import read_jsonl
from c3 import BUCKETS, NAME, SAMPLES, sample_ids
from b2_review import recovery_passed
from evidence import (ReconciliationError, epoch_seconds, events, inspect_receipts, load_counts, reconcile_business,
                      write_json)
from recovery import broker_evidence


def condition(point, row, *, occupied):
    """核对请求当时的完整 Redis 占用与主库余量。"""
    if not point:
        return False
    rid = row["request_id"]
    binding = f"{row['activity']}:1:{row['user']}"
    expected = dict(stock=1, buckets=BUCKETS, r2_count=0, other_binding="-", user_coupons=0, claimed=0)
    if occupied:
        expected.update(quota=0, owner=rid, holders=1, due=1, status="PENDING", r1_count=1, binding=binding)
    else:
        expected.update(quota=1, owner="-", holders=0, due=0, status="-", r1_count=0, binding="-")
    return all(point[k] == v for k, v in expected.items())


def inspect_target(row, race, final, db, by_id, messages, formal_start, stop):
    rid, r2 = row["request_id"], row["other_id"]
    first, other = race.get("first", {}), race.get("other", {})
    window = race.get("window")
    post_other = race.get("after_other") or {}
    release = by_id[rid]["c1_gate_release"]
    entered = by_id[rid]["c1_gate_enter"]
    released = Decimal(release[0]["epoch_ms"]) / 1000 if len(release) == 1 else None
    sent = "sent_at" in other
    hit = bool(sent and other.get("status") is not None and condition(race.get("before"), row, occupied=False)
               and (first.get("status"), state(first)) == (202, "PENDING") and condition(window, row, occupied=True)
               and len(entered) == 1 and released is not None and release[0]["reason"] == "client"
               and formal_start <= epoch_seconds(first["sent_at"]) <= epoch_seconds(first["reply_at"])
               <= epoch_seconds(window["started_at"]) <= epoch_seconds(window["observed_at"])
               <= epoch_seconds(other["sent_at"]) <= epoch_seconds(other["reply_at"]) <= stop
               and epoch_seconds(other["reply_at"]) < released + Decimal(".001"))
    pointers = other.get("body") if isinstance(other.get("body"), dict) else {}
    lookup = race.get("pending_lookup", {})
    stored = db["claims"].get(rid, {})
    terminal = final.get("snapshot", {})
    debit = by_id[rid]["c1_debit"]
    expect_terminal = dict(quota=0, stock=0, buckets=BUCKETS, status="SUCCEEDED", r1_count=1, r2_count=0, owner="-",
                           holders=0, due=0, binding="-", other_binding="-", claimed=1, user_coupons=1)
    errors = []
    if other.get("status") != 409 or pointers.get("code") != "OTHER_REQUEST_IN_PROGRESS" or pointers.get("existingRequestId") != rid:
        errors.append("wrong_conflict_or_pointer")
    if (lookup.get("status"), state(lookup), race.get("pointed_id")) != (200, "PENDING", rid):
        errors.append("wrong_pending_lookup")
    if not condition(post_other, row, occupied=True) or (window or {}).get("accepted") != post_other.get("accepted"):
        errors.append("hold_changed")
    if not stored.get("coupon") or not all(terminal.get(k) == v for k, v in expect_terminal.items()):
        errors.append("terminal_stock_or_ownership")
    if stored.get("accepted_at") != (window or {}).get("accepted"):
        errors.append("acceptance_changed")
    if r2 in db["claims"] or final.get("other", {}).get("status") != 404:
        errors.append("r2_exists")
    readbacks = [final.get(device, {}) for device in ("device_a", "device_b")]
    if any((r.get("status"), state(r)) != (200, "SUCCEEDED") for r in readbacks):
        errors.append("terminal_readback")
    if len(debit) != 1 or int(debit[0]["coupon"]) != stored.get("coupon"):
        errors.append("single_committed_debit")
    first_accept = [e for e in by_id[rid]["claim_acceptance_confirmed"] if e["first_acceptance"] == "true"]
    sends = [(e["first"], e["send_result"]) for e in by_id[rid]["claim_message_sent"]]
    if (len(first_accept) != 1 or sends != [("true", "CONFIRMED")]
            or [e["origin"] for e in messages.get(rid, [])] != ["first"] or messages.get(r2)
            or by_id[r2]["claim_message_sent"]):
        errors.append("acceptance_or_delivery_count")
    receipts = [row | first] + [row | r | {"method": "GET"} for r in [lookup, *readbacks]]
    receipt_error = inspect_receipts([r for r in receipts if "status" in r], db).get(rid)
    if receipt_error:
        errors.append(receipt_error)
    return dict(request_id=rid, other_id=r2, activity=row["activity"], user=row["user"], sent=sent,
                hit=hit, passed=hit and not errors, errors=errors,
                coupon=stored.get("coupon"), release=release, debit=debit, broker_r1=messages.get(rid, []),
                broker_r2=messages.get(r2, []))


def review(base, *, save=False):
    work = base / NAME
    cases, rows, plan, db, fixture, prefill = (read(work / (name + ".json")) for name in
                                               ("cases", "responses", "plan", "database", "fixtures", "prefill"))
    races = read_jsonl(work / "races.jsonl")
    final = read(work / "target-final.json")
    race_by_id = {r["case"]["request_id"]: r for r in races}
    final_by_id = {r["request_id"]: r for r in final}
    expected = sample_ids()
    r1_ids = [r["request_id"] for r in cases]
    ids = {rid for pair in expected for rid in pair}
    invalid, violations = [], []
    if ([(r["request_id"], r["other_id"]) for r in cases] != expected or
            (base / "targets.txt").read_text().splitlines() != r1_ids or
            len({r["activity"] for r in cases}) != SAMPLES or len({r["user"] for r in cases}) != SAMPLES
            or len(races) != SAMPLES or len(final) != SAMPLES
            or race_by_id.keys() != set(r1_ids) or final_by_id.keys() != set(r1_ids)
            or any(race_by_id[r["request_id"]]["case"] != r for r in cases)):
        invalid.append("case_identity")
    by_id = defaultdict(lambda: defaultdict(list))
    for event in events(work / "app.log"):
        if event.get("claim_request_id") in ids:
            by_id[event["claim_request_id"]][event["event"]].append(event)
    messages = {}
    try:
        ends, messages = broker_evidence(work / "broker-messages.tsv", 8, ids, 0)
        wire = read_jsonl(base / "wire.jsonl")
        target_wire = Counter((r[2], r[3]) for r in wire if r[2] in ids)
        target_broker = Counter((rid, msg["origin"]) for rid, records in messages.items() for msg in records)
        if (int((work / "broker-reader.exit").read_text()) or (base / "link-errors.jsonl").stat().st_size
                or sum(ends.values()) != len(wire) or any(r[-1] for r in wire) or target_wire != target_broker):
            invalid.append("broker_history")
    except (OSError, ValueError) as exc:
        invalid.append(f"broker_history: {exc}")

    load = read(work / "load.json")
    start, stop = (epoch_seconds(load[k]) for k in ("window_start_at", "window_end_at"))
    details = [inspect_target(row, race_by_id.get(row["request_id"], {}), final_by_id.get(row["request_id"], {}),
                              db, by_id, messages, start + 90, stop) for row in cases]
    counts = {field: sum(r[field] for r in details) for field in ("sent", "hit", "passed")}
    if counts["hit"] != SAMPLES:
        invalid.append("target_window_coverage")
    if any(r["errors"] for r in details if r["hit"]):
        violations.append("target_business")

    activity = fixture["activity"]
    hot = {k: v for k, v in fixture["initial"].items() if k.startswith(f"{activity}/")}
    rechecks = read(work / "rechecks.json")
    actual = {key(r): r for r in rows}
    if (len(actual) != len(rows) or actual.keys() != {key(r) for r in plan["rows"]}
            or any(not actual[key(r)]["sent"] or any(actual[key(r)].get(k) != v for k, v in r.items())
                   for r in plan["rows"] if key(r) in actual)):
        invalid.append("background_dispatch")
    prefills = defaultdict(list)
    for reply in prefill:
        prefills[reply["activity"]].append(reply)
    if (prefills.keys() != {r["activity"] for r in cases}
            or any(sorted(r["user"] for r in prs) != list(range(1, BUCKETS))
                   or len({r["request_id"] for r in prs}) != BUCKETS - 1 for prs in prefills.values())
            or any(not r["sent"] or r.get("status") != 202 or state(r) != "PENDING"
                   or db["claims"].get(r["request_id"], {}).get("status") != "SUCCEEDED" for r in prefill)):
        violations.append("prefill_reconciliation")
    check = inspect_receipts(rows + rechecks + prefill, db)
    if check:
        violations.append({"receipt_errors": check})
    accepted, redeemed = set(), 0
    try:
        accepted, _, redeemed = reconcile_business(work, plan, activity, hot, rows, db, rechecks=rechecks)
        if accepted != {rid for rid, claim in db["claims"].items() if claim["activity"] == activity}:
            violations.append("unexpected_background_acceptance")
    except ReconciliationError as exc:
        violations.append(str(exc))
    if any(r.get("status") != (202 if r["kind"] == "claim" else 200) for r in rows if r["sent"]):
        violations.append("background_receipts")
    recovered = read(work / "target-drain.json")["drained"] and recovery_passed(work, db, activity, rows)
    formal = [r for r in rows if r["phase"] == "steady"]
    result = dict(passed=not invalid and not violations and recovered, invalid=invalid, violations=violations,
                  planned=SAMPLES, counts=counts, prefilled=len(prefill), recovered=recovered,
                  background=load_counts([r for r in plan["rows"] if r["phase"] == "steady"], formal),
                  background_issued=len(accepted), background_redeemed=redeemed,
                  background_stock_remaining=sum(db["stock_buckets"].values()))
    if save:
        write_json(work / "target-results.json", details)
        write_json(base / "result.json", result)
    return result
