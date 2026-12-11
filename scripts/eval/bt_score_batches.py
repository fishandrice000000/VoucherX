"""逐批证据规则。所有窗口均为左闭右开；服务端提交量和按起发时刻选择的原号各自计算。"""

import re
from datetime import datetime
from collections import Counter, defaultdict

from bt_plan import arrivals, frozen
from bt_score import MS, NS, accepted_original, body, db_ns, delta_ms, distribution, first, group, in_window, lane as action_lane


def check_arrivals(s):
    actual = {r["actionId"]: r for r in s.plan}
    expected = set()
    for row in arrivals(s.trial):
        aid = row["actionId"]
        expected.add(aid)
        observed = actual.get(aid, {})
        if any(v != observed.get(k) for k, v in row.items()):
            s.problem("frozen-row-differs", aid)
    for aid in sorted(actual.keys() - expected):
        s.problem("extra-frozen-row", aid)


def read_broker(s):
    by_id = defaultdict(list)
    offsets = defaultdict(list)
    for msg in s.rows("broker.jsonl"):
        offsets[msg["queue"]].append(msg["offset"])
        by_id[str(msg["id"])].append(msg)
    queues = s.file("broker-queues.json", [])
    if len(queues) != 8 or {r["q"] for r in queues} != set(range(8)):
        s.problem("incomplete-broker-queue-set")
    for q in queues:
        n = q["q"]
        if q["begin"] != 0 or q["read"] != q["end"] or sorted(offsets[n]) != list(range(q["end"])):
            s.problem("broker-offset-gap", n)
    return by_id


def broker_deliveries(s, broker, kind, business_id, origin):
    """将应用侧消息 ID 通过队列位点和 Broker 存入时刻连到独立拉取的原件。"""
    positions = {
        (m["queue"], m["offset"], m["storeMs"])
        for m in broker.get(str(business_id), ())
        if m["kind"] == kind and m["origin"] == origin
    }
    return {
        e["msgId"]: e
        for e in s.event["broker_store"]
        if e["kind"] == kind
        and e["delivery"] == origin
        and str(e["businessId"]) == str(business_id)
        and (e["queueId"], e["queueOffset"], e["brokerMs"]) in positions
    }


def overlap(events, prefix, ids):
    starts, ends = (events[prefix + k] for k in ("_start", "_end"))
    return (
        len(starts) == len(ends) == len(ids) == 8
        and {r["actionId"] for r in starts} == {r["actionId"] for r in ends} == ids
        and max(r["monoNs"] for r in starts) < min(r["monoNs"] for r in ends)
    )


def acceptance_time(s, row):
    return row.get("mqAcceptedNs") if getattr(s, "order_outcomes", False) else row["acceptedCommitNs"]


def target_tests(s, stages):
    batch = s.batch
    order_outcomes = getattr(s, "order_outcomes", False)
    broker = read_broker(s) if batch != "bt-005" else {}
    witness = group(s.rows("client/witness.jsonl"), "requestId")
    outgoing = (
        group((e for e in s.rows("proxy.jsonl") if e["event"] == "wire" and e["kind"] == "mq-lock"), "id")
        if batch == "bt-006"
        else {}
    )
    smoke = s.trial["kind"] == "smoke"
    expected = 1 if smoke else 600
    if len(s.targets) != expected:
        s.problem("target-roster-size", len(s.targets), expected)
    passed = Counter()
    durations = defaultdict(list)
    for rid in sorted(s.targets):
        ev, stage = s.event_by_request[rid], stages[rid]
        calls = s.call_by_request[rid]
        first_posts = [c for c in calls if c["action"] == "purchase"]
        original = first_posts[0] if len(first_posts) == 1 else {}
        witness_rows = witness[rid]
        pending = [
            r
            for r in witness_rows
            if ((db := r.get("db", {})).get("outcomes") == 0 if order_outcomes
                else db.get("requests") == 1 and db.get("status") == "PENDING")
            and db.get("orders") == db.get("tickets") == 0
        ]
        lock = stage["lockCommitNs"]
        accepted = acceptance_time(s, stage)
        msgs = [m for m in broker.get(rid, ()) if m["kind"] == "LOCK_ORDER"]
        first_messages = [m for m in msgs if m["origin"] == "first"]
        retries = [m for m in msgs if m["origin"] == "retry"]
        if batch != "bt-005" and original.get("status") != 202:
            s.problem("target-first-not-202", rid)
        if len(ev["lock_committed"]) != 1 or not stage["orderId"]:
            s.problem("target-lock-debit-count", rid, len(ev["lock_committed"]), business=True)
        debits = [e for e in ev["bucket_update"] if e.get("affected")]
        if len(debits) != 1 or debits[0]["bucket"] != stage["sourceBucket"] or debits[0]["affected"] != 1:
            s.problem("target-original-bucket-update", rid, len(debits))
        if len(ev["accepted"]) != 1 and not (order_outcomes and batch == "bt-005" and not ev["accepted"]):
            s.problem("target-acceptance-count", rid, len(ev["accepted"]))
        if batch == "bt-001":
            repeats = [x for x in calls if action_lane(x) == "repeat"]
            ids = {x["actionId"] for x in repeats}
            if not (
                len(repeats) == 8
                and original.get("returnedNs") is not None
                and all(
                    x.get("sentNs") is not None
                    and x["sentNs"] >= original["returnedNs"]
                    and x["status"] == 202
                    and body(x).get("status") == "PENDING"
                    and body(x).get("requestId") == rid
                    and body(x).get("order") is None
                    for x in repeats
                )
            ):
                s.problem("repeat-receipts", rid)
            elif len(pending) and any(
                original["returnedNs"] <= w["observedNs"] <= min(x["sentNs"] for x in repeats)
                for w in pending
            ):
                passed["independentPending"] += 1
            else:
                s.problem("pending-before-repeat", rid)
            for prefix in ("repeat_entry", "repeat_processing"):
                if overlap(ev, prefix, ids):
                    passed[prefix] += 1
                else:
                    s.problem("no-eight-way-overlap", rid, prefix)
            release = first(ev["lock_released"], "atNs")
            last_repeat = max(
                (x["returnedNs"] for x in repeats if x.get("returnedNs") is not None), default=None
            )
            if (
                not ev["lock_wait"]
                or ev["lock_wait_timeout"]
                or release is None
                or last_repeat is None
                or (s.clock_ok and release < last_repeat)
                or not lock
                or lock < release
                or not ev["lock_tx_start"]
                or any(tx["atNs"] < release for tx in ev["lock_tx_start"])
            ):
                s.problem("gate-release-missing-or-early", rid)
            if (not order_outcomes and len(ev["first_queued"]) != 1) or len(first_messages) != 1:
                s.problem("target-first-enqueue-count", rid, len(first_messages))
            durations["releaseToLockMs"].append(delta_ms(lock, release))
            if not (
                stage["paidNs"]
                and stage["ticketId"]
                and stage["seenTicketNs"]
                and len([c for c in calls if c["action"] == "pay"]) == 1
            ):
                s.problem("target-unfulfilled", rid, business=True)
            else:
                passed["fulfilled"] += 1
        elif batch == "bt-005":
            if len(ev["reservation_reply_lost"]) != 1 or body(original).get("code") != "OUTCOME_UNKNOWN":
                s.problem("reservation-fault-unhit", rid)
            before = [
                w
                for w in witness_rows
                if w.get("db", {}).get("outcomes" if order_outcomes else "requests") == 0
                and w["db"].get("orders") == w["db"].get("tickets") == 0
                and w.get("redis")
            ]
            if not before:
                s.problem("pre-inspection-witness-missing", rid)
            else:
                w = before[0]
                rr = w["redis"]
                orig = s.new_plan[rid]
                req = (s.decisions if order_outcomes else s.requests).get(rid, {})
                active = f"{req.get('session_id')}:{rr.get('version')}:{orig['accountId']}"
                if (
                    rr.get("owner") != rid
                    or rr.get("active") != active
                    or rr.get("quota") is None
                    or not rr.get("dueMs")
                    or not rr.get("originalArrival")
                    or (s.clock_ok and w["observedNs"] >= int(float(rr["dueMs"])) * MS)
                ):
                    s.problem("reservation-before-inspection-unproven", rid)
                got = [
                    c
                    for c in calls
                    if c["action"] == "fault-get"
                    and c["status"] == 404
                    and body(c).get("code") == "PURCHASE_NOT_FOUND"
                ]
                if not got or (accepted and s.clock_ok and got[0]["returnedNs"] >= accepted):
                    s.problem("pre-acceptance-get-not-witnessed", rid)
                hit = ev["reservation_reply_lost"][0] if ev["reservation_reply_lost"] else {}
                settled = first(ev["reservation_settled"], "redisMs")
                if settled is None or not hit:
                    s.problem("redis-settle-time-missing", rid)
                else:
                    durations["redisReservedToSettleMs"].append(settled - hit["redisMs"])
                    durations["redisDueToSettleMs"].append(settled - hit["dueMs"])
                    if (
                        hit["quotaBefore"] - hit["quotaAfter"] != 1
                        or int(rr["dueMs"] or -1) != hit["dueMs"]
                        or hit["userId"] != orig["accountId"]
                        or hit["sessionId"] != req.get("session_id")
                        or int(rr["version"]) != req.get("reservation_version")
                    ):
                        s.problem("redis-debit-or-attribution-mismatch", rid)
                    original = rr.get("originalArrival")
                    if original and len(original) == 26 and original.isdigit():
                        # 平台 Lua 使用 Instant.MIN 偏移的 17 位秒数与九位纳秒。
                        redis_arrival = (int(original[:17]) - 31557014167219200) * NS + int(original[17:])
                        if redis_arrival != db_ns(req.get("arrived_at")):
                            s.problem("recovered-arrival-changed", rid, business=True)
                    else:
                        s.problem("redis-arrival-missing", rid)
                if rr.get("dueMs") and s.clock_ok:
                    due = int(float(rr["dueMs"])) * MS
                    durations["inspectionDueToAcceptanceMs"].append(delta_ms(accepted, due))
                    durations["inspectionDueToLockMs"].append(delta_ms(lock, due))
            for c in calls:
                if action_lane(c) in ("pay", "payment", "repeat", "restore-pay"):
                    s.problem("offline-target-retried-or-paid", rid, c["action"], business=True)
            expected_status = "AWAITING_PAYMENT" if smoke else "CLOSED"
            if (
                stage["paidNs"]
                or stage["ticketId"]
                or stage["orderStatus"] != expected_status
                or stage["seenLockNs"] is None
            ):
                s.problem("offline-order-recovery", rid, stage["orderStatus"], expected_status, business=True)
            elif not smoke and (
                not stage["returnedNs"]
                or not any(
                    c["action"] == "closed-get"
                    and body(c).get("progress") == "CLOSED"
                    and body(c).get("requestId") == rid
                    for c in calls
                )
            ):
                s.problem("offline-order-missing-return-receipt", rid, business=True)
            else:
                passed["observedUnpaid" if smoke else "closedUnpaid"] += 1
            durations["lockToDeadlineMs"].append(delta_ms(stage["deadlineNs"], stage["dbLockedNs"]))
            durations["deadlineToReturnMs"].append(delta_ms(stage["returnedNs"], stage["deadlineNs"]))
        else:
            attempts = Counter(e.get("origin") for e in outgoing.get(rid, []))
            if s.trial["arm"] == "skip":
                if attempts["first"] or not attempts["retry"]:
                    s.problem("skipped-first-frame-or-missing-retry", rid, dict(attempts))
                hit = [e for e in ev["first_skipped"] if e.get("kind") == "LOCK_ORDER"]
                due = next(
                    (db_ns(w["db"]["nextRetryAt"]) for w in pending if w["db"].get("nextRetryAt")), None
                )
                if (
                    len(hit) != 1
                    or first_messages
                    or ev["first_queued"]
                    or not retries
                    or not ev["retry_scheduled"]
                    or not due
                    or not any(w["observedNs"] < due for w in pending)
                    or not stage["seenLockNs"]
                ):
                    s.problem("first-send-skip-unproven", rid)
                else:
                    # 同一 JVM 的消费探针须与独立读取的 Broker 位点吻合，再早于锁票提交。
                    matching = broker_deliveries(s, broker, "LOCK_ORDER", rid, "retry")
                    handlers = [
                        e
                        for e in s.event_by_request[rid]["message_applied"]
                        if e.get("delivery") == "retry"
                        and e.get("msgId") in matching
                        and matching[e["msgId"]]["atNs"] <= (lock or 0) <= e["atNs"]
                    ]
                    if not handlers:
                        s.problem("missing-retry-broker-to-lock-proof", rid)
                    passed["brokerRecovered"] += int(bool(handlers))
                    enqueued = first(ev["retry_scheduled"], "atNs")
                    store = first(retries, "storeMs") * MS
                    if s.clock_ok:
                        clock = s.extra["clock"]["databaseBoundsMs"]["platform"]
                        # due 是数据库时间。最早可能的本机到期为 due 减去数据库时钟正偏差；
                        # Broker 存入以毫秒截断，因此跨界比较保留一个完整毫秒的不确定度。
                        high = clock.get("highMs", 0)
                        if (
                            enqueued < due - max(0, high) * MS
                            or store + MS <= enqueued
                            or (lock and lock < store)
                        ):
                            s.problem("retry-before-due-or-broker-order", rid)
                    for k, interval in (
                        ("acceptToDueMs", (due, accepted)),
                        ("dueToRetryMs", (enqueued, due)),
                        ("retryToStoreMs", (store, enqueued)),
                        ("storeToLockMs", (lock, store)),
                    ):
                        durations[k].append(delta_ms(*interval) if s.clock_ok else None)
            elif (
                len(first_messages) != 1
                or ev["first_skipped"]
                or (not order_outcomes and not ev["first_queued"])
                or attempts["first"] != 1
            ):
                s.problem("normal-first-send-unproven", rid)
            else:
                passed["firstStored"] += 1
        durations["acceptedToLockMs"].append(delta_ms(lock, accepted))
        durations["sentToFirstSeenMs"].append(delta_ms(stage["seenLockNs"], stage["sentNs"]))
    fault_event = {"bt-001": "lock_wait", "bt-005": "reservation_reply_lost", "bt-006": "first_skipped"}[
        batch
    ]
    for e in s.event[fault_event]:
        rid = str(e.get("requestId", e.get("businessId")))
        if rid not in s.targets:
            s.problem("fault-outside-roster", rid)
    s.extra["targets"] = {
        "planned": len(s.targets),
        "proofCounts": dict(passed),
        "durationMs": {k: distribution(v) for k, v in durations.items()},
    }
    if batch == "bt-006":
        s.extra["lockDelayByGroupMs"] = {
            name: distribution(
                delta_ms(r["lockCommitNs"], acceptance_time(s, r)) for rid, r in stages.items() if rid in keys
            )
            for name, keys in (
                ("targets", s.targets),
                ("ordinary", {c["requestId"] for c in s.purchases} - s.targets),
                ("formal", {c["requestId"] for c in s.purchases}),
            )
        }


def lock_window(s, stages, start, end):
    if not s.clock_ok or end <= start:
        return None
    commits = {
        rid: r for rid, r in stages.items() if rid in s.new_plan and in_window(r["lockCommitNs"], start, end)
    }
    arrivals_in = {
        rid: r
        for rid, r in stages.items()
        if in_window(r["sentNs"], start, end) and accepted_original(r)
    }
    user = {
        key: distribution(
            delta_ms(r["seenLockNs"], r["sentNs"])
            for r in arrivals_in.values()
            if r["requestStatus"] in states
        )
        for key, states in (("success", ("SUCCEEDED",)), ("failure", ("FAILED", "CLOSED")))
    }
    return {
        "beginNs": start,
        "endNs": end,
        "commitCount": len(commits),
        "tps": len(commits) * NS / (end - start),
        "earlierStartsCommittedInWindow": sorted(
            rid for rid, r in commits.items() if r["sentNs"] and r["sentNs"] < start
        ),
        "acceptedStarts": len(arrivals_in),
        "visibleLockMs": user,
        "acceptedToLockMs": distribution(
            delta_ms(r["lockCommitNs"] or r["dbDecidedNs"], acceptance_time(s, r))
            for r in arrivals_in.values()
        ),
        "unknown": sorted(rid for rid, r in arrivals_in.items() if not r["seenLockNs"]),
        "startsDecidedLater": sorted(
            rid for rid, r in arrivals_in.items() if (r["lockCommitNs"] or r["dbDecidedNs"] or 0) >= end
        ),
        "lockTxnMs": distribution(r["lockTxnMs"] for r in commits.values()),
    }


def random_workload(s, rows):
    windows = {"formal": lock_window(s, rows, s.begin, s.end)}
    fault = s.trial["fault"]
    if s.batch == "bt-002":
        start = s.begin + NS * fault["start"]
        end = start + NS * fault["duration"]
        if s.trial["condition"] == "degraded":
            pacing = s.file("client/pacing.json", {})
            s.extra["pacing"] = pacing
            if (
                pacing.get("rate") != 150
                or not pacing.get("enabledMs")
                or not pacing.get("releasedMs")
                or pacing["releasedMs"] <= pacing["enabledMs"]
                or not pacing.get("permits")
            ):
                s.problem("lock-pacing-fault-unhit")
            else:
                start, end = pacing["enabledMs"] * MS, pacing["releasedMs"] * MS
        if s.trial["condition"] == "degraded" and pacing.get("rate") == 150 and pacing.get("releasedMs"):
            if (
                pacing.get("startMs") != s.begin // MS + fault["start"] * 1000
                or pacing.get("endMs") != s.begin // MS + (fault["start"] + fault["duration"]) * 1000
            ):
                s.problem("pacing-outside-selected-window")
        for k, a, b in (
            ("before", s.begin, start),
            ("restricted", start, end),
            ("after", end, s.end),
            ("valley", s.end, s.stop),
        ):
            windows[k] = lock_window(s, rows, a, b)
            if windows[k] is not None:
                entrants = [
                    r for r in s.calls if r["action"] == "purchase" and in_window(r.get("sentNs"), a, b)
                ]
                busy = [r for r in entrants if body(r).get("code") == "BUSY"]
                meters = [
                    m
                    for m in s.extra.get("windowSamples", {}).get("admission", [])
                    if in_window(m["ns"], a, b)
                ]
                windows[k].update(
                    sent=len(entrants),
                    busy=len(busy),
                    busyRate=len(busy) / len(entrants) if entrants else None,
                    actualAdmissionRate=distribution(m.get("bethere.admission.rate") for m in meters),
                    pendingPeak=max(
                        (m["bethere.admission.pending"] for m in meters if "bethere.admission.pending" in m),
                        default=None,
                    ),
                    oldestPendingSeconds=max(
                        (
                            m["bethere.purchase.pending.oldest.seconds"]
                            for m in meters
                            if "bethere.purchase.pending.oldest.seconds" in m
                        ),
                        default=None,
                    ),
                )
        old = {
            k: r
            for k, r in rows.items()
            if (at := acceptance_time(s, r)) and at < end
            and (r["lockCommitNs"] or r["dbDecidedNs"] or float("inf")) >= end
        }
        s.extra["pendingAtRelease"] = (
            {
                "ids": sorted(old),
                "lastDecisionMs": max(
                    (
                        delta_ms(r["lockCommitNs"] or r["dbDecidedNs"], end)
                        for r in old.values()
                        if r["lockCommitNs"] or r["dbDecidedNs"]
                    ),
                    default=None,
                ),
            }
            if s.clock_ok
            else None
        )
    else:
        for segment in frozen(s.trial["seed"])["segments"]:
            if segment["band"] in ("busy", "spike"):
                start = s.begin + segment["start_seconds"] * NS
                windows[f"{segment['band']}-{segment['start_seconds']}"] = lock_window(
                    s, rows, start, start + segment["seconds"] * NS
                )
        originals = s.decisions if getattr(s, "order_outcomes", False) else s.requests
        sid = next((originals[r]["session_id"] for r in s.new_plan if r in originals), None)
        published = next((r for r in s.platform["sessions"] if r["id"] == sid), {})
        buckets = [r for r in s.platform["buckets"] if r["session_id"] == sid]
        if len(buckets) != s.trial["fixtures"]["buckets"] or published.get("bucket_count") != len(buckets):
            s.problem("published-bucket-count", sid, len(buckets))
        if published.get("defaulted_buckets") != int(s.trial["fixtures"]["omitBuckets"]):
            s.problem("published-bucket-defaulting", sid, published.get("defaulted_buckets"))
        s.extra["publishedBucketCount"] = len(buckets)
        for k, w in windows.items():
            if w:
                observed = [
                    x
                    for x in s.extra.get("windowSamples", {}).get("bucketLocks", [])
                    if in_window(x["ns"], w["beginNs"], w["endNs"])
                ]
                updates = [
                    e for e in s.event["bucket_update"] if in_window(e["atNs"], w["beginNs"], w["endNs"])
                ]
                w["bucketUpdateMs"] = distribution(e.get("elapsedNs", 0) / MS for e in updates)
                w["affectedBucketUpdates"] = sum(e.get("affected", 0) for e in updates)
                if not updates and w["commitCount"]:
                    s.problem("no-bucket-update-samples", k)
                w["lockWaitSamples"] = {
                    "samples": len(observed),
                    "sawWait": sum(x["waits"] > 0 for x in observed),
                    "rows": sum(x["waits"] for x in observed),
                }
    s.extra["windows"] = windows
    s.extra["entryReasons"] = dict(Counter(body(r).get("code", str(r["status"])) for r in s.purchases))
    if windows.get("formal"):
        windows["formal"]["busyRate"] = (
            sum(body(r).get("code") == "BUSY" for r in s.purchases) / len(s.purchases)
            if s.purchases
            else None
        )
    s.extra["protectionReasons"] = dict(
        Counter(e["reason"] for e in s.event["reserve_overload"] if in_window(e["atNs"], s.begin, s.end))
    )
    check_first_payments(s, rows)


def check_first_payments(s, rows):
    for rid in s.new_plan:
        polls = [
            c for c in s.call_by_request[rid] if c["method"] == "GET" and body(c).get("requestId") == rid
        ]
        pending = [c for c in polls if body(c).get("progress") == "AWAITING_PAYMENT"]
        pays = [c for c in s.call_by_request[rid] if c["action"] == "pay"]
        if len(pays) != int(bool(pending)) or (
            pays and (pays[0].get("sentNs") is None or pays[0]["sentNs"] < first(pending, "returnedNs"))
        ):
            s.problem("pay-on-first-visible-order", rid, len(pays))
        if pays and rows[rid]["paidNs"] is None:
            s.problem("scheduled-payment-unsuccessful", rid, business=True)


def sql_reads(s):
    from bt_score_directed import calibration

    calibration(s, s.file("client/read-calibration.json", []))
    formal = {r["requestId"] for r in s.purchases}
    action_ids = {r["actionId"] for r in s.purchases}
    front_reads = [
        e
        for e in s.event["entry_sql"]
        if e.get("actionId") in action_ids and e.get("requestId") in formal and e.get("statement") != "detail"
    ]
    count = Counter(e["reason"] for e in front_reads)
    leaks = [
        r["actionId"]
        for r in s.calls
        if r["action"] != "purchase" and in_window(r.get("sentNs"), s.begin, s.end)
    ]
    if leaks:
        s.problem("non-purchase-in-read-window", *leaks)
    denom = len(s.purchases)
    s.extra["sqlReads"] = {
        reason: {
            "count": count[reason],
            "sent": denom,
            "per10000": 10000 * count[reason] / denom if denom else None,
        }
        for reason in ("session", "request", "account")
    }
    branch = {e["requestId"]: e for e in s.event["entry_index"] if e.get("requestId") in formal}
    s.extra["hotRoute"] = {
        "denominator": denom,
        "observed": len(branch),
        "hotHits": sum(e.get("hot") is True for e in branch.values()),
        "trustedNegatives": sum(e.get("maybe") is False for e in branch.values()),
    }
    if s.trial["arm"] == "protected" and not branch:
        s.problem("hot-route-probe-missing")
    by_r = group(front_reads, "requestId")
    overloaded = {e["requestId"]: e["reason"] for e in s.event["reserve_overload"]}
    reasons = defaultdict(Counter)
    times = defaultdict(list)
    for c in s.purchases:
        r = c["requestId"]
        outcome = overloaded.get(r, body(c).get("code", str(c["status"])))
        k = (str(branch.get(r, {}).get("hot")), str(branch.get(r, {}).get("maybe")), outcome)
        reasons["/".join(k)]["posts"] += 1
        for q in by_r.get(r, ()):
            if q["statement"] != "detail":
                reasons["/".join(k)][q["reason"]] += 1
        times[outcome].append(delta_ms(c["returnedNs"], c["sentNs"]))
    s.extra["readGroups"] = dict(reasons)
    s.extra["entryByReasonMs"] = {k: distribution(v, 150) for k, v in times.items()}
    if s.trial["arm"] == "front" and not (count["request"] and count["session"]):
        s.problem("front-sql-not-observed")


def check_fault_timing(s, fault_kind, actual_start, actual_end, expected_start, duration):
    plan = s.file("wire-window.json", {})
    begin, end = plan.get("startNs"), plan.get("endNs")
    if (
        plan.get("kind") != fault_kind
        or begin is None
        or end is None
        or (expected_start is not None and expected_start != begin)
        or end - begin != duration * NS
    ):
        s.problem("wrong-planned-fault-window", fault_kind, begin, end)
        return {}
    offsets = {
        "startLagMs": delta_ms(actual_start, begin),
        "endLagMs": delta_ms(actual_end, end),
        "actualMs": delta_ms(actual_end, actual_start),
    }
    # 计划以整秒固定输入。切换必须落在所指定的起止秒内，保留纳秒原件和毫秒实际偏移。
    if s.clock_ok and (not (begin <= actual_start < begin + NS) or not (end <= actual_end < end + NS)):
        s.problem("fault-window-wrong-second", fault_kind, offsets)
    return offsets if s.clock_ok else {"actualMs": delta_ms(actual_end, actual_start)}


def wire_window(s):
    stream = list(s.rows("proxy.jsonl"))
    fault = s.trial["fault"]
    start, end = (
        first([r for r in stream if r["event"] == k and r.get("kind") == fault["kind"]], "ns")
        for k in ("window-open", "window-close")
    )
    if start is None or end is None or start >= end:
        s.problem("fault-window-not-observed", fault["kind"])
        return None, None, []
    timings = check_fault_timing(
        s, fault["kind"], start, end, s.begin + NS * fault["start"], fault["duration"]
    )
    for name in ("window-open", "window-close"):
        if sum(r["event"] == name for r in stream) != 1:
            s.problem("duplicate-fault-edge", name)
    if any(r["event"] == "error" for r in stream):
        s.problem("wire-collector-error")
    wire = [r for r in stream if r["event"] == "wire"]
    hits = [r for r in wire if r.get("blocked") and in_window(r["ns"], start, end)]
    if not any(r["kind"] == fault["kind"] for r in hits):
        s.problem("fault-not-hit", fault["kind"])
    wrong = [
        r
        for r in wire
        if r.get("blocked") and (r["kind"] != fault["kind"] or not in_window(r["ns"], start, end))
    ]
    leaks = [
        r
        for r in wire
        if r["kind"] == fault["kind"] and in_window(r["ns"], start, end) and not r.get("blocked")
    ]
    if leaks:
        s.problem("unblocked-target-wire", *[r["id"] for r in leaks])
    if wrong:
        s.problem("wrong-fault-scope", *[r["id"] for r in wrong])
    s.extra["wire"] = {
        "startNs": start,
        "endNs": end,
        "timing": timings,
        "blockedCalls": len(hits),
        "blockedOriginals": len({r["id"] for r in hits}),
        "origins": dict(Counter(str(r.get("origin")) for r in hits)),
    }
    return start, end, wire


def fallback(s):
    plans = {r["actionId"]: r for r in s.frozen}
    result = {}
    for act in ("pending-get", "issued-get"):
        sent = [c for c in s.formal if c["action"] == act and c.get("sentNs") is not None]
        successes, wrong, timeouts = [], [], []
        for c in sent:
            p = plans.get(c["actionId"], {})
            response = body(c)
            o = response.get("order") or {}
            correct = (
                c["status"] == 200
                and p.get("expectedOrderId") is not None
                and response.get("status") == "SUCCEEDED"
                and response.get("progress") == ("AWAITING_PAYMENT" if act == "pending-get" else "ISSUED")
                and response.get("requestId") == p.get("requestId")
                and response.get("sessionId") == p.get("expectedSessionId")
                and o.get("id") == p.get("expectedOrderId")
                and o.get("userId") == p.get("accountId")
            )
            correct &= o.get("purchaseRequestId") == p.get("requestId") and o.get("sessionId") == p.get(
                "expectedSessionId"
            )
            if act == "pending-get":
                correct &= (
                    o.get("paymentDeadline") == p.get("expectedPaymentDeadline")
                    and p.get("expectedPaymentDeadline") is not None
                    and o.get("status") == "AWAITING_PAYMENT"
                )
            else:
                correct &= (
                    o.get("status") == "ISSUED"
                    and o.get("ticketId") == p.get("expectedTicketId")
                    and p.get("expectedTicketId") is not None
                )
            if correct:
                successes.append(delta_ms(c["returnedNs"], c["sentNs"]))
            elif c["status"] == 0:
                timeouts.append(c["actionId"])
            else:
                wrong.append(c["actionId"])
        success = len(successes) / len(sent) if sent else None
        timing = distribution(successes, 150)
        result[act] = {
            "planned": sum(r["action"] == act for r in plans.values()),
            "sent": len(sent),
            "correct": len(successes),
            "correctRate": success,
            "correctMs": timing,
            "timeouts": sorted(timeouts),
            "errors": sorted(wrong),
        }
        if s.trial["arm"] == "enabled":
            s.threshold(act + "-correct-rate", success, 0.99, True)
            s.threshold(act + "-correct-p99-ms", timing["p99"], 150)
    s.extra["fallback"] = result
    permits = {}
    for lane in ("post", "get"):
        rec = sorted(
            (
                e
                for k in ("lookup_permit", "lookup_returned", "lookup_rejected")
                for e in s.event[k]
                if e.get("branch") == lane
            ),
            key=lambda r: r["monoNs"],
        )
        inflight = peak = admits = refusals = 0
        seconds = Counter()
        for e in rec:
            if e["event"] == "lookup_permit":
                inflight += 1
                peak = max(peak, inflight)
                admits += 1
                seconds[(e["atNs"] - s.begin) // NS] += 1
            elif e["event"] == "lookup_returned":
                inflight -= 1
            else:
                refusals += 1
        if inflight or (s.trial["arm"] == "enabled" and peak > 8):
            s.problem("lookup-inflight-inconsistent", lane, inflight, peak)
        permits[lane] = {
            "permits": admits,
            "denied": refusals,
            "peak": peak,
            "perSecond": dict(seconds),
            "denials": dict(
                Counter(e.get("reason", "unknown") for e in rec if e["event"] == "lookup_rejected")
            ),
        }
        # 200/s 满桶起步；任意半开窗口内不超过 200+200*T 个许可。
        stamps = sorted(e["monoNs"] for e in rec if e["event"] == "lookup_permit")
        greatest = None
        largest = 0
        for j, t in enumerate(stamps):
            adjustment = 200 * (t - stamps[0]) / NS - j
            greatest = adjustment if greatest is None else max(greatest, adjustment)
            largest = max(largest, 1 + greatest - adjustment)
        permits[lane]["maxPermitsMinus200PerSecond"] = largest
        if s.trial["arm"] == "enabled" and largest > 200.001:
            s.problem("lookup-rate-exceeded", lane, largest)
        if not admits:
            s.problem("no-lookup-measurement", lane)
    calibration = {}
    if s.trial.get("kind") in ("formal", "rerun", "prerun"):
        from bt_score_fallback import calibration_calls, sql_per_original, checkins, recovery_purchase

        calibration["streams"] = calibration_calls(s, plans)
        s.extra["fallbackSqlByOriginal"] = sql_per_original(s)
        s.extra["fallbackCheckins"] = checkins(s, plans)
        s.extra["fallbackRecovery"] = recovery_purchase(s)
        stub = s.file("client/calibration/stub.json", {})
        if stub.get("cpus") != [18]:
            s.problem("calibration-stub-mask", stub.get("cpus"))
        for n in (8, 12, 14, 16):
            test = s.file(f"client/calibration/cpu{n}.json", {})
            driver = s.file(f"client/cpu{n}.json", {})
            calibration["cpu" + str(n)] = {"calibration": test, "actual": driver}
            slots = test.get("slots", {})
            if (
                slots != driver.get("slots")
                or set(slots) != {"purchase", "pending-get", "issued-get", "gate"}
                or sum(slots.values()) != 64
                or any(v <= 0 for v in slots.values())
            ):
                s.problem("fallback-worker-slot-partition", n, slots, driver.get("slots"))
            if test.get("cpu") != [n] or driver.get("cpu") != [n]:
                s.problem("fallback-driver-mask", n)
            for act in ("purchase", "gate", "pending-get", "issued-get"):
                counts = test.get("counts", {})
                planned = counts.get(act + "-planned", 0)
                total = calibration["streams"].get(act, {}).get("planned", 0)
                per_worker = total // 4 + int((8, 12, 14, 16).index(n) < total % 4)
                if (
                    planned != counts.get(act + "-expected", 0)
                    or planned != driver.get("counts", {}).get(act + "-planned")
                    or planned != per_worker
                ):
                    s.problem("fallback-calibration-incomplete", n, act)
    s.extra["calibration"] = calibration
    s.extra["lookupBudget"] = permits
    for row in s.purchases:
        rid = row["requestId"]
        if (s.event_by_request[rid]["accepted"] if getattr(s, "order_outcomes", False)
                else s.requests.get(rid, {}).get("accepted_at") is not None):
            s.problem("accepted-new-during-redis-outage", row["requestId"], business=True)


def mock_receipts(path):
    """读取 Mock 入口在实际收款、延时注入前记录的时刻、原支付单和尝试号。"""
    record = re.compile(
        r"\|\s+(\S+)\s+.*com\.bethere\.mock\.ChannelHttp\s+: operation=pay payment=(\S+) attempt=(\S+)"
    )
    with path.open(encoding="utf-8") as stream:
        for line in stream:
            match = record.search(line)
            if match:
                timestamp = datetime.fromisoformat(match[1].replace("Z", "+00:00"))
                if timestamp.utcoffset() is None:
                    raise ValueError("Mock 入口日志缺少时区")
                yield {
                    "paymentId": match[2],
                    "attemptId": match[3],
                    "atNs": int(timestamp.timestamp()) * NS + timestamp.microsecond * 1000,
                }


def breaker(s, stages):
    start, end, wire = wire_window(s)
    if s.batch == "bt-010":
        fallback(s)
        return
    if start is None:
        return
    dep = {"bt-007": "redis", "bt-008": "mq", "bt-009": "payment"}[s.batch]
    kind = s.trial["fault"]["kind"]
    calls = [r for r in s.formal if r["action"] == ("payment" if dep == "payment" else "purchase")]
    old = [r for r in calls if in_window(r["sentNs"], start, end)]
    hits = [r for r in wire if r["kind"] == kind and r.get("blocked")]
    rejects = [
        r
        for r in s.event["breaker_rejected"]
        if r.get("dependency") == dep and in_window(r["atNs"], start, end)
    ]
    half = [
        r
        for r in s.event["breaker_permit"]
        if r.get("dependency") == dep
        and "half" in str(r.get("phase")).lower()
        and in_window(r["atNs"], start, end)
    ]
    if s.trial["arm"] == "bypass" and rejects:
        s.problem("bypassed-breaker-rejected", dep)
    by_pid = {str(row["paymentId"]): rid for rid, row in stages.items() if row["paymentId"]}

    def key(r):
        val = str(r.get("id", r.get("businessId")))
        return by_pid.get(val, val) if dep == "payment" else val

    affected = {key(r) for r in hits}
    blocked = {key(r) for r in rejects}
    after = [r for r in calls if in_window(r["sentNs"], end, end + 30 * NS)]
    old_ids = {r["requestId"] for r in old}
    states = [stages[r] for r in old_ids if r in stages]
    metric = {
        "inputDuringFault": len(old),
        "localRejected": len(rejects),
        "halfOpenPermits": len(half),
        "halfOpenWireHits": len({key(r) for r in half} & affected),
        "distinctAffected": len(affected),
        "faultResponseMs": {
            name: distribution(delta_ms(r["returnedNs"], r["sentNs"]) for r in cohort)
            for name, cohort in (
                ("all", old),
                ("wireTimeout", [r for r in old if r["requestId"] in affected]),
                ("local", [r for r in old if r["requestId"] in blocked]),
            )
        },
        "oldOriginals": sorted(old_ids),
        "unknownReceipts": sum(body(r).get("code") == "OUTCOME_UNKNOWN" for r in old),
        "firstWireAfterReleaseMs": delta_ms(
            first([r for r in wire if r["kind"] == kind and r["ns"] >= end], "ns"), end
        ),
        "recovery30sNewLocks": sum(
            in_window(stages[r["requestId"]]["lockCommitNs"], end, end + 30 * NS) for r in after
        )
        if s.clock_ok
        else None,
        "recovery30sStartsEventuallyLocked": sum(
            stages[r["requestId"]]["lockCommitNs"] is not None for r in after
        ),
    }
    for k in ("lockCommitNs", "paidNs", "confirmedNs", "issuedNs", "seenTicketNs"):
        metric[k + "FirstNewMs"] = (
            delta_ms(
                first(
                    [
                        stages[r["requestId"]]
                        for r in calls
                        if r["sentNs"] >= end and (stages[r["requestId"]].get(k) or 0) >= end
                    ],
                    k,
                ),
                end,
            )
            if s.clock_ok
            else None
        )
        resolved = [r[k] for r in states if (r.get(k) or 0) >= end]
        metric[k + "LastOldMs"] = delta_ms(max(resolved), end) if resolved and s.clock_ok else None
    if dep == "redis":
        recovered = [e for e in s.event["reserved"] if e["atNs"] >= end]
        metric["firstReservedMs"] = delta_ms(first(recovered, "atNs"), end) if s.clock_ok else None
    if dep == "mq":
        queued = read_broker(s)
        old_claims = {
            rid: r
            for rid, r in stages.items()
            if (at := acceptance_time(s, r)) and at < end
            and (r["lockCommitNs"] or r["failureCommitNs"] or end) >= end
        }
        pending_issues = {
            rid: r
            for rid, r in stages.items()
            if r["confirmedNs"] is not None and r["confirmedNs"] < end and (r["issueCommitNs"] or end) >= end
        }
        old_notices = {n["notice_id"]: n for n in s.platform["notices"] if db_ns(n["received_at"]) < end}
        payments = {r["paymentId"]: r for r in stages.values() if r["paymentId"]}
        old_notices = {
            nid: payments.get(n["payment_id"], {})
            for nid, n in old_notices.items()
            if (payments.get(n["payment_id"], {}).get("confirmedCommitNs") or end) >= end
        }
        if s.clock_ok:
            for label, cohort, when in (
                ("oldLock", old_claims, "lockCommitNs"),
                ("oldNotice", old_notices, "confirmedCommitNs"),
                ("oldIssue", pending_issues, "issueCommitNs"),
            ):
                metric[label] = {
                    "originals": sorted(cohort),
                    "unresolved": sorted(k for k, r in cohort.items() if not r.get(when)),
                    "resolvedMs": distribution(delta_ms(r.get(when), end) for r in cohort.values()),
                }
        metric["messageHistory"] = {
            rid: {
                "attempts": dict(Counter(r.get("origin") for r in ws)),
                "broker": dict(Counter(r["origin"] for r in queued[rid])),
            }
            for rid, ws in group([r for r in wire if r["kind"] == "mq-lock"], "id").items()
        }
        metric["localRejectByKind"] = dict(Counter(e.get("kind") for e in rejects))
    if dep == "payment":
        for r in hits:
            pc = s.channels.get(r["id"], {})
            if pc.get("paid_at") is not None and in_window(db_ns(pc["paid_at"]), start, end):
                s.problem("blocked-payment-received", r["id"], business=True)
        metric["newClickWindowCounts"] = [
            sum(in_window(c["sentNs"], a, b) for c in calls)
            for a, b in ((s.begin, start), (start, end), (end, s.end))
        ]
        from bt_score_payment import unknown_receipt

        unknown_orders = [r["requestId"] for r in old if unknown_receipt(r, s.trial)]
        metric["unknownReceipts"] = len(unknown_orders)
        metric["unknownPaymentClicks"] = unknown_orders
        newly_started = [r for r in calls if in_window(r["sentNs"], end, s.end)]
        expected = {stages[c["requestId"]]["paymentId"]: c["attemptId"] for c in newly_started}

        arrivals = list(s.rows("services.log", parser=mock_receipts))
        new_received = [
            r
            for r in arrivals
            if r["atNs"] >= end and r["paymentId"] in expected and r["attemptId"] == expected[r["paymentId"]]
        ]
        if newly_started and not new_received:
            s.problem("missing-recovered-mock-entry")
        metric["firstNewMockArrivalMs"] = delta_ms(first(new_received, "atNs"), end) if s.clock_ok else None
        metric["recoveryWindowNewSuccessful"] = (
            sum(in_window(stages[c["requestId"]]["paidNs"], end, s.end) for c in newly_started)
            if s.clock_ok
            else None
        )
        metric["recoveryClicksEventuallyPaid"] = sum(
            stages[c["requestId"]]["paidNs"] is not None for c in newly_started
        )
        metric["oldEventuallyPaid"] = sum(r["paidNs"] is not None for r in states)
        metric["oldEventuallyClosed"] = sum(r["orderStatus"] == "CLOSED" for r in states)
        metric["oldStillUnknown"] = [
            rid
            for rid in sorted(old_ids)
            if stages[rid]["orderStatus"] not in ("CLOSED", "ISSUED", "CHECKED_IN", "REFUNDED")
        ]
    s.extra["breaker"] = metric


def batch_metrics(s, stages):
    kind = s.trial["kind"]
    if kind == "directed":
        from bt_score_directed import directed

        directed(s, stages)
        return
    check_arrivals(s)
    if kind in ("smoke", "prerun") and not s.poll_after_payment:
        check_first_payments(s, stages)
    if kind == "smoke":
        if s.batch in ("bt-001", "bt-005") and s.trial["fault"]["kind"] != "none":
            target_tests(s, stages)
        return
    if kind == "prerun":
        return
    if s.batch in ("bt-001", "bt-005", "bt-006"):
        target_tests(s, stages)
    elif s.batch in ("bt-002", "bt-003"):
        random_workload(s, stages)
    elif s.batch == "bt-004":
        sql_reads(s)
    else:
        breaker(s, stages)
