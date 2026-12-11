"""使用健康固定侧原件评分，追加 BeThere 容量基线的窗口与稳定性门槛。"""

from collections import Counter, defaultdict
import ipaddress
from statistics import mean
import math

import bt_consumer_resources as consumers
import bt_mock
from bt_plan import (EXPERIMENT_B, accounts, capacity_segments, credential_identity, experiment_b_admission,
                     experiment_b_long)
from bt_score import MS, NS, accepted_original, body, db_ns, distribution, in_window

WINDOW = 30
COMMITS = {
    "mqConfirmed": "mqAcceptedNs",
    "locked": "lockCommitNs",
    "paid": "paidNs",
    "confirmed": "confirmedCommitNs",
    "issued": "issueCommitNs",
}
PENDING = "bethere.admission.pending"
PAUSED = "bethere.admission.paused"
RATE = "bethere.admission.rate"
ROUND = "bethere.admission.round"
OUTBOX_QUEUES = ("bethere.payment.outbox.send.queue", "bethere.payment.outbox.ack.queue")
POOL_CONFIGURATION = consumers.profile_settings("split32", (48, 96, 32), None, (32, 32),
                                               lock_resources=(32, 32))


def check_configuration(s):
    c = s.trial["capacity"]
    runtime = s.file("runtime.json", {})
    expected = {"platformCpuCount": 8, "platformMysqlMaxConnections": 312, "consumerProfile": "split32",
                "requestedMockPayDelay": [100, 120], "rowLockIntervalMs": 250, "otelRatio": 0.05,
                "paymentTransport": "direct", "mockLedgerFormat": bt_mock.FORMAT}
    # 通用评分核对真实 JVM、各进程掩码、渠道地址、配置和 Broker；这里将本次预算与冻结档位绑定。
    for k, v in expected.items():
        if runtime.get(k) != v:
            s.problem("capacity-runtime-setting", k, v, runtime.get(k))
    requested = runtime.get("requestedApp", {})
    pools = {k: v for k, v in POOL_CONFIGURATION.items() if not k.startswith(consumers.BASE + "payment-notice.")}
    for k, v in {**pools, **s.trial["app"]}.items():
        if str(requested.get(k)).lower() != str(v).lower():
            s.problem("capacity-requested-setting", k, v, requested.get(k))
    if not s.order_outcomes or not s.payment_outbox or not s.mock_memory:
        s.problem("capacity-missing-current-contract")
    mock_jar = runtime.get("artifacts", {}).get("bethere-mock-channel-0.1.0-SNAPSHOT.jar")
    if not mock_jar or runtime.get("deployedMockJarSha256") != mock_jar:
        s.problem("capacity-deployed-mock-jar-hash")
    if runtime.get("credentialRoster") != credential_identity(accounts(s.trial)):
        s.problem("capacity-credential-roster")
    if s.run.get("driverCpus") != [8, 9]:
        s.problem("capacity-driver-affinity", s.run.get("driverCpus"))
    limits = s.run.get("driverLimits", {})
    for name in ("regularInflight", "followInflight", "purchaseInflight", "paymentInflight", "openFiles"):
        if type(limits.get(name)) is not int or limits[name] < 1:
            s.problem("capacity-driver-limit-missing", name)
    if c["stage"] == "calibration":
        check_calibration(s)
    load = s.trial["load"]
    if (s.stop != s.end + load["valleySeconds"] * NS
            or s.run.get("warmupEndNs") != s.begin or s.run.get("warmupEpochNs") != s.begin
            or s.run.get("warmupStartNs") != s.begin - load["warmupSeconds"] * NS):
        s.problem("capacity-window-boundaries")


def check_calibration(s):
    from bt_capacity_drive_calibration import audit, load

    report = s.file("client/calibration.json", {})
    if report.get("pass") is not True or report.get("stubExitCode") != 0:
        s.problem("capacity-loopback-calibration-failed")
        return
    try:
        planned = list(load(s.trial))
        frozen = s.rows("client/calibration/plan.jsonl")
        if any(a != b for a, b in zip(planned, frozen, strict=True)):
            s.problem("capacity-loopback-frozen-plan-mismatch")
        workers = s.file("client/calibration/driver-workers.json", [])
        computed = audit(s.root / "client/calibration", planned, workers)
        if not computed.pop("passed") or any(report.get(k) != v for k, v in computed.items()):
            s.problem("capacity-loopback-recount-mismatch")
    except (OSError, KeyError, ValueError, TypeError) as exc:
        s.problem("capacity-loopback-evidence-invalid", str(exc))


def driver_timing(s):
    workers = s.file("client/driver-workers.json", [])
    lanes = {"purchase", "follow", "payment", "gate"}
    declared = s.run.get("driverLimits", {})
    totals = Counter()
    sources = set()
    for worker in workers:
        cpu = worker.get("cpu")
        limits = worker.get("slotLimits", {})
        result = worker.get("result", {})
        stats = result.get("laneStats", {})
        try:
            source = ipaddress.IPv4Address(worker.get("sourceAddress"))
        except ipaddress.AddressValueError:
            source = None
        if (worker.get("exitCode") != 0 or worker.get("cpus") != [cpu] or source is None or not source.is_loopback
                or source in sources or set(limits) != lanes or set(stats) != lanes
                or any(result.get(k) for k in ("evidenceDropped", "evidenceErrors", "driverErrors"))):
            s.problem("capacity-driver-worker", cpu)
            continue
        if s.trial["capacity"]["stage"] == EXPERIMENT_B and worker.get("sourceSocketReserve") != 3136:
            s.problem("experiment-b-worker-prebound-sockets", cpu, worker.get("sourceSocketReserve"))
        sources.add(source)
        for lane in lanes:
            limit, peak = limits[lane], stats[lane].get("peakInflight")
            if type(limit) is not int or type(peak) is not int or not 0 <= peak <= limit or limit <= 0:
                s.problem("capacity-driver-worker-slots", cpu, lane)
            else:
                totals[lane] += limit
    if sorted(w.get("cpu", 0) for w in workers) != [8, 9] or any(
        declared.get(lane + "Inflight") != totals[lane] for lane in lanes
    ):
        s.problem("capacity-driver-worker-affinity-or-budgets")

    keys = ("dispatchNs", "slotQueuedNs", "slotAcquiredNs", "socketReadyNs", "sentNs")
    timings = defaultdict(lambda: defaultdict(list))
    for call in s.calls:
        if call["phase"] not in ("warmup", "formal", "valley") or call.get("sentNs") is None:
            continue
        times = [call.get(k) for k in keys]
        lane = call.get("lane")
        if (lane not in lanes or any(type(at) is not int for at in times)
                or any(a > b for a, b in zip(times, times[1:]))):
            s.problem("capacity-driver-raw-timing", call["actionId"])
            continue
        if type(call.get("plannedNs")) is not int or call["plannedNs"] - times[-1] > MS:
            s.problem("capacity-early-or-unplanned-send", call["actionId"])
        arrival = s.arrived_ns.get(call["actionId"])
        if s.clock_ok and (arrival is None or arrival < times[-1] - 10 * MS
                           or call["status"] and arrival > call["returnedNs"] + 10 * MS):
            s.problem("capacity-server-receipt-time", call["actionId"])
        scope = timings[f"{call['phase']}/{lane}"]
        for label, left, right in (("slotWaitMs", times[1], times[2]), ("socketWaitMs", times[2], times[3])):
            scope[label].append((right - left) / MS)
        if arrival is not None and s.clock_ok:
            scope["wireToServerMs"].append((arrival - times[4]) / MS)
    return {k: {label: distribution(v) for label, v in values.items()} for k, values in timings.items()}


def check_dispatch_schedule(s, submits):
    """从冻结到达和上一次实际回执独立重建查锁、付款的计划时刻。"""
    interval = s.trial["load"]["pollMs"] * MS
    deadline = s.stop + 30 * NS
    gates = {call["actionId"]: call for call in s.calls
             if call["action"] == "gate" and call.get("sentNs") is not None}
    for r in s.plan:
        aid, phase = r["actionId"], r["phase"]
        if r["action"] == "gate":
            gate = gates.get(aid)
            if gate and gate.get("plannedNs") != s.begin + r["offsetUs"] * 1000:
                s.problem("capacity-primary-planned-time", aid, phase)
            continue
        rid = r["requestId"]
        submit = submits.get(rid)
        if submit is None:
            continue  # 通用逐笔计量报告漏发。
        if submit.get("plannedNs") != s.begin + r["offsetUs"] * 1000:
            s.problem("capacity-primary-planned-time", aid, phase)
        calls = s.call_by_request[rid]
        progress = body(submit)
        accepted = submit["status"] in (200, 202) and progress.get("requestId") == rid
        unknown = submit["status"] == 0 or progress.get("code") == "OUTCOME_UNKNOWN"
        previous = submit.get("returnedNs")
        polls = sorted((c for c in calls if c.get("lane") == "follow"), key=lambda c: c["plannedNs"])
        pays = [c for c in calls if c["action"] == "pay"]
        if (accepted or unknown) and previous is not None and previous + interval <= deadline and not polls:
            s.problem("capacity-missing-first-poll", aid, phase)
        if not (accepted or unknown) and polls:
            s.problem("capacity-unexpected-poll", aid, phase)
        payable = None
        for i, poll in enumerate(polls, 1):
            if (poll["actionId"] != f"{aid}/poll-{i}" or previous is None or poll["plannedNs"] != previous + interval
                    or poll.get("path") != f"/api/purchase-requests/{rid}" or payable is not None
                    or (submit["status"] == 202 and poll.get("sentNs") is not None and not poll.get("receiptSent"))):
                s.problem("capacity-poll-schedule", aid, poll["actionId"])
            previous = poll.get("returnedNs")
            if (poll["status"] == 200 and body(poll).get("requestId") == rid
                    and body(poll).get("progress") == "AWAITING_PAYMENT" and body(poll).get("order")):
                payable = poll
        for pay in pays:
            order = body(payable or {}).get("order", {})
            if (payable is None or pay["actionId"] != f"{aid}/pay" or pay["plannedNs"] != payable.get("returnedNs")
                    or pay.get("path") != f"/api/orders/{order.get('id')}/payments"):
                s.problem("capacity-payment-schedule", aid, pay["actionId"])


def check_sessions(s, rows):
    fixtures = s.file("client/fixtures.json", {})
    hot, warm, gate = (fixtures.get(k) for k in ("sessionId", "warmupSessionId", "gateSessionId"))
    reference = s.trial["capacity"]["stage"] == "reference"
    if (any(type(sid) is not int or sid <= 0 for sid in (hot, warm, gate))
            or s.run.get("sessionId") != hot or s.run.get("warmupSessionId") != warm
            or reference != (hot == warm) or gate in (hot, warm)):
        s.problem("capacity-session-layout", hot, warm, gate)
    sessions = {r["id"]: r for r in s.platform["sessions"]}
    tickets = {r["id"]: r for r in s.platform["tickets"] if r["session_id"] == gate}
    buckets = Counter(r["session_id"] for r in s.platform["buckets"])
    expected = s.trial["fixtures"]
    warm_inventory = fixtures.get("warmupInventory", {})
    for receipt in (fixtures, warm_inventory):
        if (receipt.get("quantity") != expected["quantity"] or receipt.get("buckets") != expected["buckets"]
                or receipt.get("defaultedBuckets") is not False):
            s.problem("capacity-session-opening-inventory")
    if not 0 < fixtures.get("verifiedNs", 0) <= s.begin - s.trial["load"]["warmupSeconds"] * NS:
        s.problem("capacity-session-opening-time")
    for sid in {hot, warm}:
        r = sessions.get(sid, {})
        if (r.get("total_quantity") != expected["quantity"] or r.get("bucket_count") != expected["buckets"]
                or buckets[sid] != expected["buckets"] or r.get("defaulted_buckets") != 0):
            s.problem("capacity-session-stock", sid)
    for call in s.calls:
        if call["action"] == "purchase" and call.get("sentNs") is not None:
            sid = warm if call["phase"] == "warmup" else hot
            if call.get("path") != f"/api/sessions/{sid}/purchase-requests":
                s.problem("capacity-purchase-wrong-session", call["actionId"], sid)
            r = rows.get(call["requestId"], {})
            if r.get("sessionId") not in (None, sid):
                s.problem("capacity-order-wrong-session", call["requestId"], sid, business=True)
        elif call["action"] == "gate" and call.get("sentNs") is not None:
            r = s.receipts.get(call.get("checkInNo"), {})
            if r and r["ticket_id"] not in tickets:
                s.problem("capacity-gate-wrong-session", call["actionId"], gate, business=True)


def window_edges(start, end, step=WINDOW):
    return [(left, min(end, left + step * NS)) for left in range(start, end, step * NS)]


def window_metrics(rows, submits, rejections, begin, end, stop, *, warmup_start):
    """每笔进入起发组，提交发生在哪一段就进哪一段，并记录跨组方向。"""
    warm_segments = window_edges(warmup_start, begin)
    formal_segments = window_edges(begin, end)
    valley_segments = window_edges(end, stop)
    edge_sets = (("warmup", warm_segments), ("formal", formal_segments), ("valley", valley_segments))
    segments = [dict(phase=phase, index=i + 1, startNs=start, endNs=finish,
                     firstSent=Counter(), committed=Counter(), fromEarlier=Counter(), fromLater=Counter(),
                     committedLater=Counter(), entry=Counter())
                for phase, edges in edge_sets for i, (start, finish) in enumerate(edges)]

    def locate(at):
        if at is None or at < warmup_start or at >= stop:
            return None
        if at < begin:
            return (at - warmup_start) // (WINDOW * NS)
        if at < end:
            return len(warm_segments) + (at - begin) // (WINDOW * NS)
        return len(warm_segments) + len(formal_segments) + (at - end) // (WINDOW * NS)

    for rid, r in rows.items():
        call = submits.get(rid)
        if call is None:
            continue
        sent = locate(call["sentNs"])
        origin = segments[sent] if sent is not None else None
        if origin is not None:
            origin["firstSent"]["purchase"] += 1
            if call["status"] == 202:
                reason = "http202"
            elif body(call).get("code") == "BUSY":
                reason = "busy:" + rejections.get(rid, "unattributed")
            else:
                reason = body(call).get("code", f"http:{call['status']}")
            origin["entry"][reason] += 1
        for label, key in COMMITS.items():
            at = r.get(key)
            dest = locate(at)
            if at is not None and origin is not None:
                origin["firstSent"][label] += 1
                if at >= origin["endNs"]:
                    origin["committedLater"][label] += 1
            if dest is not None:
                target = segments[dest]
                target["committed"][label] += 1
                if origin is None or sent < dest:
                    target["fromEarlier"][label] += 1
                elif sent > dest:
                    target["fromLater"][label] += 1
    for w in segments:
        seconds = (w["endNs"] - w["startNs"]) / NS
        w["commitPerSecond"] = {label: w["committed"][label] / seconds for label in COMMITS}
    return segments


def add_pending_interval(columns, start, end, open_at, closed_at):
    if open_at is None or open_at >= end:
        return
    left = max(start, open_at)
    right = min(end, closed_at if closed_at is not None else end)
    while left < right:
        i = (left - start) // (WINDOW * NS)
        upto = min(right, start + (i + 1) * WINDOW * NS)
        columns[i] += upto - left
        left = upto


def growth(values, input_counts, completion_counts, rate):
    """比较头尾两段，并要求多段连续增加或窗内流入显著超过完成。"""
    if len(values) < 4 or any(v is None for v in values):
        return None
    first, last = mean(values[:2]), mean(values[-2:])
    tolerance = max(10, math.ceil(rate / 10))
    longest = consecutive = 0
    for left, right in zip(values, values[1:]):
        consecutive = consecutive + 1 if right - left > 1 else 0
        longest = max(longest, consecutive)
    tail_balance = sum(input_counts[2:]) - sum(completion_counts[2:])
    return dict(headMean=first, tailMean=last, difference=last - first, limit=tolerance,
                longestIncreasingBoundaries=longest, inflowMinusCompletedAfterHead=tail_balance,
                sustained=(last - first > tolerance and (longest >= 3 or tail_balance > 2 * tolerance)))


def collect_samples(s, segments):
    """保留各窗口实际读数；采样异常仍由通用覆盖审计与容量时钟审计判无效。"""
    samples = [dict(pending=[], outboxQueues=[], rate=[], paused=[]) for _ in segments]
    index = 0
    max_pending = 0
    experiment_b = s.trial["capacity"]["stage"] == EXPERIMENT_B
    admission = experiment_b_admission(s.trial["capacity"].get("admissionProfile")) if experiment_b else {}
    opening = None
    last_round = None
    for r in s.rows("app-samples.jsonl"):
        now = r["ns"]
        if "error" in r or now >= s.stop:
            continue
        if now < segments[0]["startNs"] and not experiment_b:
            continue
        meters = {m["name"]: m["value"] for m in r.get("meters", ()) if m.get("statistic") == "VALUE"}
        if experiment_b:
            rate, round_no = meters.get(RATE), meters.get(ROUND)
            if all(type(v) in (int, float) and math.isfinite(v) and int(v) == v for v in (rate, round_no)):
                if opening is None and now < segments[0]["startNs"]:
                    opening = dict(rate=rate, round=round_no, atNs=now)
                if last_round is not None and round_no < last_round:
                    s.problem("experiment-b-admission-round-regressed", now, round_no, last_round)
                last_round = round_no
            elif now >= segments[0]["startNs"]:
                s.problem("experiment-b-admission-rate-or-round-missing", now)
        if now < segments[0]["startNs"]:
            continue
        while now >= segments[index]["endNs"]:
            index += 1
        required = {PENDING, RATE, PAUSED, *OUTBOX_QUEUES}
        if any(type(meters.get(m)) not in (int, float) or not math.isfinite(meters[m]) for m in required):
            s.problem("capacity-missing-gauge", now)
            continue
        sample = samples[index]
        sample["pending"].append(meters[PENDING])
        sample["rate"].append(meters[RATE])
        sample["paused"].append(meters[PAUSED])
        sample["outboxQueues"].append(sum(meters[n] for n in OUTBOX_QUEUES))
        max_pending = max(max_pending, meters[PENDING])
    for w, r in zip(segments, samples):
        w["samples"] = {k: dict(mean=mean(v) if v else None, peak=max(v, default=None), count=len(v))
                        for k, v in r.items()}
        arm_max = s.trial["capacity"]["limit"]
        if experiment_b and s.trial["arm"] == "aimd":
            arm_min = admission["bethere.admission.minimum-rate"]
            if not r["rate"] or any(not arm_min <= rate <= arm_max for rate in r["rate"]):
                s.problem("experiment-b-actual-aimd-rate", w["phase"], w["index"], sorted(set(r["rate"])))
        elif not r["rate"] or any(rate != arm_max for rate in r["rate"]):
            s.problem("capacity-actual-fixed-rate", w["phase"], w["index"], sorted(set(r["rate"])))
        if experiment_b:
            w["samples"]["rate"]["observedCounts"] = dict(sorted(Counter(r["rate"]).items()))
    if experiment_b:
        if not opening or opening["rate"] != admission["bethere.admission.initial-rate"] or opening["round"] != 1:
            s.problem("experiment-b-opening-redis-rate", opening)
        s.extra["experimentBAdmissionOpening"] = opening
    return max_pending


def stable_windows(s, formal, rows):
    names = ("brokerToLock", "paidAwaitingIssue", "outboxUnpublished")
    totals = {name: [0] * len(formal) for name in names}
    counts = {name: [Counter(), Counter()] for name in names}

    def add(name, start, end):
        add_pending_interval(totals[name], s.begin, s.end, start, end)
        for j, at in enumerate((start, end)):
            if in_window(at, s.begin, s.end):
                counts[name][j][(at - s.begin) // (WINDOW * NS)] += 1

    for r in rows.values():
        if r["sentNs"] is not None:
            add("brokerToLock", r["mqAcceptedNs"], r["lockCommitNs"] or r["failureCommitNs"])
            add("paidAwaitingIssue", r["paidNs"], r["issueCommitNs"])
    for r in s.platform["payment_outbox"]:
        add("outboxUnpublished", db_ns(r["created_at"]), db_ns(r["published_at"]))
    for i, w in enumerate(formal):
        w["pendingMean"] = {name: values[i] / (w["endNs"] - w["startNs"]) for name, values in totals.items()}
        w["pendingFlow"] = {name: {"in": pair[0][i], "out": pair[1][i]} for name, pair in counts.items()}
        w["pendingMean"].update(admission=w["samples"]["pending"]["mean"],
                                outboxQueue=w["samples"]["outboxQueues"]["mean"])
    flow = {name: name for name in names} | {"admission": "brokerToLock", "outboxQueue": "outboxUnpublished"}
    result = {}
    for name, pair in flow.items():
        result[name] = growth([w["pendingMean"][name] for w in formal],
                              [w["pendingFlow"][pair]["in"] for w in formal],
                              [w["pendingFlow"][pair]["out"] for w in formal], s.trial["capacity"]["rate"])
    return result


def cpu_windows(s, formal):
    """使用原采样差值统计每个 30 秒段的单核百分比，用于定位资源瓶颈。"""
    ticks = s.file("runtime.json", {}).get("procStatClockTicks")
    if type(ticks) is not int or ticks <= 0:
        s.problem("capacity-cpu-clock-ticks")
        return
    history = [defaultdict(list) for _ in formal]
    for row in s.rows("host.jsonl"):
        at = row["ns"]
        if not in_window(at, s.begin, s.end):
            continue
        index = (at - s.begin) // (WINDOW * NS)
        for name, proc in row.get("processes", {}).items():
            estimate = proc.get("cpu.stat")
            if estimate is not None:
                usage = next((line.split()[1] for line in estimate.splitlines() if line.startswith("usage_usec ")),
                             None)
                if usage is None:
                    continue
                seconds = int(usage) / 1_000_000
            else:
                fields = proc["stat"].rsplit(") ", 1)[1].split()
                seconds = (int(fields[11]) + int(fields[12])) / ticks
            history[index][name].append((at, seconds))
    for w, roles in zip(formal, history):
        w["cpuSingleCorePercent"] = {}
        for name, samples in roles.items():
            (t0, u0), (t1, u1) = samples[0], samples[-1]
            if t0 < t1 and u0 <= u1:
                w["cpuSingleCorePercent"][name] = 100 * (u1 - u0) * NS / (t1 - t0)


def experiment_b_rejections(s, submits):
    """确认真实令牌耗尽的 503，并保留硬保护与其他不符合的入口响应。"""
    events = defaultdict(list)
    for event in s.event["reserve_overload"]:
        if event["requestId"] in submits:
            events[event["requestId"]].append(event)
    reasons, anomalies, counts = {}, [], Counter()
    for rid, call in submits.items():
        observations = events[rid]
        counts.update(event["reason"] for event in observations)
        if call["status"] == 202 and not observations:
            continue
        if call["status"] == 503 and body(call).get("code") == "BUSY" and len(observations) == 1:
            event = observations[0]
            if call.get("returnedNs") is not None and call["sentNs"] - 10 * MS <= event["atNs"] <= call["returnedNs"] + 10 * MS:
                reasons[rid] = event["reason"]
                if reasons[rid] == "token":
                    continue
        anomalies.append(rid)
    return reasons, anomalies, counts


def audit_admission_control(s, warm, rejects):
    """按一次控制轮的应用日志核对完整轨迹和 Lua 调速回执。"""
    config = experiment_b_admission(s.trial["capacity"]["admissionProfile"])
    max_credit = config["bethere.admission.token-capacity"] * 1000
    limit = s.trial["capacity"]["limit"]
    mode = s.trial["arm"]
    ticks = s.event["admission_control"]
    faults = []
    ticks_during_input = 0
    hard_samples = 0
    paused_publications = 0
    peak = 0
    updates = Counter()
    prior_tick = 0
    prior_time = None
    successful = None

    def measures(row):
        return (isinstance(row, dict) and set(row) == {"pending", "accepted", "completed", "rejected"}
                and all(type(value) is int and value >= 0 for value in row.values()))

    for row in ticks:
        seq, at, detail, publications = (row.get(k) for k in ("tick", "observedNs", "detail", "publications"))
        if (type(seq) is not int or seq != prior_tick + 1 or type(at) is not int
                or prior_time is not None and at < prior_time or at > row["atNs"] or row.get("mode") != mode
                or not isinstance(detail, dict) or not isinstance(publications, list)
                or type(row.get("paused")) is not bool or type(row.get("recoveryRequired")) is not bool):
            faults.append(seq)
            continue
        prior_tick, prior_time = seq, at
        during = warm <= at < s.stop
        ticks_during_input += during
        status = detail.get("outcome")
        if status not in ("published", "sample_failed", "sample_expired", "redis_unconfirmed",
                          "redis_read_expired", "publish_expired", "previous_expired_at_publish"):
            faults.append(seq)
        if status != "sample_failed":
            sample = detail.get("sample")
            if not measures(sample):
                faults.append(seq)
            elif during:
                peak = max(peak, sample["pending"])
                hard_samples += detail.get("hardProtection") is True
        publish_at = at
        for publication in publications:
            if (type(publication.get("atNs")) is not int or not publish_at <= publication["atNs"] <= row["atNs"]
                    or publication.get("validUntilNs") != at + 5 * NS
                    or type(publication.get("paused")) is not bool):
                faults.append(seq)
            else:
                publish_at = publication["atNs"]
                paused_publications += warm <= publish_at < s.stop and publication["paused"]
        if status == "published" and (not publications or publications[-1]["paused"] != row["paused"]):
            faults.append(seq)
        if "rate" in detail:
            rate, round_no = detail["rate"], detail.get("round")
            windows = detail.get("windows")
            if (type(rate) is not int or not (limit if mode == "fixed" else 10) <= rate <= limit
                    or type(round_no) is not int or round_no < 1
                    or type(detail.get("targetPaused")) is not bool or type(detail.get("policyInputPaused")) is not bool
                    or type(detail.get("targetRate")) is not int or type(detail.get("policyInputRate")) is not int
                    or type(detail.get("policyInputRound")) is not int
                    or not isinstance(windows, list) or not all(measures(window) for window in windows)
                    or successful is not None and (round_no - successful[0] not in (0, 1)
                                                   or round_no == successful[0] and rate != successful[1])):
                faults.append(seq)
            else:
                successful = (round_no, rate)
        target = detail.get("writeTarget")
        receipt = detail.get("writeReceipt")
        if receipt is not None:
            kind = receipt.get("kind")
            credit, credit_at = receipt.get("creditMilli"), receipt.get("creditAtMs")
            if (not isinstance(target, dict) or type(target.get("retry")) is not bool
                    or kind not in ("changed", "initialized", "retained") or type(receipt.get("round")) is not int
                    or type(receipt.get("rate")) is not int or type(receipt.get("confirmedNs")) is not int
                    or not at <= receipt["confirmedNs"] <= row["atNs"]
                    or ("round" in detail and (receipt["round"], receipt["rate"]) != (detail["round"], detail["rate"]))
                    or (credit is None) != (credit_at is None)
                    or credit is not None and (type(credit) is not int or not 0 <= credit <= max_credit
                                               or type(credit_at) is not int or credit_at <= 0)):
                faults.append(seq)
            else:
                updates[kind] += 1
        elif target is not None and status != "redis_unconfirmed":
            faults.append(seq)
    if (not ticks or not ticks_during_input or successful is None or ticks[0].get("observedNs", warm) >= warm
            or (prior_time or 0) < s.stop or faults):
        s.problem("experiment-b-controller-evidence", len(ticks), faults[:20])

    # 入口已有独立的快照拒绝原因。交叉匹配 Redis 真正未放行的原号，排除旧占用重放。
    paused = defaultdict(set)
    for event in s.event["admission_paused"]:
        paused[event["requestId"]].add(event["reason"])
    rejected = Counter()
    for rid, reason in rejects.items():
        if reason == "admission":
            tags = paused[rid]
            if tags not in ({"stale"}, {"backlog"}):
                s.problem("experiment-b-admission-pause-reason", rid, sorted(tags))
            else:
                rejected.update(tags)
    s.extra["experimentBController"] = dict(ticks=len(ticks), inputTicks=ticks_during_input,
                                            hardProtectionSamples=hard_samples, sampledPendingPeak=peak,
                                            pausedPublications=paused_publications, writes=dict(updates),
                                            pauseRejections=dict(rejected))
    return peak


def audit(s, rows):
    c = s.trial["capacity"]
    stage, rate = c["stage"], c["rate"]
    check_configuration(s)
    check_sessions(s, rows)
    driver = driver_timing(s)
    rejects = {}
    reason_counts = Counter()
    warm = s.begin - s.trial["load"]["warmupSeconds"] * NS
    for e in s.event["reserve_overload"]:
        if in_window(e["atNs"], warm, s.stop):
            rejects[e["requestId"]] = e["reason"]
            reason_counts[e["reason"]] += 1
    submits = {call["requestId"]: call for call in s.calls
               if call["action"] == "purchase" and call.get("sentNs") is not None}
    if stage == EXPERIMENT_B:
        rejects, anomalies, reason_counts = experiment_b_rejections(s, submits)
        s.threshold("experiment-b-non-token-entry", len(anomalies), 0)
        s.extra["experimentBNonTokenEntryOriginals"] = anomalies
    check_dispatch_schedule(s, submits)
    segments = window_metrics(rows, submits, rejects, s.begin, s.end, s.stop, warmup_start=warm)
    pending = collect_samples(s, segments)
    if experiment_b_long(s.trial):
        pending = max(pending, audit_admission_control(s, warm, rejects))
    formal = [w for w in segments if w["phase"] == "formal"]
    cpu_windows(s, formal)
    formal_entry = Counter()
    formal_committed = Counter()
    formal_cohort = Counter()
    for w in formal:
        formal_entry.update(w["entry"])
        formal_committed.update(w["committed"])
        formal_cohort.update(w["firstSent"])
    seconds = s.trial["load"]["formalSeconds"]
    demand = seconds * rate
    if stage == EXPERIMENT_B:
        demand = sum(seconds * num // den for _, seconds, num, den, phase in capacity_segments(s.trial)
                     if phase == "formal")

    unfulfilled = sorted(rid for rid, call in submits.items()
                         if (call["status"] == 202 or accepted_original(rows[rid])) and not all(
                             rows[rid].get(key) is not None for key in
                             ("orderId", "paidNs", "confirmedNs", "ticketId")))
    if unfulfilled:
        s.problem("capacity-accepted-original-unfulfilled", *unfulfilled, business=True)
    payment_rejections = []
    payment_unknown = []
    payment_resolved = 0
    for call in s.calls:
        if call["action"] != "pay" or call.get("sentNs") is None:
            continue
        rid = call["requestId"]
        status = call["status"]
        info = body(call)
        if stage == EXPERIMENT_B and status == 503 and info == {"code": "PAYMENT_BUSY", "reason": "PREPARATION_CONNECTION"}:
            s.problem("experiment-b-payment-preparation-connection", rid, business=True)
        if (not status or status == 504 or info.get("code") == "PAYMENT_RESULT_UNKNOWN"
                or info.get("attemptStatus") == "SENT_UNKNOWN"):
            if rows[rid].get("paidNs") is not None and rows[rid].get("ticketId") is not None:
                payment_resolved += 1
            else:
                payment_unknown.append(rid)
        elif status >= 400 or info.get("attemptStatus") in ("DECLINED", "NOT_SENT"):
            payment_rejections.append(rid)

    # 有效但吞吐不足、准入保护或付款拒绝由性能判定；业务仍按真实受理、实收和最终裁决核对。
    if stage != "calibration":
        sampled_pauses = sum(w["samples"]["paused"]["peak"] == 1 for w in segments)
        if experiment_b_long(s.trial):
            sampled_pauses = max(sampled_pauses, int(s.extra["experimentBController"]["pausedPublications"] > 0))
        s.threshold("capacity-protection-trips", int(pending >= 500) + reason_counts["admission"]
                    + sampled_pauses, 0)
        s.threshold("capacity-payment-rejections", len(payment_rejections), 0)
        s.threshold("capacity-unresolved-payment", len(payment_unknown), 0)
        for name in ("entry-all", "entry-accepted", "visible-lock-success", "first-payment-to-issue-ms",
                     "first-checkin-p99-ms", "first-checkin-success-rate", "lock-drain-ms"):
            # 空分母可能发生于真实业务吞吐不足，在此保留为未达标。
            if s.thresholds.get(name, {}).get("pass") is None:
                s.thresholds[name] = {**s.thresholds.get(name, {}), "actual": None, "pass": False}
    stability = stable_windows(s, formal, rows) if stage in ("stable", "normal") else {}
    if stability:
        if any(v is None for v in stability.values()):
            s.problem("capacity-stability-missing-window")
        s.threshold("capacity-sustained-backlog", sum(v["sustained"] for v in stability.values() if v is not None), 0)
    recovery = None
    if stage in ("coarse", "fine", "boundary", "stable", "normal"):
        actual = formal_cohort["purchase"]
        s.threshold("capacity-http202-rate", formal_entry["http202"] / actual if actual else 0.0, .995, True)
        for label in ("locked", "issued"):
            s.threshold("capacity-window-" + label, formal_committed[label] / demand, .99, True)
    elif stage == "overload":
        token = formal_entry["busy:token"]
        competing = sum(n for k, n in formal_entry.items() if k not in ("http202", "busy:token"))
        limited_budget = s.trial["load"]["formalSeconds"] * c["limit"]
        s.threshold("capacity-overload-non-token-rejections", competing, 0)
        s.threshold("capacity-overload-token-rejections", token, max(1, demand - limited_budget - 100), True)
        s.threshold("capacity-overload-http202-budget-min", formal_entry["http202"], .99 * limited_budget, True)
        s.threshold("capacity-overload-http202-budget-max", formal_entry["http202"], limited_budget + 100)
        tail = segments[-1]
        tail_demand = 2 * c["rate"] * WINDOW // 5
        s.threshold("capacity-recovery-http202", tail["entry"]["http202"] / tail_demand, .995, True)
        for label in ("locked", "issued"):
            s.threshold("capacity-recovery-" + label, tail["committed"][label] / tail_demand, .99, True)
        recovery = {"valleyTailDemand": tail_demand, "valleyTail": tail,
                    "formalBudget": limited_budget, "formalTokenRejections": token,
                    "formalOtherRejections": competing}
    s.extra["capacity"] = {
        "frozen": c, "targetFormalCount": formal_cohort["purchase"] if stage == "reference" else demand,
        "byActualFirstSend": formal_cohort, "byActualCommit": formal_committed, "entry": formal_entry,
        "windows": segments, "clockAccepted": s.clock_ok, "stability": stability, "overloadRecovery": recovery,
        "driverTiming": driver, "snapshotComplete": s.snapshot_complete(),
        "protection": {"reasonCountsWholeInput": reason_counts, "sampledPendingPeak": pending},
        "payment": {"rejectedOriginals": payment_rejections, "unresolvedOriginals": payment_unknown,
                    "resolvedUnknown": payment_resolved}, "unfulfilledOriginals": unfulfilled,
        "lockSide": {"locked": formal_committed["locked"], "perSecond": formal_committed["locked"] / seconds,
                     "txnMs": distribution(
            r["lockTxnMs"] for r in rows.values() if in_window(r.get("lockCommitNs"), s.begin, s.end))},
        "endToEnd": {"issued": formal_committed["issued"], "paid": formal_committed["paid"],
                     "confirmed": formal_committed["confirmed"], "perSecond": formal_committed["issued"] / seconds,
                     "paymentHttpMs": s.extra["paymentFulfillment"]["formal"]["paymentHttpMs"]},
    }


def summarize(result):
    """保存当场的精简判定与容量证据，完整逐号数据仍在原评分内。"""
    metric = result["metrics"]["capacity"]
    measurement = result["measurement"]
    business = result["business"]
    by_measurement = Counter(row["issue"] for row in measurement["issues"])
    by_business = Counter(row["issue"] for row in business["issues"])
    # 这些问题由已存在的账本记录直接证明，独立于发生器迟发或采样缺口。
    observed_safety = sorted(code for code in by_business if (
        code == "experiment-b-payment-preparation-connection" or metric["snapshotComplete"] and (
            code.startswith("duplicate-") or code in (
                "source-bucket-balance", "session-balance", "channel-charge-mismatch", "unexpected-refund",
                "capacity-order-wrong-session", "capacity-gate-wrong-session", "mq-wait-store-mismatch",
            )
        )
    ))
    return dict(
        trial=result["trial"], inputHash=result["inputHash"], measurement=measurement["pass"],
        business=business["pass"], performance=result["performance"], measurementIssues=by_measurement,
        businessIssues=by_business, provenSafetyIssues=observed_safety, environment=result["metrics"]["environment"],
        byActualFirstSend=metric["byActualFirstSend"], byActualCommit=metric["byActualCommit"], entry=metric["entry"],
        stability=metric["stability"], overloadRecovery=metric["overloadRecovery"],
    )
