"""Summarize the new final attempts in their own seven archive directories."""

import argparse
from collections import Counter
from datetime import datetime
import json
import subprocess
from pathlib import Path

from bt_final_plan import GROUPS, ORDER, SEEDS, identity
from bt_score import distribution, jsonl, platform_events

ROOT = Path(__file__).resolve().parents[2]


def loaded(path):
    return json.loads(path.read_text()) if path.is_file() else {}


def display(value):
    return "—" if value is None else f"{value:.3f}" if isinstance(value, float) else str(value)


def quantile(d):
    if not d:
        return "—"
    p99 = d.get("p99")
    return f"{display(p99)}{' ms' if p99 is not None else ''}（N={d.get('n', 0)}）"


def reduction(a, b):
    return f"{100 * (a - b) / a:.2f}%" if a and b is not None else "—"


def hard_pause_metrics(directory, report):
    """Derive protected intervals and distinguish failures from the controller's hard threshold."""
    bounds = report["metrics"]["pauses"]["intervals"]
    if not bounds:
        return {"count": 0, "milliseconds": 0, "admissionRejected": 0}
    publications = {}
    rejects = []
    cmd = ["rg", "-F", "-e", '"event":"admission_control"', "-e", '"event":"reserve_overload"', str(directory / "platform.log")]
    with subprocess.Popen(cmd, stdout=subprocess.PIPE, text=True) as process:
        for line in process.stdout:
            event = json.loads(line.split("BETHERE_EVAL ", 1)[1])
            if event["event"] == "admission_control":
                for row in event["publications"]:
                    publications[row["atNs"]] = event["detail"].get("hardProtection") is True
            elif event["reason"] == "admission":
                rejects.append((event["atNs"], event["requestId"]))
        if process.wait() not in (0, 1):
            raise OSError(f"Could not read hard-protection evidence in {directory}")
    hard = [(start, end) for start, end in bounds
            if any(protect and start <= time < end for time, protect in publications.items())]
    by_request = report["originals"]
    return {"count": len(hard), "milliseconds": sum((b - a) / 1e6 for a, b in hard),
            "admissionRejected": sum(by_request.get(request, {}).get("phase") == "formal"
                                     and any(a <= time < b for a, b in hard) for time, request in rejects)}


def inventory_background(directory, report):
    run = loaded(directory / "client/run.json")
    start = run["epochNs"]
    stop = start + report["trial"]["load"]["formalSeconds"] * 1_000_000_000
    callbacks = []
    for item in jsonl(directory / "queue-progress.jsonl"):
        if not start <= item["ns"] < stop or item.get("error"):
            continue
        groups = item.get("diagnostics", {}).get("groups", {})
        group = next((group for group in groups.values() if group["tag"] == "LOCK_ORDER"), None)
        if group and len(group["queues"]) == 8:
            callbacks.append(sum(queue["callbacks"] for queue in group["queues"]))
    return dict(distribution(callbacks), planned=report["trial"]["load"]["formalSeconds"])


def payment_balance(directory, report):
    cohort = [row for row in report["metrics"]["transactions"] if row["phase"] == "formal"]
    orders = {row["id"]: row for row in loaded(directory / "snapshot/platform.json")["orders"]}
    counts = Counter(orders[row["orderId"]]["status"] for row in cohort)
    return {
        "paid": sum((row["paidCents"] or 0) > 0 for row in cohort),
        "confirmed": sum(row["confirmed"] is not None for row in cohort),
        "issued": sum(row["ticketId"] is not None for row in cohort),
        "pending": counts["PAYMENT_VERIFYING"],
        "awaiting": counts["AWAITING_PAYMENT"],
        "local503": sum(row["reason"] == "CHANNEL_CIRCUIT_OPEN" for row in cohort),
        "status504": sum(row["http"] == 504 for row in cohort),
    }


def paired_rows(raw, group):
    chosen = {}
    for seed, arm in ORDER:
        for directory in sorted(raw.glob(f"{seed}-{arm.lower()}-a*")):
            if loaded(directory / "decision.json").get("valid"):
                report = loaded(directory / "report.json")
                if report.get("valid"):
                    metrics = report["metrics"]
                    if group == 3:
                        metrics["hardProtection"] = hard_pause_metrics(directory, report)
                    if group == 4:
                        metrics["lockCallbacks"] = inventory_background(directory, report)
                    if group == 6:
                        metrics["formalBalance"] = payment_balance(directory, report)
                    chosen[seed, arm] = (directory.name, report["pairInputHash"], metrics)
                break
    for seed in sorted({seed for seed, _ in ORDER}):
        a = chosen.get((seed, "A"))
        b = chosen.get((seed, "B"))
        if a and b:
            if a[1] != b[1] or loaded(raw / a[0] / "pair-environment.json") != loaded(raw / b[0] / "pair-environment.json"):
                raise ValueError(f"Frozen environment mismatch in group {group}, seed {seed}")
        order = "A→B" if seed == ORDER[0][0] else "B→A"
        for label, _ in observations(group, {}):
            values = []
            for arm in (a, b):
                values.append(dict(observations(group, arm[2])).get(label) if arm else None)
            a_value, b_value = values
            av = a_value.get("p99") if isinstance(a_value, dict) else a_value
            bv = b_value.get("p99") if isinstance(b_value, dict) else b_value
            shown = [quantile(value) if isinstance(value, dict) else display(value) for value in values]
            yield f"| {seed} {order} | {label} | {shown[0]} | {shown[1]} | {reduction(av, bv)} |"
        if group in (3, 4) and a and b:
            issued_a = a[2]["cohort"]["issued"]
            issued_b = b[2]["cohort"]["issued"]
            percent = f"{100 * issued_b / issued_a:.2f}%" if issued_a else "—"
            yield f"| {seed} {order} | 出票保留率 B/A | {issued_a} | {issued_b} | {percent} |"


def observations(group, m):
    if group in (3, 4):
        cohort = m.get("cohort", {})
        sent = cohort.get("sent")
        within = 100 * cohort["visibleWithin5s"] / sent if sent else None
        return (("正式实发", sent), ("最终锁票", cohort.get("locked")),
                ("5 秒内查见锁票", cohort.get("visibleWithin5s")), ("5 秒内查见锁票 / 实发（%）", within),
                ("最终出票", cohort.get("issued")),
                ("正式窗锁票提交（含热身迟入）", m.get("lockedInWindow")), ("正式窗出票（含热身迟入）", m.get("issuedInWindow")),
                ("成功查见锁票 P99", m.get("visibleLockMs")), ("成功锁票事务 P99", m.get("lockTxnMs")),
                ("购票入口 P99", m.get("entryMs")), ("成功付款发起至出票 P99", m.get("firstPayToIssueMs")),
                ("验票 P99", m.get("checkIn", {}).get("latencyMs")),
                ("锁票排空毫秒", m.get("lockDrainMs")),
                ("保护暂停次数", len(pauses) if (pauses := m.get("pauses", {}).get("intervals")) is not None else None),
                ("保护暂停毫秒", m.get("pauses", {}).get("milliseconds")),
                ("准入暂停拒绝", m.get("pauses", {}).get("admissionRejected")),
                *((("硬阈值暂停次数", m.get("hardProtection", {}).get("count")),
                   ("硬阈值暂停毫秒", m.get("hardProtection", {}).get("milliseconds")),
                   ("硬阈值暂停拒绝", m.get("hardProtection", {}).get("admissionRejected"))) if group == 3 else (
                   ("库存等待采样命中", m.get("bucketWait", {}).get("samplesWithInventoryWait")),
                   ("库存等待有效采样", m.get("bucketWait", {}).get("usableSamples")),
                   ("库存等待计划采样", m.get("bucketWait", {}).get("plannedSamples")),
                   ("实际锁票并发峰值", m.get("lockCallbacks", {}).get("max")),
                   ("实际锁票并发采样", m.get("lockCallbacks", {}).get("n")),
                   ("实际锁票并发计划采样", m.get("lockCallbacks", {}).get("planned")))),
                ("HTTP 202", m.get("http", {}).get("202/")),
                ("HTTP 503 BUSY", m.get("http", {}).get("503/BUSY")))
    if group == 5:
        return (("实发新 POST", m.get("sent")), *(
            (f"{reason} SQL / 万次新 POST", m.get("sql", {}).get(reason, {}).get("per10000"))
            for reason in ("session", "request", "account")),
                ("202 受理 P99", m.get("acceptedMs")), ("令牌耗尽拒绝 P99", m.get("tokenRejectedMs")))
    balance = m.get("formalBalance", {})
    out = m.get("actualChannelStarts")
    return (("故障窗实发付款 POST", m.get("sent")), ("故障窗实际主动扣款调用", m.get("chargeCalls")),
            ("每万次实际付款 POST 对应的主动扣款调用", m.get("chargePer10000")),
            ("延迟命中且渠道见到的尝试", m.get("channelReceivesForInjected")),
            *(("故障窗主动" + label, out.get(operation, 0) if out is not None else None)
              for operation, label in (("lookup", "查单"), ("close", "关单"), ("refund", "退款"))),
            ("故障窗代理收到回调", (ops.get("mock-callback", 0)
                                     if (ops := m.get("proxyOperationsAndCallbacks")) is not None else None)),
            ("开路区间合计毫秒", m.get("openMsInFault")),
            ("故障名单开路 503", balance.get("local503")),
            ("故障名单首次 504", balance.get("status504")),
            ("故障名单最终渠道实收", balance.get("paid")),
            ("故障名单最终平台确认", balance.get("confirmed")),
            ("故障名单最终出票", balance.get("issued")),
            ("故障名单最终待核实", balance.get("pending")),
            ("故障名单最终待支付", balance.get("awaiting")),
            ("本地开路拒绝 P99", m.get("openRejectLatencyMs")),
            ("所有阶段渠道实收", m.get("drained", {}).get("channelPaid")),
            ("所有阶段平台确认", m.get("drained", {}).get("confirmed")),
            ("所有阶段出票", m.get("drained", {}).get("issued")))


def timestamp_ns(value):
    return round(datetime.fromisoformat(value).timestamp() * 1e9)


def component_events(directory, match):
    return [event for event in platform_events(directory / "component.log", {"versions": [], "exportErrorLines": []})
            if event["event"] in match]


def directed_rows(path):
    rows = list(jsonl(path))
    scenario = path.parent.name.rsplit("-a", 1)[0]
    if scenario == "dual-lock":
        return {
            "原账号组": len(rows), "实际通过业务事务双预查": sum(r["prechecks"] >= 2 for r in rows),
            "真实唯一键冲突": sum(r["uniqueConflicts"] for r in rows),
            "事务内成功扣减": sum(r["successfulDebitsBeforeRollback"] for r in rows),
            "净库存扣减": sum(2 - sum(r["balancesBeforeReturn"]) for r in rows),
            "败方稳定原号": sum(r["loserDecision"] == "ALREADY_ORDERED" for r in rows),
            "HTTP 入口": sum(r["httpEntryAttempts"] for r in rows),
        }
    if scenario == "payment-race":
        return {
            "竞争原单": len(rows), "平台实收（分）": sum(r["received_cents"] for r in rows),
            "渠道夹具资金（分）": sum(r["channelFact"]["receivedCents"] for r in rows),
            "首次确认来源": dict(Counter(r["confirmation_source"] for r in rows)),
            "重复通知回执": dict(Counter(r["repeatCallback"] for r in rows)),
            "全组误返桶数": sum(r["balance"] for r in rows), "出票": sum(r["tickets"] for r in rows),
            "唯一成功事件": sum(r["events"] for r in rows),
        }
    if scenario == "pool-isolation":
        pay = next(r for r in rows if r["lane"] == "payment")
        lo, hi = (timestamp_ns(pay[key]) for key in ("holderStart", "holderEnd"))
        events = [e for e in component_events(path.parent, ("lock_committed", "ticket_issued"))
                  if lo <= e["atNs"] <= hi]
        lock = {r["requestId"] for r in rows if r["lane"] == "lock"}
        issue = {r["orderId"] for r in rows if r["lane"] == "issue"}
        counts = Counter(r["lane"] for r in rows)
        counts["锁票真实提交"] = sum(e.get("requestId") in lock for e in events)
        counts["出票真实提交"] = sum(e.get("orderId") in issue for e in events)
        return dict(counts)
    commits = {e["requestId"]: e["atNs"] for e in component_events(path.parent, ("lock_committed",))}
    if scenario == "mq-confirmation":
        durations = [(commits[r["requestId"]] - timestamp_ns(r["brokerAcceptedAt"])) / 1e6 for r in rows]
    elif scenario == "mq-redelivery":
        durations = [(timestamp_ns(r["consumerCallbacksAfterCommit"][1])
                      - timestamp_ns(r["consumerCallbacksAfterCommit"][0])) / 1e6 for r in rows]
    else:
        durations = [(commits[r["requestId"]] - timestamp_ns(r["consumerCallbacks"][0])) / 1e6 for r in rows]
    return {
        "恢复或重投时长": distribution(durations),
        "读到本次故障位置": sum(r["hit"] for r in rows), "观察到最终原单": sum(bool(r["orderId"]) for r in rows),
        "净库存扣减": sum(2 - r["inventoryAfter"] for r in rows),
        "发布结果": dict(Counter(r["httpStatus"] for r in rows if "httpStatus" in r)),
        "死信最终状态": dict(Counter(r["brokerDeadLetter"]["state"] for r in rows if "brokerDeadLetter" in r)),
    }


def timing_row(attempt):
    phases = loaded(attempt / "deployment-phases.json")
    run = loaded(attempt / "client/run.json")

    def seconds(a, b):
        return (b - a) / 1e9 if type(a) is int and type(b) is int and b >= a else None

    def stage(a, b):
        return seconds(phases.get(a), phases.get(b))

    # 旧回收脚本的临时目录原子改名后保留 inode 的创建时间。
    born = subprocess.run(["stat", "-c", "%W", str(attempt)], text=True, capture_output=True, check=False)
    birth = int(born.stdout) if born.stdout.strip().isdigit() else 0
    retrieved = seconds(birth * 10**9, attempt.stat().st_ctime_ns) if birth else None
    values = [stage("restStart", "restEnd"), seconds(run.get("warmupStartNs"), run.get("stopNs")),
              seconds(run.get("stopNs"), phases.get("driverEnd")), stage("checksStart", "exportEnd"), retrieved]
    return f"| {attempt.name} | " + " | ".join(display(value) for value in values) + " |"


def markdown(group, raw):
    title = identity(group)
    lines = [f"# {title}", "", "本页只汇总本轮新采集并回收的试次。", "",
             "| 原件 | 有效性 | 组件或采集退出 | 业务 | 耗时（秒） |", "| --- | --- | --- | --- | ---: |"]
    originals = []
    # 首批和补测共享原件根目录。首批报告的回执、对照与耗时均只取第一版场次。
    attempts = sorted(path for path in raw.glob("*-a[1-4]")
                      if group not in (3, 4, 5, 6) or path.name.startswith("prerun-")
                      or path.name.startswith(tuple(f"{seed}-" for seed in SEEDS)))
    for attempt in attempts:
        result = loaded(attempt / "decision.json")
        valid = result.get("valid")
        exit_path = attempt / "exit.status"
        exit_status = exit_path.read_text().strip() if exit_path.is_file() else "—"
        start, end = result.get("startedNs"), result.get("finishedNs")
        seconds = (end - start) / 1e9 if start and end else None
        if "businessPass" not in result or result["businessPass"] is None:
            business = "—"
        else:
            business = "通过" if result["businessPass"] else "待按原号核账"
        lines.append(f"| [`{attempt.name}`](raw/{attempt.name}/decision.json) | "
                     f"{'有效' if valid else '无效'} | {exit_status} | {business} | {display(seconds)} |")
        if valid and (attempt / "originals.jsonl").exists():
            counts = directed_rows(attempt / "originals.jsonl")
            fields = "，".join(f"{k} {json.dumps(v, ensure_ascii=False)}" for k, v in counts.items())
            originals.append(f"- {fields}。 [逐原号](raw/{attempt.name}/originals.jsonl)")
    if originals:
        lines += ["", "## 逐原号汇总", "", *originals]
    if group in (3, 4, 5, 6):
        lines += ["", "## 正式配对", "", "| 种子与顺序 | 指标 | A | B | (A−B)/A |",
                  "| --- | --- | ---: | ---: | ---: |", *paired_rows(raw, group),
                  "", "降幅只在 A 大于零且两侧指标均存在时计算。两个独立种子逐对报告。", "",
                  "## 场次分段耗时（秒）", "",
                  "| 场次 | 静置 | 发流窗口 | 停发至驱动结束 | 检查至导出结束 | 本地回收约值 |",
                  "| --- | ---: | ---: | ---: | ---: | ---: |",
                  *(timing_row(attempt) for attempt in attempts if attempt.name[0].isdigit()), "",
                  "发流为冻结的预热、正式和低谷窗口。实际送达及各分路迟发见每场报告。回收约值来自目标文件系统的目录创建秒与原子归档时的元数据时间。"]
    return "\n".join(lines) + "\n"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("group", type=int, choices=GROUPS)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    result = markdown(args.group, ROOT / "eval" / identity(args.group) / "raw")
    if args.output:
        args.output.write_text(result)
    else:
        print(result, end="")


if __name__ == "__main__":
    main()
