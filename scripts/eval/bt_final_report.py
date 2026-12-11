"""Summarize the new final attempts in their own seven archive directories."""

import argparse
from collections import Counter
import json
from pathlib import Path

from bt_final_plan import GROUPS, ORDER, identity
from bt_score import jsonl

ROOT = Path(__file__).resolve().parents[2]


def loaded(path):
    return json.loads(path.read_text()) if path.is_file() else {}


def display(value):
    return "—" if value is None else f"{value:.3f}" if isinstance(value, float) else str(value)


def quantile(d):
    return f"{display(d.get('p99'))} ms（N={d.get('n', 0)}）" if d else "—"


def reduction(a, b):
    return f"{100 * (a - b) / a:.2f}%" if a and b is not None else "—"


def paired_rows(raw, group):
    chosen = {}
    for seed, arm in ORDER:
        for directory in sorted(raw.glob(f"{seed}-{arm.lower()}-a*")):
            if loaded(directory / "decision.json").get("valid"):
                report = loaded(directory / "report.json")
                if report.get("valid"):
                    chosen[seed, arm] = (directory.name, report["pairInputHash"], report["metrics"])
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


def observations(group, m):
    if group in (3, 4):
        cohort = m.get("cohort", {})
        return (("正式实发", cohort.get("sent")), ("最终锁票", cohort.get("locked")),
                ("5 秒内查见锁票", cohort.get("visibleWithin5s")), ("最终出票", cohort.get("issued")),
                ("正式窗锁票提交（含热身迟入）", m.get("lockedInWindow")), ("正式窗出票（含热身迟入）", m.get("issuedInWindow")),
                ("成功查见锁票 P99", m.get("visibleLockMs")), ("成功锁票事务 P99", m.get("lockTxnMs")),
                ("购票入口 P99", m.get("entryMs")), ("成功付款发起至出票 P99", m.get("firstPayToIssueMs")),
                ("保护暂停毫秒", m.get("pauses", {}).get("milliseconds")),
                ("准入暂停拒绝", m.get("pauses", {}).get("admissionRejected")),
                ("库存等待采样命中", m.get("bucketWait", {}).get("samplesWithInventoryWait")))
    if group == 5:
        return (("实发新 POST", m.get("sent")), *(
            (f"{reason} SQL / 万次新 POST", m.get("sql", {}).get(reason, {}).get("per10000"))
            for reason in ("session", "request", "account")),
                ("202 受理 P99", m.get("acceptedMs")), ("令牌耗尽拒绝 P99", m.get("tokenRejectedMs")))
    return (("故障窗实发付款 POST", m.get("sent")), ("故障窗实际主动扣款调用", m.get("chargeCalls")),
            ("每万次实际付款 POST 对应的主动扣款调用", m.get("chargePer10000")),
            ("延迟命中且渠道见到的尝试", m.get("channelReceivesForInjected")),
            ("所有阶段渠道实收", m.get("drained", {}).get("channelPaid")),
            ("所有阶段平台确认", m.get("drained", {}).get("confirmed")),
            ("所有阶段出票", m.get("drained", {}).get("issued")))


def directed_rows(path):
    rows = list(jsonl(path))
    name = path.parent.name.split("-a")[:-1]
    scenario = "-a".join(name)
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
        return dict(Counter(r["lane"] for r in rows))
    return {
        "读到本次故障位置": sum(r["hit"] for r in rows), "观察到最终原单": sum(bool(r["orderId"]) for r in rows),
        "净库存扣减": sum(2 - r["inventoryAfter"] for r in rows),
        "发布结果": dict(Counter(r["httpStatus"] for r in rows if "httpStatus" in r)),
        "死信最终状态": dict(Counter(r["brokerDeadLetter"]["state"] for r in rows if "brokerDeadLetter" in r)),
    }


def markdown(group, raw):
    title = identity(group)
    lines = [f"# {title}", "", "本页只汇总本轮新采集并回收的试次。", "",
             "| 原件 | 有效性 | 组件或采集退出 | 业务 | 耗时（秒） |", "| --- | --- | --- | --- | ---: |"]
    originals = []
    for attempt in sorted(raw.glob("*-a[1-4]")):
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
                  "", "降幅只在 A 大于零且两侧指标均存在时计算。两个独立种子逐对报告。"]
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
