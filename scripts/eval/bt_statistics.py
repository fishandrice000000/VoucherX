#!/usr/bin/env python3
"""仅从 thinkpad 本机已回收的原件复算各场，列出计数、分位数、分组和配对。"""

import argparse
from collections import Counter, defaultdict
import json
import os
from pathlib import Path
import sys
import tempfile

from bt_plan import LEGACY_MATRIX
from bt_score import Round
from bt_score_compare import compare

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "remote-test"))
from bt_archive import verify_files

META = ("batch", "trial", "group", "kind", "arm", "condition", "seed", "case")
STAGES = (
    "plannedNs",
    "sentNs",
    "serverFirstReceivedNs",
    "acceptedNs",
    "lockCommitNs",
    "firstPaymentSentNs",
    "paidNs",
    "confirmedNs",
    "issuedNs",
    "issueCommitNs",
    "seenLockNs",
    "seenTicketNs",
)


def discover(root):
    """一次访问每个物理原件目录；包括缺 trial 的已结束作业。"""
    if not root.is_dir():
        return [root]
    if (root / "trial.json").is_file():
        return [root]
    rounds = {p.parent.resolve() for p in root.rglob("trial.json")}
    for p in root.rglob("exit.status"):
        job = p.parent.resolve()
        if (job / "task.log").is_file() and not any(r == job or r.parent == job for r in rounds):
            rounds.add(job)
    return sorted(rounds) or [root]


def input_sources(roots, campaign):
    selected = {}
    attempts = []
    if campaign:
        state = json.loads(campaign.read_text())
        for entry in state["attempts"]:
            path = entry.get("archive") or entry.get("partialArchive")
            observed = {
                k: entry.get(k) for k in ("key", "index", "attempt", "token", "status", "job", "actualKind")
            }
            observed["source"] = path
            observed["matrixSize"] = state.get("matrixSize", LEGACY_MATRIX)
            attempts.append(observed)
            if path:
                for source in discover(Path(path).resolve()):
                    if source in selected:
                        raise ValueError(f"多个任务占用同一原件目录 {source}")
                    selected[source] = observed
    for root in roots:
        for source in discover(root.resolve()):
            selected.setdefault(source, None)
    if not selected and not attempts:
        raise ValueError("没有可汇总的场次或任务")
    return selected, attempts


def quantiles(metrics, path=()):
    """只抽取具备分位数口径的字典，不遍历逐号原始值数组。"""
    if not isinstance(metrics, dict):
        return
    if {"n", "p50", "p99", "max"} <= metrics.keys():
        yield ("/".join(path), metrics)
        return
    for name, obj in metrics.items():
        if isinstance(obj, dict):
            yield from quantiles(obj, (*path, str(name)))


def compact(report, source):
    rows = report["originals"].values()
    stages = defaultdict(Counter)
    m = report["metrics"]
    fields = STAGES
    if m.get("environment", {}).get("outcomeStore") == "ticket_order":
        fields = tuple("mqAcceptedNs" if field == "acceptedNs" else field for field in STAGES) + ("dbDecidedNs",)
    for row in rows:
        if row.get("phase") is not None:
            for k in fields:
                stages[row["phase"]][k] += int(row.get(k) is not None)
    traffic = {}
    for name, group in report["traffic"].items():
        traffic[name] = {
            **{k: group[k] for k in ("planned", "sent", "serverReceived", "responses", "lagMs")},
            "noResponse": len(group["noResponse"]),
            "omitted": len(group["omitted"]),
        }
    counts = {
        k: {
            "passed": report[k]["pass"],
            "issueCounts": dict(Counter(i["issue"] for i in report[k]["issues"])),
        }
        for k in ("measurement", "business")
    }
    lat = m.get("latencyMs", {})
    trial = {k: report["trial"].get(k) for k in META}
    return dict(
        source=str(source),
        trial=trial,
        inputHash=report["inputHash"],
        **counts,
        performance=report["performance"],
        traffic=traffic,
        stages=stages,
        ledgerCounts={k: v for k, v in report["business"]["ledger"].items() if isinstance(v, int)},
        exceptions={
            k: len(lat[k])
            for k in (
                "unknownAccepted",
                "undrained",
                "missingCommitBoundary",
                "afterInputPaymentIds",
                "paidButNeverSeen",
            )
            if k in lat
        },
        overWindow={k: len(v) for k, v in m.get("overWindow", {}).items()},
        paymentFulfillment={
            phase: {k: (len(v) if isinstance(v, list) else v) for k, v in values.items()
                    if not isinstance(v, dict)}
            for phase, values in m.get("paymentFulfillment", {}).items()
        },
        quantiles=dict(quantiles(m)),
        phaseDurationsMs=m.get("phaseDurationsMs", {}),
    )


def pairing_report(report):
    # 留下既有配对器使用的数值与身份字段，使整批汇总内存独立于前面各场的原号数。
    from bt_score_compare import METRICS, value

    metrics = {"environment": report["metrics"].get("environment")}
    paths = list(METRICS.values())
    paths.extend(("sqlReads", reason, "per10000") for reason in ("session", "request", "account"))
    for lane in ("pending-get", "issued-get"):
        paths.extend([("fallback", lane, "correctRate"), ("fallback", lane, "correctMs", "p99")])
    for path in paths:
        branch = metrics
        for name in path[:-1]:
            branch = branch.setdefault(name, {})
        branch[path[-1]] = value(report["metrics"], *path)
    return {
        "trial": report["trial"],
        "inputHash": report["inputHash"],
        "metrics": metrics,
        "measurement": {"pass": report["measurement"]["pass"]},
        "business": {"pass": report["business"]["pass"]},
        "performance": {"verdict": report["performance"]["verdict"]},
    }


def group_counts(rounds):
    grouped = defaultdict(list)
    for row in rounds:
        t = row["trial"]
        grouped[t["batch"], t["condition"], t["kind"], t["arm"]].append(row)
    out = []
    for (batch, condition, kind, arm), rows in sorted(grouped.items()):
        issues = {}
        for name in ("business", "measurement"):
            counts = Counter()
            for row in rows:
                counts.update(row[name]["issueCounts"])
            issues[name] = dict(counts)
        out.append(
            dict(
                batch=batch,
                condition=condition,
                kind=kind,
                arm=arm,
                rounds=len(rows),
                measurementValid=sum(r["measurement"]["passed"] for r in rows),
                businessPass=sum(r["business"]["passed"] for r in rows),
                issues=issues,
                performance=dict(Counter(r["performance"]["verdict"] for r in rows)),
            )
        )
    return out


def summarize(selected, attempts):
    rounds, pairs, errors = [], [], []
    for source, attempt in selected.items():
        trial = {}
        try:
            trial = json.loads((source / "trial.json").read_text())
            checked = verify_files(source)
            manifest = json.loads((source / "sha256.json").read_text())
            actual = {
                str(p.relative_to(source))
                for p in source.rglob("*")
                if p.is_file() and p.name != "sha256.json"
            }
            if not checked or set(manifest) != actual:
                raise ValueError("SHA-256 清单与原件文件集合不一致")
            # 归档输出本身可能包含旧版 report.json；始终重新从记录构造。
            report = Round(source).build()
            exit_status = int((source / "exit.status").read_text().strip())
            if exit_status:
                report["measurement"]["pass"] = False
                report["measurement"]["issues"].append({"issue": "nonzero-trial-exit", "ids": [exit_status]})
            row = compact(report, source)
            row.update(verifiedFiles=checked, exitStatus=exit_status, attempt=attempt)
            rounds.append(row)
            if trial["kind"] in ("formal", "rerun") and (attempt is None or attempt["status"] == "archived"):
                pair = pairing_report(report)
                if attempt:
                    # replan 已逐项核过归档选择，按本次计划的完整对数汇总。
                    pair["matrixSize"] = attempt["matrixSize"]
                pairs.append(pair)
            del report
        except (OSError, ValueError, TypeError, KeyError, IndexError, ArithmeticError) as e:
            errors.append(
                dict(
                    source=str(source),
                    trial={k: trial.get(k) for k in META} if isinstance(trial, dict) else {},
                    attempt=attempt,
                    error=f"{type(e).__name__}: {e}",
                )
            )
    return {
        "schema": 1,
        "attempts": attempts,
        "rounds": rounds,
        "incomplete": errors,
        "groups": group_counts(rounds),
        "pairing": compare(pairs),
    }


def table(head, rows):
    def cell(x):
        if x is None:
            return "—"
        return str(x).replace("|", "\\|").replace("\n", " ")

    return ["| " + " | ".join(map(cell, row)) + " |" for row in [head, ["---"] * len(head), *rows]]


def markdown(stats):
    rows = stats["rounds"]

    def issue_text(counts):
        return "、".join(f"{k} × {v}" for k, v in sorted(counts.items())) or "0"

    sections = []

    def section(title, head, records):
        sections.extend(["", f"## {title}", "", *table(head, records)])

    sections.append("# BeThere 试次统计")
    sections.append(
        f"\n复算 {len(rows)} 场，缺少原件或无法复算 {len(stats['incomplete'])} 场。分位数逐场列出，单位按指标名。"
    )
    section(
        "按批次、条件、类型和档位分组",
        ["批次", "条件", "类型", "档位", "场数", "计量有效", "业务通过", "计量问题条数", "业务问题条数"],
        [
            [
                g["batch"],
                g["condition"],
                g["kind"],
                g["arm"],
                g["rounds"],
                g["measurementValid"],
                g["businessPass"],
                issue_text(g["issues"]["measurement"]),
                issue_text(g["issues"]["business"]),
            ]
            for g in stats["groups"]
        ],
    )
    section(
        "试次",
        [
            "编号",
            "批次",
            "场",
            "类型",
            "条件",
            "档位",
            "计量有效",
            "业务通过",
            "性能判定",
            "主库已受理",
            "渠道实收笔数",
            "票数",
            "原件目录",
        ],
        [
            [
                i,
                r["trial"]["batch"],
                r["trial"]["trial"],
                r["trial"]["kind"],
                r["trial"]["condition"],
                r["trial"]["arm"],
                r["measurement"]["passed"],
                r["business"]["passed"],
                r["performance"]["verdict"],
                *(r["ledgerCounts"].get(k) for k in ("accepted", "channelPayments", "tickets")),
                r["source"],
            ]
            for i, r in enumerate(rows, 1)
        ],
    )
    section(
        "动作分母",
        ["编号", "阶段及动作", "计划", "起发", "平台收件", "回包", "漏发", "未获回包"],
        [
            [
                i,
                name,
                *(g[k] for k in ("planned", "sent", "serverReceived", "responses", "omitted", "noResponse")),
            ]
            for i, r in enumerate(rows, 1)
            for name, g in sorted(r["traffic"].items())
        ],
    )
    fulfillment = [
        [i, phase, *(values[k] for k in ("paymentSent", "channelPaid", "paidAndIssued",
                                         "sentWithoutTicket", "paidWithoutTicket", "missingIssueCommit"))]
        for i, r in enumerate(rows, 1)
        for phase, values in r.get("paymentFulfillment", {}).items()
    ]
    if fulfillment:
        section("付款与出票", ["编号", "购票阶段", "付款实发原单", "渠道实收", "实收且出票",
                            "付款后无票", "实收后无票", "已出票缺提交事件"], fulfillment)
    section(
        "逐场分位数",
        ["编号", "指标", "N", "P50", "P99", "最大", "超门槛数"],
        [
            [i, name, *(v.get(k) for k in ("n", "p50", "p99", "max", "over"))]
            for i, r in enumerate(rows, 1)
            for name, v in sorted(r["quantiles"].items())
        ],
    )
    section(
        "配对",
        ["矩阵场数", "批次", "匹配组", "条件", "指定顺序", "状态", "实有试次"],
        [
            [
                g["matrixSize"],
                g["batch"],
                g["group"],
                g["condition"],
                " → ".join(g["expectedOrder"]),
                g["status"],
                ", ".join(str(o["trial"]) + " " + o["arm"] for o in g["observations"]),
            ]
            for g in stats["pairing"]["groups"]
        ],
    )
    section(
        "同组差值",
        ["矩阵场数", "批次", "匹配组", "指标", "基准档", "对照档", "基准值", "对照值", "差", "变化率 %"],
        [
            [
                g["matrixSize"],
                g["batch"],
                g["group"],
                k,
                p["referenceArm"],
                p["comparisonArm"],
                v["reference"],
                v["comparison"],
                v["difference"],
                v["changePercent"],
            ]
            for g in stats["pairing"]["groups"]
            for p in g["comparisons"]
            for k, v in p["metrics"].items()
            if isinstance(v, dict)
        ],
    )
    section(
        "逐场问题",
        ["编号", "计量问题及条数", "业务问题及条数"],
        [
            [i, issue_text(r["measurement"]["issueCounts"]), issue_text(r["business"]["issueCounts"])]
            for i, r in enumerate(rows, 1)
        ],
    )
    section(
        "匹配组差值中位数",
        ["矩阵场数", "批次", "条件", "基准档", "对照档", "指标", "有效匹配组数", "差值中位数"],
        [
            [
                s["matrixSize"],
                s["batch"],
                s["condition"],
                s["referenceArm"],
                s["comparisonArm"],
                k,
                v["pairs"],
                v["medianDifference"],
            ]
            for s in stats["pairing"]["summary"]
            for k, v in s["metrics"].items()
        ],
    )
    if stats["incomplete"]:
        section("无法复算", ["原件目录", "原因"], [[e["source"], e["error"]] for e in stats["incomplete"]])
    if stats["attempts"]:
        section(
            "协调器任务",
            ["步骤", "尝试", "状态", "作业", "归档目录"],
            [[a[k] for k in ("key", "attempt", "status", "job", "source")] for a in stats["attempts"]],
        )
    return "\n".join(sections) + "\n"


def save(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile("w", encoding="utf-8", dir=path.parent, delete=False) as tmp:
        try:
            tmp.write(data)
            tmp.flush()
            os.replace(tmp.name, path)
        finally:
            Path(tmp.name).unlink(missing_ok=True)


def main(argv=None):
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("sources", nargs="*", type=Path, help="一个或多个已回收的试次、任务、批次目录")
    cli.add_argument("--campaign", type=Path, help="本机协调器 campaign.json")
    cli.add_argument("--json", required=True, type=Path)
    cli.add_argument("--markdown", required=True, type=Path)
    args = cli.parse_args(argv)
    selected, attempts = input_sources(args.sources, args.campaign)
    output = [args.json.resolve(), args.markdown.resolve()]
    protected = set(selected)
    for source in selected:
        protected.update(p for p in source.parents if p.name == "raw" or (p / "selection.json").is_file())
    if args.campaign:
        protected.add(args.campaign.resolve().parent)
    if len(set(output)) != 2 or any(p.is_relative_to(root) for p in output for root in protected):
        cli.error("统计输出须为两个独立路径，且位于原件和协调器状态目录之外")
    result = summarize(selected, attempts)
    save(output[0], json.dumps(result, ensure_ascii=False, indent=2, default=str) + "\n")
    save(output[1], markdown(result))


if __name__ == "__main__":
    main()
