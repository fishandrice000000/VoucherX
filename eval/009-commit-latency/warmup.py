"""009-3 预热实发量对照。009-2 在两对以内取得证据后，可另起一次 A/B，无重试。"""

import argparse
from bisect import bisect_left
from copy import deepcopy
import json
import os
from pathlib import Path
import re
from runpy import run_path
import signal
import time
import tomllib

from chain_review import review_chain
from diagnosis import review_diagnosis
from report import config_digest, parent_directory, read, receipt_digest, replay
import redo_timing
from windows import analyze_window


HERE = Path(__file__).resolve().parent
RUN = run_path(str(HERE / "run.py"))
ARMS = {"half": .5, "quarter": .25}
TOLERANCE_S = 3
PAIR_DIR = "pair-01"


def prepare(out):
    if any((out / name).exists() for name in ("schedule.json", "pairs.json", PAIR_DIR)):
        raise FileExistsError(f"009-3 目录已使用 {out}")
    source = tomllib.loads(RUN["BASELINE"].read_text())
    source["app"][RUN["CONCURRENCY"]] = 18
    source["observation"].update(commit_pairing_scope="target_window", group_commit_chain=True)
    source["observation"]["probes"]["commit_details"] = True
    source["batch"].update(sequence=list(ARMS), repeat=1, retry_invalid_per_round=0, retry_invalid_total=0)
    source["rounds"] = [{"name": arm, "measurement": {"warmup_claim_rate_ratio": ratio}} for arm, ratio in ARMS.items()]
    folder = out / PAIR_DIR
    folder.mkdir(parents=True)
    path = folder / "input.toml"
    path.write_text(RUN["ARCHIVE"]["toml_text"](source))
    schedule = {"experiment": "009-3", "max_pairs": 1, "pair": PAIR_DIR, "arms": ARMS,
                "input_sha256": RUN["digest"](path), "window_tolerance_s": TOLERANCE_S}
    RUN["save"](out / "schedule.json", schedule)
    return schedule


def file_family(name):
    """保留等待文件的路径和类别，将每次轮转后改变的 redo/binlog 文件编号归一。"""
    if not name:
        return ""
    return re.sub(r"(#ib_redo)\d+|(binlog\.)\d+$", lambda m: m[1] or m[2], name)


def resource_key(resource):
    kind = resource["kind"]
    if kind == "runnable_off_cpu":
        return kind
    path = (resource.get("path_at_both_snapshots") or resource.get("object_name")
            or resource.get("mysql_file_evidence", {}).get("object_name"))
    return f"{kind}/{resource.get('operation', '')}/{file_family(path)}" if path else ""


def fingerprints(chain):
    """用已证明的等待种类、文件类别和操作比较独立轮次，排除瞬时 PID、地址等身份。"""
    result = set()
    if chain.get("decision") != "sufficient":
        return result
    for item in chain.get("chains", []):
        kind = item["kind"]
        if kind == "redo_governor_resource_chain":
            redo = chain.get("redo", {})
            if redo.get("evidence_sufficient") and redo["decision"] == "sufficient" and redo.get("chains"):
                # evaluate() 在第一条达标链返回，之前的候选没有达到验收条件。
                proven = redo["chains"][-1]
                objects = set()
                for op in proven["operations"]:
                    identity = op.get("identity") or {}
                    if (identity.get("kind") == "ext4_directory_brackets_inode" and
                            identity["name"] == "/var/lib/mysql/#innodb_redo" and op["operation"] == "fsync"):
                        objects.add("redo_directory_fsync")
                    elif (identity.get("kind") in ("fd_during_sync", "directory_brackets_inode")
                          and re.fullmatch(r"#ib_redo[0-9]+(?:_tmp)?", identity["name"])
                          and op["operation"] in ("fsync", "fdatasync")):
                        objects.add("redo_regular_file_sync")
                if objects:
                    key = (kind, "MYSQL_BIN_LOG::LOCK_log", "MYSQL_BIN_LOG::COND_done", *sorted(objects))
                    moves = proven.get("redo_renames", {})
                    if moves.get("verified"):
                        # 一个确认的回收包含同 inode 的两次配对 rename，归一轮转编号，保留个数。
                        key += (f"verified_two_step_recycled_inodes={moves['verified_recycled_inode_count']}",)
                    result.add(key)
        elif kind == "shared_object_waker_resource":
            resource = resource_key(item["leader_resource"])
            if resource:
                result.add((kind, item["name"], resource))
        elif kind == "overlapping_direct_file_operations":
            operations = [resource_key(dict(w, kind="mysql_file_operation")) for w in item["waits"]]
            if all(operations):
                result.add((kind, *sorted(operations)))
        elif kind == "overlapping_direct_os_intervals":
            operations = [resource_key(member["resource"]) for member in item["members"]]
            if all(operations):
                result.add((kind, *sorted(operations)))
    return result


def same_fingerprints(source, half, quarter):
    """以等待链和同步对象匹配。三轮都看到同 inode 的双步回收时再报告共见的操作。"""
    groups = [set(map(tuple, values)) for values in (source, half, quarter)]
    redo = "redo_governor_resource_chain"
    if not any(key[0] == redo for key in groups[0]):
        return set.intersection(*groups)
    by_resource = []
    for rows in groups:
        tags = {}
        for key in rows:
            if key[0] != redo:
                continue
            has_rename = key[-1].startswith("verified_two_step_recycled_inodes=")
            base = key[:-1] if has_rename else key
            tags[base] = key[-1] if has_rename else None
        by_resource.append(tags)
    matched = set()
    for base in set.intersection(*(set(m) for m in by_resource)):
        observations = [m[base] for m in by_resource]
        if all(tag is not None and int(tag.split("=")[1]) > 0 for tag in observations):
            matched.add((*base, "verified_two_step_same_inode_recycling"))
        else:
            matched.add(base)
    return matched


def prerequisite(archive):
    result = replay(archive)
    summary = result["summary"]
    ordinary = (summary.get("job_status"), summary.get("job_exit_status")) == ("completed", 0)
    supplemental = (summary.get("supplemental_evidence") is True and summary.get("started_pairs") == 2
                    and (summary.get("job_status"), summary.get("job_exit_status")) == ("stopped", 147))
    if (summary.get("experiment") != "009-2" or summary.get("review_errors") or summary.get("decision") != "sufficient"
            or not (ordinary or supplemental) or summary["started_pairs"] not in (1, 2)):
        raise ValueError("009-3 需要 009-2 在最多两对内完成、退出 0 且原始证据复算充足")
    diagnosis = result["pairs"][-1]["trials"]["diagnosis"]
    found = fingerprints(diagnosis["chain"])
    if not found:
        raise ValueError("009-2 缺少可跨轮核对的已证实等待指纹")
    return {"started_pairs": summary["started_pairs"], "receipt_sha256": receipt_digest(archive),
            "acceptance": "supplemental_evidence" if supplemental else "original_evidence",
            "original_job_status": summary["job_status"], "original_exit_status": summary["job_exit_status"],
            "fingerprints": sorted(map(list, found)), "resumptions": summary.get("resumptions", []),
            "reference_settings": {k: diagnosis["settings"][k] for k in
                                   ("logical_sha256", "common_configuration_sha256", "jar_sha256", "agent_sha256")}}


def examine(archive, row):
    """从实际输入、进程、容器和逐次原始回执核对该组，再独立定位其终态慢窗。"""
    name = row["template"]
    trial = archive / PAIR_DIR / "report" / row["directory"]
    work = trial / "report" / name
    env = read(work.parent / "environment.json")
    plan = read(trial / "input-plan.json")
    summary = read(work / "steady-summary.json")
    app = read(work / "app-config.json")
    with (work / "mysql-commits.jsonl").open() as stream:
        setup = json.loads(stream.readline())
    measure, load = plan["measurement"], plan["load"]
    fields = (load["claim_rate"], load["redemption_rate"], measure["warmup_seconds"], measure["warmup_low_rate_seconds"],
              measure["steady_seconds"], measure["warmup_claim_rate_ratio"], summary["consumer"])
    if (fields != (175, 10, 90, 45, 180, ARMS[name], 18) or summary["round"] != name
            or summary["measurement"] != measure or summary["invalid"] or summary["failures"]
            or setup.get("group_commit_chain") is not True or setup.get("wait_clock") != "sleep_condition"
            or plan["observation"].get("group_commit_chain") is not True or plan["probes"]["commit_details"] is not True
            or plan["probes"] != summary["probes"] or env["rounds"][name] != plan
            or any(app.get(k) != v for k, v in plan.items())
            or app["app"].get("voucherx.observation.pool-commit-details") is not True
            or read(work / "observed-config.json")["grant_consumer_concurrency"] != 18
            or int((trial / "exit.status").read_text()) != 0 or row["exit_status"] or row["invalid"] or row["failures"]
            or not row["business_passed"] or not (row["logical_sha256"] == summary["logical_sha256"] == plan["logical_sha256"])
            or not (config_digest(plan) == row["configuration_sha256"] == row["observed_configuration_sha256"])):
        raise ValueError(f"{name} 的生效配置、计量、业务或诊断探针与冻结输入不符")
    masks = {k.rsplit("-", 1)[-1]: v["effective_cpus"] for k, v in
             read(work.parent / "observed-services.json")["cpu"]["containers"].items()}
    masks.update(app=app["cpu"]["effective_cpus"], driver=env["cpu"]["driver"]["effective_cpus"],
                 collector=read(work.parent / "collector" / name / "runtime.json")["effective_cpus"])
    if masks != {**dict.fromkeys(("app", "redis", "mysql", "namesrv", "broker"), "4-7"),
                  "driver": "8-9", "collector": "10-11"}:
        raise ValueError(f"{name} 的实际 CPU 掩码不符")
    reference = {**plan, "observation": {k: v for k, v in plan["observation"].items() if k != "group_commit_chain"}}
    reference_settings = {"common_configuration_sha256": config_digest(reference), "logical_sha256": plan["logical_sha256"],
                          "jar_sha256": env["jar_sha256"], "agent_sha256": env["agent_sha256"]}
    common = deepcopy(plan)
    del common["measurement"]["warmup_claim_rate_ratio"], common["logical_sha256"]
    common.update(jar_sha256=env["jar_sha256"], agent_sha256=env["agent_sha256"])
    window = analyze_window(work)
    diag = review_diagnosis(work, window)
    chain = review_chain(work, window, diag)
    sent = sorted(float(r["start_s"]) - measure["warmup_seconds"] for r in read(work / "responses.json")
                  if r["kind"] == "claim" and r["sent"])
    return ({"redo_recycling_event": redo_timing.measure(work, window, sent),
             "reference_settings": reference_settings, "common_sha256": config_digest(common), "logical_sha256": plan["logical_sha256"],
             "warmup_actual_claims": bisect_left(sent, 0), "window": window, "chain": chain,
             "diagnosis_evidence_sufficient": diag["evidence_sufficient"],
             "fingerprints": sorted(map(list, fingerprints(chain)))}, sent)


def comparison(arms, quarter_sent, source):
    a, b = arms["half"], arms["quarter"]
    if a["reference_settings"] != source["reference_settings"]:
        raise ValueError("参照组与上游诊断组的制品、配置或完整请求计划不符")
    if a["common_sha256"] != b["common_sha256"] or a["logical_sha256"] == b["logical_sha256"]:
        raise ValueError("两组必须除预热速率和对应请求计划外均一致")
    if a["warmup_actual_claims"] <= b["warmup_actual_claims"]:
        raise ValueError("实测预热量未形成预期方向的干预")
    matched = same_fingerprints(source["fingerprints"], a["fingerprints"], b["fingerprints"])
    recycling = {}
    for name, item in (("source_009_2", source), *arms.items()):
        recycling[name] = next((int(key[-1].split("=")[1]) for key in item["fingerprints"]
                                if key[-1].startswith("verified_two_step_recycled_inodes=")), None)
    outcome = {"decision": "inconclusive", "verified_recycled_inode_counts": recycling, "warmup_claim_delta": b["warmup_actual_claims"] - a["warmup_actual_claims"],
               "common_fingerprints": sorted(map(list, matched)), "tolerance_s": TOLERANCE_S, "pairs": 1}
    blind = {name: arm["chain"]["reason"] for name, arm in arms.items() if arm["chain"]["decision"] == "blind_spot"}
    if blind:
        return {**outcome, "decision": "instrumentation_blind_spot", "reasons_by_arm": blind}
    if not matched or not all(r["diagnosis_evidence_sufficient"] and r["window"].get("target") for r in (a, b)):
        return {**outcome, "reason": "缺少两个独立目标窗或三轮共同的已证实等待指纹"}
    def position(arm):
        w = arm["window"]
        return (w["target"]["cluster_start_ns"] - w["steady_start_ns"]) / 1e9, w["target"]["cumulative_sent"]
    t0, n0 = position(a)
    t1, n1 = position(b)
    if not 0 < n0 < len(quarter_sent):
        return {**outcome, "reason": "低预热组没有覆盖参照累计量"}
    # “已发 n 笔”覆盖第 n 笔至第 n+1 笔的间隙。提前或滞后分别保留。
    interval = quarter_sent[n0 - 1:n0 + 1]
    count_error = max(interval[0] - t1, 0, t1 - interval[1])
    time_error = abs(t1 - t0)
    count_ok, time_ok = count_error <= TOLERANCE_S, time_error <= TOLERANCE_S
    separated = max(interval[0] - t0, 0, t0 - interval[1]) > 2 * TOLERANCE_S
    if separated and count_ok != time_ok:
        outcome["decision"] = "supports_cumulative_count" if count_ok else "supports_elapsed_time"
    return {**outcome, "count_prediction_interval_s": interval, "elapsed_prediction_s": t0,
            "observed_quarter_s": t1, "count_prediction_error_s": count_error, "elapsed_prediction_error_s": time_error,
            "cluster_time_delta_s": t1 - t0, "cumulative_claim_delta": n1 - n0,
            "reason": ("两项预测的容差区间相交" if not separated else
                       "仅一项预测吻合" if count_ok != time_ok else "两项预测均吻合或均偏离")}


def analyze(out, source):
    schedule = read(out / "schedule.json")
    if (schedule["experiment"] != "009-3" or schedule["max_pairs"] != 1
            or RUN["digest"](out / PAIR_DIR / "input.toml") != schedule["input_sha256"]):
        raise ValueError("009-3 的冻结配置与调度表不符")
    pair = out / PAIR_DIR
    batch = read(pair / "report/batch-summary.json")
    rows = batch["attempts"]
    if (int((pair / "exit.status").read_text()) or batch["status"] != "completed" or batch["stop_reason"]
            or [row["template"] for row in rows] != list(ARMS) or any(row["retry"] for row in rows)):
        raise ValueError("009-3 未按冻结顺序完成一次双试次对照")
    arms = {}
    for row in rows:
        arms[row["template"]], sent = examine(out, row)
    primary = comparison(arms, sent, source)
    secondary = redo_timing.compare(arms["half"]["redo_recycling_event"], arms["quarter"]["redo_recycling_event"],
                                    sent, TOLERANCE_S)
    return {"experiment": "009-3", "source": source, "comparison": primary,
            "independent_redo_recycling_comparison": secondary, "arms": arms}


def execute(out, job):
    parent = parent_directory(out.parent, job)
    source = prerequisite(parent)
    ancestors = set()
    for link in source["resumptions"]:
        original = parent_directory(out.parent, link["job"])
        if receipt_digest(original) != link["parent_receipts_sha256"]:
            raise ValueError(f"原始任务 {original.name} 与上游恢复链不一致")
        ancestors.add(original.name)
    RUN["check_prior_runs"](out.parent, "009-2", ancestors | {job})
    RUN["check_prior_runs"](out.parent, "009-3")
    prepare(out)
    state = {"experiment": "009-3", "source_job": job, "prerequisite": source, "max_pairs": 1,
             "started_pairs": 1, "pairs": [{"pair": 1, "started_at": time.time()}], "status": "running"}
    RUN["save"](out / "pairs.json", state)
    try:
        code = RUN["run_batch"](out / PAIR_DIR)
        if code:
            raise ValueError(f"通用批次退出码 {code}")
        result = analyze(out, source)
        RUN["save"](out / "review.json", result)
        decision = result["comparison"]["decision"]
        blind = decision == "instrumentation_blind_spot"
        state.update(status="stopped" if blind else "completed", decision=decision)
        return 1 if blind else 0
    except BaseException as error:
        state.update(status="stopped", reason=str(error))
        raise
    finally:
        state["finished_at"] = time.time()
        RUN["save"](out / "pairs.json", state)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument("--prepare", type=Path)
    action.add_argument("--run", action="store_true")
    action.add_argument("--replay", type=Path)
    parser.add_argument("--source-job", help="WSL results 下已完成的 009-2 正式任务名")
    parser.add_argument("--source-archive", type=Path, help="独立回收的 009-2 原始档")
    parser.add_argument("--out", type=Path, help="保存重算报告")
    args = parser.parse_args(argv)
    if args.prepare:
        prepare(args.prepare)
    elif args.run:
        if not args.source_job or not os.environ.get("VOUCHERX_RESULT_DIR"):
            parser.error("实测需要 start-job.sh 和 --source-job")
        return execute(Path(os.environ["VOUCHERX_RESULT_DIR"]).resolve(), args.source_job)
    else:
        if not args.source_archive or not args.out:
            parser.error("回放需要 --source-archive 和 --out")
        state = read(args.replay / "pairs.json")
        source = prerequisite(args.source_archive)
        blind = state.get("decision") == "instrumentation_blind_spot"
        if (state["prerequisite"] != source or state["started_pairs"] != 1
                or state["status"] != ("stopped" if blind else "completed")
                or int((args.replay / "exit.status").read_text()) != int(blind)):
            raise ValueError("009-3 的上游依据、额度或终态与回执不符")
        result = analyze(args.replay, source)
        if result["comparison"]["decision"] != state["decision"]:
            raise ValueError("重算与原始比较结论不一致")
        RUN["save"](args.out, result)
        return int(blind)
    return 0


if __name__ == "__main__":
    signal.signal(signal.SIGHUP, RUN["interrupted"])
    signal.signal(signal.SIGTERM, RUN["interrupted"])
    raise SystemExit(main())
