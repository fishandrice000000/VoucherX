"""009-3 预热实发量对照。009-2 在两对以内取得证据后，每次实测只启动一对，总计最多三对六轮，无重试。"""

import argparse
from bisect import bisect_left
from copy import deepcopy
import json
import os
from pathlib import Path
import re
from runpy import run_path
import shutil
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
ORDERS = (("half", "quarter"), ("quarter", "half"), ("half", "quarter"))


def pair_dir(number):
    if number not in (1, 2, 3):
        raise ValueError("009-3 最多三对六轮")
    return f"pair-{number:02d}"


def prepare(out, number=1):
    directory = pair_dir(number)
    if any((out / name).exists() for name in ("schedule.json", "pairs.json", "parents")) or list(out.glob("pair-*")):
        raise FileExistsError(f"009-3 目录已使用 {out}")
    source = tomllib.loads(RUN["BASELINE"].read_text())
    source["app"][RUN["CONCURRENCY"]] = 18
    source["observation"].update(commit_pairing_scope="target_window", group_commit_chain=True)
    source["observation"]["probes"]["commit_details"] = True
    if number > 1:
        source["observation"].update(redo_lsn=True, group_commit_window_start_s=124)
    source["batch"].update(sequence=list(ORDERS[number - 1]), repeat=1, retry_invalid_per_round=0, retry_invalid_total=0)
    source["rounds"] = [{"name": arm, "measurement": {"warmup_claim_rate_ratio": ratio}} for arm, ratio in ARMS.items()]
    folder = out / directory
    folder.mkdir(parents=True)
    path = folder / "input.toml"
    path.write_text(RUN["ARCHIVE"]["toml_text"](source))
    schedule = {"experiment": "009-3", "max_pairs": 3, "max_trials": 6, "pair": directory,
                "order": list(ORDERS[number - 1]), "arms": ARMS,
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


def examine(pair, row, number):
    """从实际输入、进程、容器和逐次原始回执核对该组，再独立定位其终态慢窗。"""
    name = row["template"]
    trial = pair / "report" / row["directory"]
    work = trial / "report" / name
    env = read(work.parent / "environment.json")
    plan = read(trial / "input-plan.json")
    summary = read(work / "steady-summary.json")
    app = read(work / "app-config.json")
    with (work / "mysql-commits.jsonl").open() as stream:
        setup = json.loads(stream.readline())
    with (work / "mysql-chain-current.jsonl").open() as stream:
        current_setup = json.loads(stream.readline())
    from_s = plan["observation"].get("group_commit_window_start_s", 115)
    if (from_s != (115 if number == 1 else 124) or (current_setup.get("type"), current_setup.get("round"),
            current_setup.get("from_s"), current_setup.get("to_s"), current_setup.get("interval_ms"))
            != ("setup", name, from_s, from_s + 30, 25)):
        raise ValueError(f"{name} 生效的组提交观测窗口或密度与冻结值不符")
    measure, load = plan["measurement"], plan["load"]
    fields = (load["claim_rate"], load["redemption_rate"], measure["warmup_seconds"], measure["warmup_low_rate_seconds"],
              measure["steady_seconds"], measure["warmup_claim_rate_ratio"], summary["consumer"])
    if (fields != (175, 10, 90, 45, 180, ARMS[name], 18) or summary["round"] != name
            or summary["measurement"] != measure or summary["invalid"] or summary["failures"]
            or setup.get("group_commit_chain") is not True or setup.get("wait_clock") != "sleep_condition"
            or plan["observation"].get("redo_lsn", False) is not (number > 1)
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
    reference = {**plan, "observation": {k: v for k, v in plan["observation"].items() if k not in ("group_commit_chain", "redo_lsn", "group_commit_window_start_s")}}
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
    auxiliary = {}
    if number > 1:
        from redo_lsn import review as review_lsn
        auxiliary["redo_lsn"] = review_lsn(work, window["run_id"], name, window["lease_steady_start_ns"])
    return ({**auxiliary, "redo_recycling_event": redo_timing.measure(work, window, sent, from_s=from_s),
             "observed_group_commit_window_s": [from_s, from_s + 30],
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


def checked_input(out, number):
    """检查本段自身的冻结顺序与探针，并返回排除两项已批准差异后的完整 TOML。"""
    directory = pair_dir(number)
    order = list(ORDERS[number - 1])
    schedule = read(out / "schedule.json")
    input_file = out / directory / "input.toml"
    legacy = number == 1 and schedule.get("max_pairs") == 1
    if (schedule.get("experiment") != "009-3" or schedule.get("pair") != directory or schedule.get("arms") != ARMS
            or schedule.get("window_tolerance_s") != TOLERANCE_S or RUN["digest"](input_file) != schedule["input_sha256"]
            or not legacy and (schedule.get("max_pairs"), schedule.get("max_trials"), schedule.get("order")) != (3, 6, order)):
        raise ValueError("009-3 的冻结配置与调度表不符")
    cfg = tomllib.loads(input_file.read_text())
    batch = cfg["batch"]
    if (batch.pop("sequence") != order or batch["repeat"] != 1 or batch["retry_invalid_total"] != 0
            or batch["retry_invalid_per_round"] != 0 or batch["cooldown_seconds"] != 60
            or cfg["observation"].pop("redo_lsn", False) is not (number > 1)
            or cfg["observation"].pop("group_commit_window_start_s", 115) != (115 if number == 1 else 124)):
        raise ValueError("顺序、静置间隔、重试额度或两臂的公共观测配置不符")
    return cfg


def analyze(out, source, number=1):
    pair = out / pair_dir(number)
    canonical = config_digest(checked_input(out, number))
    batch = read(pair / "report/batch-summary.json")
    rows = batch["attempts"]
    directories = [r["directory"] for r in rows]
    actual = sorted(str(p.relative_to(pair / "report")) for p in (pair / "report/attempts").iterdir() if p.is_dir())
    if (int((pair / "exit.status").read_text()) or batch["status"] != "completed" or batch["stop_reason"]
            or [r["template"] for r in rows] != list(ORDERS[number - 1]) or any(r["retry"] for r in rows)
            or len(set(directories)) != 2 or sorted(directories) != actual):
        raise ValueError("009-3 未按冻结顺序完成一次双试次对照，或存在额外试次")
    arms, sent = {}, {}
    for row in rows:
        arm = row["template"]
        arms[arm], sent[arm] = examine(pair, row, number)
    primary = comparison(arms, sent["quarter"], source)
    secondary = redo_timing.compare(arms["half"]["redo_recycling_event"], arms["quarter"]["redo_recycling_event"],
                                    sent["quarter"], TOLERANCE_S)
    return {"experiment": "009-3", "pair_number": number, "order": list(ORDERS[number - 1]),
            "common_input_sha256": canonical, "source": source, "comparison": primary,
            "independent_redo_recycling_comparison": secondary, "arms": arms}


def series_summary(reviews):
    """保留每一对的两个独立判读和完整反例。第三对只可能填补已有的测量缺口。"""
    signals = {"business": "comparison", "redo_recycling": "independent_redo_recycling_comparison"}
    consistent = {"supports_elapsed_time", "supports_cumulative_count"}
    conclusions, gaps = {}, []
    for name, field in signals.items():
        outcomes = []
        for r in reviews:
            doc = r[field]
            outcomes.append(doc["decision"])
            if name == "business":
                missing = "count_prediction_interval_s" not in doc
                reason = doc.get("reason") or doc.get("reasons_by_arm")
            else:
                missing = any(doc[a]["decision"] != "measured" for a in ARMS)
                reason = {a: doc[a].get("reason") for a in ARMS if doc[a]["decision"] != "measured"}
            if missing:
                gaps.append({"pair": r["pair_number"], "signal": name, "reason": reason})
        conclusions[name] = {"by_pair": outcomes, "conflict": set(outcomes) >= consistent}
    return {"started_pairs": len(reviews), "started_trials": 2 * len(reviews), "max_pairs": 3, "max_trials": 6,
            "signals": conclusions, "measurement_gaps": gaps, "third_pair_available": len(reviews) == 2 and any(g["pair"] == 2 for g in gaps)}


def stage_digest(out, number):
    names = ("schedule.json", "pairs.json", "exit.status", "review.json",
             f"{pair_dir(number)}/input.toml", f"{pair_dir(number)}/exit.status",
             f"{pair_dir(number)}/report/batch-summary.json")
    return config_digest({name: RUN["digest"](out / name) for name in names})


def read_series(out, source, depth=0):
    """依次从原始试次重算所有正式段；父段是上一任务的不可变本地快照。"""
    if depth >= len(ORDERS):
        raise ValueError("009-3 父任务链超出额度")
    state = read(out / "pairs.json")
    number = state["started_pairs"]
    directory = pair_dir(number)
    schedule = read(out / "schedule.json")
    legacy = number == 1 and schedule.get("max_pairs") == 1
    if (state.get("experiment") != "009-3" or state.get("prerequisite") != source or len(state["pairs"]) != 1
            or state.get("max_pairs") != schedule.get("max_pairs")
            or not legacy and (state.get("max_trials"), state.get("reserved_trials")) != (6, number * 2)
            or [r["pair"] for r in state["pairs"] if "started_at" in r] != [number]):
        raise ValueError("009-3 段回执中的来源或配对计数不符")
    local = {p.name for p in out.glob("pair-*") if p.is_dir()}
    if local != {directory}:
        raise ValueError("段目录包含额外或缺失的配对")
    reviews, history = [], []
    if number == 1:
        if state.get("resume_from") or (out / "parents").exists():
            raise ValueError("首对不应继承其他配对")
    else:
        link = state["resume_from"]
        parent = parent_directory(out / "parents", link["job"])
        if set((out / "parents").iterdir()) != {parent}:
            raise ValueError("父任务快照数量不符")
        earlier = read_series(parent, source, depth + 1)
        if (len(earlier["pairs"]) != number - 1 or link["after_pair"] != number - 1
                or link["parent_sha256"] != stage_digest(parent, number - 1)
                or state.get("source_job") != read(parent / "pairs.json")["source_job"]
                or number == 3 and not (earlier["summary"]["third_pair_available"]
                                        and isinstance(state.get("third_pair_reason"), str) and state["third_pair_reason"].strip())):
            raise ValueError("子任务与上游真实收据、编号或第三对准入依据不一致")
        reviews = earlier["pairs"]
        for previous in reviews:
            previous["source_directory"] = str(parent.relative_to(out) / previous["source_directory"])
        history = [*earlier["lineage"], link]
        if len({r["job"] for r in history}) != len(history):
            raise ValueError("重复父任务")
    result = analyze(out, source, number)
    frozen = read(out / "review.json")
    decision = result["comparison"]["decision"]
    blind = decision == "instrumentation_blind_spot"
    if (state["status"] != ("stopped" if blind else "completed") or int((out / "exit.status").read_text()) != int(blind)
            or decision != state.get("decision") or frozen["comparison"]["decision"] != decision
            or frozen["independent_redo_recycling_comparison"]["decision"] != result["independent_redo_recycling_comparison"]["decision"]
            or state.get("started_trials", number * 2) != number * 2):
        raise ValueError("009-3 原始退出、实际试次数或独立重算的两项判读不一致")
    if reviews and (result["common_input_sha256"] != reviews[0]["common_input_sha256"]
                    or any(result["arms"][arm]["logical_sha256"] != reviews[0]["arms"][arm]["logical_sha256"] for arm in ARMS)):
        raise ValueError("跨对冻结配置或同名试次的业务请求计划改变")
    result["source_directory"] = directory
    reviews.append(result)
    return {"experiment": "009-3", "summary": series_summary(reviews), "lineage": history, "pairs": reviews}


def execute(out, job=None, previous_job=None, third_reason=None):
    prior = parent_directory(out.parent, previous_job) if previous_job else None
    if prior:
        if not (prior / "exit.status").is_file():
            raise ValueError("上一正式任务尚未结束")
        prior_state = read(prior / "pairs.json")
        if prior_state["experiment"] != "009-3" or prior_state["started_pairs"] >= len(ORDERS):
            raise ValueError("上一任务非 009-3 或三对六轮已用完")
        if job is not None and job != prior_state["source_job"]:
            raise ValueError("禁止更换上一段的 009-2 来源")
        job = prior_state["source_job"]
    parent = parent_directory(out.parent, job)
    source = prerequisite(parent)
    ancestors = set()
    for link in source["resumptions"]:
        original = parent_directory(out.parent, link["job"])
        if receipt_digest(original) != link["parent_receipts_sha256"]:
            raise ValueError(f"原始任务 {original.name} 与上游恢复链不一致")
        ancestors.add(original.name)
    RUN["check_prior_runs"](out.parent, "009-2", ancestors | {job})
    number = 1
    allowed = set()
    link = None
    previous = []
    if prior:
        history = read_series(prior, source)
        previous = history["pairs"]
        number = len(previous) + 1
        allowed.add(prior.name)
        for old in history["lineage"]:
            original = parent_directory(out.parent, old["job"])
            if stage_digest(original, old["after_pair"]) != old["parent_sha256"]:
                raise ValueError("旧任务回执与上游快照不一致")
            allowed.add(original.name)
        if number == 3 and not (history["summary"]["third_pair_available"] and (third_reason or "").strip()):
            raise ValueError("第三对需要可补足的实测缺口和本次能获得的具体证据，完整冲突不再补跑")
        link = {"job": prior.name, "after_pair": number - 1, "parent_sha256": stage_digest(prior, number - 1)}
    if number != 3 and third_reason is not None:
        raise ValueError("第三对原因仅用于从第二对接续")
    RUN["check_prior_runs"](out.parent, "009-3", allowed)
    prepare(out, number)
    if prior:
        if checked_input(out, number) != checked_input(prior, number - 1):
            raise ValueError("续测除交叉顺序及规定的公共 LSN、观测窗口外还有配置变化")
        shutil.copytree(prior, out / "parents" / prior.name, copy_function=os.link, symlinks=True)
        cooldown = 60 - (time.time() - prior_state["finished_at"])
        if cooldown > 0:
            time.sleep(cooldown)
    state = {"experiment": "009-3", "source_job": job, "prerequisite": source, "max_pairs": 3, "max_trials": 6,
             "started_pairs": number, "reserved_trials": number * 2, "pairs": [{"pair": number, "started_at": time.time()}],
             "status": "running"}
    if link:
        state["resume_from"] = link
    if number == 3:
        state["third_pair_reason"] = third_reason.strip()
    RUN["save"](out / "pairs.json", state)
    pair = out / pair_dir(number)
    try:
        code = RUN["run_batch"](pair)
        if code:
            raise ValueError(f"通用批次退出码 {code}")
        result = analyze(out, source, number)
        if previous and any(result["arms"][arm]["logical_sha256"] != previous[0]["arms"][arm]["logical_sha256"] for arm in ARMS):
            raise ValueError("跨对业务请求计划摘要不符")
        RUN["save"](out / "review.json", result)
        decision = result["comparison"]["decision"]
        blind = decision == "instrumentation_blind_spot"
        state.update(status="stopped" if blind else "completed", decision=decision,
                     aggregate=series_summary([*previous, result]))
        return 1 if blind else 0
    except BaseException as error:
        state.update(status="stopped", reason=str(error))
        raise
    finally:
        state.update(started_trials=2 * (number - 1) + sum(p.is_dir() for p in (pair / "report/attempts").glob("*")),
                     finished_at=time.time())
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
    parser.add_argument("--resume-from", help="上一对完整退出的 009-3 WSL 任务名")
    parser.add_argument("--third-pair-reason", help="第三对要补足的具体测量缺口和预期信息")
    parser.add_argument("--pair-number", choices=(1, 2, 3), type=int, help="仅用于离线预览该对冻结输入")
    args = parser.parse_args(argv)
    if args.pair_number and not args.prepare or (args.resume_from or args.third_pair_reason) and not args.run:
        parser.error("轮次选择仅供预览，正式接续只接受上一任务名及必要的第三对依据")
    if args.prepare:
        prepare(args.prepare, args.pair_number or 1)
    elif args.run:
        if not (args.source_job or args.resume_from) or not os.environ.get("VOUCHERX_RESULT_DIR"):
            parser.error("实测需要 start-job.sh 和 --source-job 或 --resume-from")
        return execute(Path(os.environ["VOUCHERX_RESULT_DIR"]).resolve(), args.source_job, args.resume_from, args.third_pair_reason)
    else:
        if not args.source_archive or not args.out:
            parser.error("回放需要 --source-archive 和 --out")
        result = read_series(args.replay, prerequisite(args.source_archive))
        # 保留单对归档既有回放字段，汇总与逐段来源另外可读。
        last = result["pairs"][-1]
        RUN["save"](args.out, {**last, **result})
        return int(last["comparison"]["decision"] == "instrumentation_blind_spot")
    return 0


if __name__ == "__main__":
    signal.signal(signal.SIGHUP, RUN["interrupted"])
    signal.signal(signal.SIGTERM, RUN["interrupted"])
    raise SystemExit(main())
