"""从 009 慢提交实验原始轮次复核生效配置、两组开销及逐对证据决策。"""

import argparse
import hashlib
import json
import re
from pathlib import Path
from statistics import median

from diagnosis import review_diagnosis
from windows import analyze_window


def read(path):
    return json.loads(path.read_bytes())


def config_digest(config):
    return hashlib.sha256(json.dumps(config, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def effective_settings(work, summary, attempt, experiment="009-1"):
    """把进程、容器实测值与批次冻结配置对齐，返回组间可比较的配置摘要。"""
    report = work.parent
    env = read(report / "environment.json")
    config = env["rounds"][work.name]
    app = read(work / "app-config.json")
    observed = read(work / "observed-config.json")
    services = read(report / "observed-services.json")["cpu"]["containers"]
    masks = {name.rsplit("-", 1)[-1]: value["effective_cpus"] for name, value in services.items()}
    masks.update(app=app["cpu"]["effective_cpus"], driver=env["cpu"]["driver"]["effective_cpus"],
                 collector=read(report / "collector" / work.name / "runtime.json")["effective_cpus"])
    expected_masks = dict.fromkeys(("app", "redis", "mysql", "namesrv", "broker"), "4-7")
    expected_masks.update(driver="8-9", collector="10-11")
    diagnosis = work.name == "diagnosis"
    commit_details = diagnosis or experiment == "009-2"
    group_chain = diagnosis and experiment == "009-2"
    probes = {"grant": True, "pool_leases": True, "sql_details": False, "jvm_pauses": True,
              "commit_details": commit_details}
    # 环境与应用均保存解析后的轮次配置。应用另有随机生成的地址和端口。
    invalid = []
    if any(app.get(key) != value for key, value in config.items()):
        invalid.append("application_configuration_mismatch")
    if read(report.parent / "input-plan.json") != config:
        invalid.append("input_plan_mismatch")
    if (summary["probes"] != probes or config["probes"] != probes
            or app["app"].get("voucherx.observation.pool-commit-details", False) is not commit_details):
        invalid.append("probe_mismatch")
    observation = config.get("observation", {})
    if observation.get("group_commit_chain", False) is not group_chain:
        invalid.append("group_commit_chain_configuration_mismatch")
    if experiment == "009-2":
        with (work / "mysql-commits.jsonl").open() as capture:
            setup = json.loads(capture.readline())
        if setup.get("type") != "setup" or setup.get("group_commit_chain", False) is not group_chain:
            invalid.append("group_commit_chain_capture_mismatch")
    consumer = observed["grant_consumer_concurrency"]
    if consumer != 18 or summary["consumer"] != 18:
        invalid.append("observed_consumer_mismatch")
    if masks != expected_masks:
        invalid.append("effective_cpu_mask_mismatch")
    load = config["load"]
    measure = config["measurement"]
    if ((load["claim_rate"], load["redemption_rate"], measure["warmup_seconds"], measure["steady_seconds"],
         measure["warmup_low_rate_seconds"], measure["warmup_claim_rate_ratio"]) != (175, 10, 90, 180, 45, .5)):
        invalid.append("load_or_measurement_mismatch")
    digest = attempt["logical_sha256"]
    if not digest or not (config["logical_sha256"] == summary["logical_sha256"] == digest):
        invalid.append("logical_plan_mismatch")
    if not (attempt["configuration_sha256"] == attempt["observed_configuration_sha256"] == config_digest(config)):
        invalid.append("configuration_digest_mismatch")
    if experiment == "009-2":
        comparable = {**config, "observation": {k: v for k, v in observation.items() if k != "group_commit_chain"}}
    else:
        comparable = {**config, "probes": {key: value for key, value in probes.items() if key != "commit_details"}}
    settings = {"consumer": consumer, "probes": summary["probes"], "effective_cpu_masks": masks,
                "logical_sha256": digest, "common_configuration_sha256": config_digest(comparable),
                "jar_sha256": env["jar_sha256"], "agent_sha256": env["agent_sha256"], "invalid": invalid}
    if experiment == "009-2":
        settings["group_commit_chain"] = setup.get("group_commit_chain", False)
    return settings


def review_trial(base, attempt, experiment="009-1"):
    """即使采集缺文件，也保留已有计量、业务和诊断回执。"""
    name = attempt["template"]
    if name not in ("reference", "diagnosis"):
        raise ValueError(f"未识别的组名 {name}")
    work = base / attempt["directory"] / "report" / name
    result = {"directory": str(work.relative_to(base)), "template": name, "exit_status": attempt["exit_status"],
              "invalid": list(attempt["invalid"]), "failures": list(attempt["failures"]),
              "business_passed": attempt["business_passed"], "review_errors": []}
    errors = result["review_errors"]
    try:
        if int((work.parent.parent / "exit.status").read_text()) != attempt["exit_status"]:
            errors.append("worker_exit_mismatch")
        summary = read(work / "steady-summary.json")
        if summary["round"] != name:
            raise ValueError("稳态评分轮名与批次不符")
        result["invalid"] = sorted(set(result["invalid"]) | set(summary["invalid"]))
        result["failures"] = sorted(set(result["failures"]) | set(summary["failures"]))
        result["business_passed"] = not result["invalid"] and not result["failures"]
        if result["business_passed"] != attempt["business_passed"]:
            errors.append("business_receipt_mismatch")
        result["settings"] = effective_settings(work, summary, attempt, experiment)
        result["business"] = {key: summary[key] for key in (
            "planned", "sent", "generator_omissions", "grant_tps", "confirmed_grants", "redemption_success",
            "entry_p99_ms", "redemption_p99_ms", "terminal_p99_ms", "drain_confirmed_upper_s",
            "application_violations", "pending_last_minus_first", "service_cpu_s_per_1000_grants")}
        result["business"]["service_cpu_pct"] = summary["cpu"]["service"]["average_pct"]
        result["window"] = analyze_window(work)
        if name == "diagnosis" or experiment == "009-2":
            result["diagnosis"] = review_diagnosis(work, result["window"])
        if experiment == "009-2" and name == "diagnosis":
            from chain_review import review_chain
            result["chain"] = review_chain(work, result["window"], result["diagnosis"])
    except (OSError, KeyError, ValueError, TypeError, RuntimeError) as error:
        errors.append(f"{type(error).__name__}: {error}")
    return result


def window_metrics(trial):
    """两臂用同一组指标比较慢窗复现、位置和尖峰；详细归因只取诊断臂的严格配对。"""
    window = trial.get("window", {})
    target = window.get("target")
    if not target:
        return {"reproduced": False if window else None}
    result = {key: target[key] for key in ("window_start_s", "cumulative_sent", "sessions", "longest_commit_ms")}
    result.update(reproduced=True, cluster_start_s=(target["cluster_start_ns"] - window["steady_start_ns"]) / 1e9,
                  return_sessions_within_1ms=len(target["returns_within_1ms"]["sessions"]))
    diagnosis = trial.get("diagnosis", {})
    paired = [row for row in diagnosis.get("samples", []) if row["status"] == "paired"]
    if paired:
        result.update(paired_commits=len(paired),
                      median_server_fraction=median(row["server_fraction"] for row in paired),
                      median_outside_statement_ms=median(row["outside_statement_ns"] / 1e6 for row in paired),
                      end_times=diagnosis["end_times"], coverage=diagnosis["coverage"])
    return result


COMPARISON_KEYS = ("logical_sha256", "common_configuration_sha256", "jar_sha256", "agent_sha256")


def review_pair(pair_dir, pair_number, *, experiment="009-1"):
    """按实际执行顺序读取一对；计量、业务性能和目标事件的证据分别保存。"""
    if not 1 <= pair_number <= 3:
        raise ValueError(f"{experiment} 最多三对")
    if experiment not in ("009-1", "009-2"):
        raise ValueError(f"未知实验 {experiment}")
    base = pair_dir / "report"
    batch = read(base / "batch-summary.json")
    expected = ["reference", "diagnosis"] if pair_number % 2 else ["diagnosis", "reference"]
    order = [row["template"] for row in batch["attempts"]]
    reasons = []
    trials = {}
    delta = {}
    exit_path = pair_dir / "exit.status"
    code = int(exit_path.read_text()) if exit_path.is_file() else None
    if code != 0:
        reasons.append("missing_batch_exit" if code is None else "batch_exit_nonzero")
    if batch["status"] != "completed" or batch["stop_reason"]:
        reasons.append("batch_incomplete")
    if order != expected:
        reasons.append("pair_order_or_count")
    for row in batch["attempts"]:
        result = review_trial(base, row, experiment)
        name = row["template"]
        trials[name] = result
        if result["exit_status"] or result["invalid"]:
            reasons.append(f"{name}:invalid_trial")
        if {"correctness", "stock_buckets"} & set(result["failures"]):
            reasons.append(f"{name}:business_correctness")
        if result["review_errors"]:
            reasons.append(f"{name}:review_error")
        reasons.extend(f"{name}:{issue}" for issue in result.get("settings", {}).get("invalid", []))
    reference, diagnosis = trials.get("reference", {}), trials.get("diagnosis", {})
    if "settings" in reference and "settings" in diagnosis:
        for key in COMPARISON_KEYS:
            if reference["settings"][key] != diagnosis["settings"][key]:
                reasons.append(f"pair_mismatch:{key}")
    if "business" in reference and "business" in diagnosis:
        for key in ("service_cpu_pct", "service_cpu_s_per_1000_grants", "terminal_p99_ms", "grant_tps"):
            a, b = reference["business"][key], diagnosis["business"][key]
            if a is not None and b is not None:
                delta[key] = b - a
    details = diagnosis.get("diagnosis", {})
    if reasons:
        classification = "invalid"
    elif experiment == "009-2":
        chain = diagnosis["chain"]
        classification = chain["decision"]
        if classification not in ("sufficient", "insufficient", "blind_spot"):
            raise ValueError(f"组提交分析返回未知判定 {classification}")
        if classification == "sufficient" and not details["evidence_sufficient"]:
            classification = "insufficient"
            reasons.extend(details["reasons"])
        elif classification != "sufficient":
            reasons.append(chain["reason"])
    elif details.get("evidence_sufficient") is True:
        classification = "sufficient"
    else:
        classification = "insufficient"
        reasons.extend(details.get("reasons") or ["target_evidence_insufficient"])
    success = "目标慢窗提交可逐笔拆分" if experiment == "009-1" else diagnosis.get("chain", {}).get("reason", "")
    return {"pair": pair_number, "order": order, "exit_status": code, "classification": classification, "reasons": reasons,
            "reason": ", ".join(reasons) or success,
            "diagnosis_minus_reference": delta, "windows_by_arm": {name: window_metrics(trial)
                                                                  for name, trial in trials.items()}, "trials": trials}


def summarize(reviews, *, legacy=False, resumed_after=()):
    """比较所有已测对的配置和试次来源，在首个有完整证据的有效对结束。"""
    numbers = [row["pair"] for row in reviews]
    reasons = []
    limit = 2 if legacy else 3
    if len(numbers) > limit or numbers != list(range(1, len(numbers) + 1)):
        reasons.append("pair_sequence_or_limit")
    if not legacy and any(row["classification"] != "insufficient" and not (
            row["classification"] == "blind_spot" and row["pair"] in resumed_after) for row in reviews[:-1]):
        reasons.append("pair_started_after_stop")
    measured = [row for row in reviews if row["classification"] != "invalid"]
    settings = [row["trials"]["diagnosis"]["settings"] for row in measured]
    for key in COMPARISON_KEYS:
        if len({item[key] for item in settings}) > 1:
            reasons.append(f"cross_pair_mismatch:{key}")
    qualified = [row for row in measured if row["classification"] == "sufficient"]
    origins = [row["trials"]["diagnosis"]["window"]["steady_start_ns"] for row in measured]
    good_origins = {row["trials"]["diagnosis"]["window"]["steady_start_ns"] for row in qualified}
    if len(origins) != len(set(origins)):
        reasons.append("duplicate_diagnostic_trial")
    for row in reviews:
        if row["classification"] == "invalid":
            reasons.append(f"pair-{row['pair']:02d}:{row['reason']}")
    replicated = len(good_origins) >= 2 and not any(reason.startswith("cross_pair_mismatch:") for reason in reasons)
    decision = "insufficient"
    if reasons:
        decision = "invalid"
    elif reviews and reviews[-1]["classification"] == "blind_spot":
        decision = "blind_spot"
        reasons.extend(reviews[-1]["reasons"])
    elif qualified and (not legacy or replicated):
        decision = "sufficient"
    return {"decision": decision, "reasons": reasons, "max_pairs": limit, "reviewed_pairs": len(reviews),
            "reviewed_trials": sum(len(row["trials"]) for row in reviews), "quality_pairs": len(qualified),
            "first_sufficient_pair": qualified[0]["pair"] if qualified else None,
            "distinct_diagnostic_trials": len(set(origins)), "evidence_replicated": replicated,
            "reproduced_windows_by_arm": {arm: sum(row["windows_by_arm"].get(arm, {}).get("reproduced") is True
                                                   for row in reviews) for arm in ("reference", "diagnosis")},
            "business_passed_trials": sum(trial["business_passed"] is True for row in reviews
                                          for trial in row["trials"].values())}


def receipt_digest(archive):
    """将父任务原始冻结计划、制品摘要、执行回执和实际退出绑定在一起。"""
    return config_digest({name: hashlib.sha256((archive / name).read_bytes()).hexdigest()
                          for name in ("schedule.json", "pairs.json", "artifacts.json", "exit.status")})


def parent_receipt(archive, repair_note, result):
    """只给已完成且因采集盲区停下、尚有剩余额度的 009-2 任务签发续测依据。"""
    if not isinstance(repair_note, str) or not repair_note.strip():
        raise ValueError("恢复需要说明对原采集盲区实施的具体修复")
    summary = result["summary"]
    job = read(archive / "pairs.json")
    last = job["pairs"][-1] if job.get("pairs") else {}
    if not (summary.get("experiment") == "009-2" and summary["decision"] == "blind_spot"
            and summary["job_status"] == "stopped" and summary["job_exit_status"] == 1
            and job["stop_reason"] == "instrumentation_blind_spot" and not summary["review_errors"]
            and 0 < summary["started_pairs"] < 3 and last.get("classification") == "blind_spot"
            and last.get("status") == "reviewed" and last.get("pair") == summary["started_pairs"]
            and job.get("summary", {}).get("decision") == "blind_spot"):
        raise ValueError("父任务未满足已退出、固定采集盲区、回放有效及剩余配额条件")
    original = read(archive / f"pair-{last['pair']:02d}" / "review.json")
    if (original.get("classification") != "blind_spot" or not original.get("reason")
            or original["reason"] != last.get("reason")):
        raise ValueError("父任务原始评审与任务记录的盲区原因不一致")
    return {"job": archive.name, "after_pair": summary["started_pairs"], "original_reason": original["reason"],
            "repair_note": repair_note.strip(), "parent_receipts_sha256": receipt_digest(archive)}


def parent_directory(archive, job):
    """路径必须是指定任务根下一个真实的结果目录。"""
    if not isinstance(job, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]*", job):
        raise ValueError("父任务名称无效")
    parent = archive / job
    if not parent.is_dir() or parent.is_symlink() or archive.is_symlink():
        raise ValueError(f"找不到可信的父任务目录 {parent}")
    return parent


SUPPLEMENTAL_INPUTS = ('mysql-redo-directories.jsonl', 'mysql-redo-renames.jsonl',
                       'mysql-chain-os.json', 'mysql-chain-os.trace')


def file_digest(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def verify_supplemental_stop(archive, job, schedule, reviews):
    """只验收第二对已正常完成、第三对尚未开始时，由旁证复算支持的实际停机。"""
    proof = read(archive / 'supplemental-stop.json')
    observed = 'Held before third pair, all current tests completed'
    expected = {'schema': 2, 'reason': 'supplemental_evidence_sufficient', 'action': 'SIGSTOP',
                'started_pairs': 2, 'completed_pair': 2, 'next_pair': 3, 'next_started': False,
                'outer_exit': 147, 'orchestrator_exit': 143, 'observer_stdout': observed}
    if any(proof.get(key) != value for key, value in expected.items()):
        raise ValueError('看护动作、实际回显、退出或配对状态不符')
    if not (isinstance(proof.get('job'), str) and re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_-]*', proof['job'])
            and type(proof.get('orchestrator_pid')) is int and proof['orchestrator_pid'] > 0
            and type(proof.get('recorded_after_exit_epoch_ns')) is int
            and proof['recorded_after_exit_epoch_ns'] >= round(job['finished_at'] * 1e9)):
        raise ValueError('看护缺少任务、进程或退出后记录时间')
    script = archive/'supplemental-observer.py'
    source = script.read_text()
    if (file_digest(script) != proof.get('observer_script_sha256') or 'signal.SIGSTOP' not in source
            or observed not in source or f"/results/{proof['job']}'" not in source
            or not re.search(rf"\bpid\s*=\s*{proof['orchestrator_pid']}\b", source)):
        raise ValueError('实际看护命令的摘要、动作或回显不符')
    if (job['experiment'], job['started_pairs'], job['status'], job['stop_reason'], job['resume_from']['after_pair'],
            int((archive/'exit.status').read_text())) != ('009-2', 2, 'stopped', 'SystemExit: 143', 1, 147):
        raise ValueError('包装器退出、调度器退出或已用配额不符')
    if [r['pair'] for r in reviews] != [1,2] or reviews[0]['classification'] != 'blind_spot':
        raise ValueError('补充证据只能接在首次采集盲区之后')
    if [v['pair'] for v in job['pairs']] != [2,3]:
        raise ValueError('续跑状态不符合仅完成第二对')
    second, third = job['pairs']
    if (third['status'] != 'stopped' or third.get('reason') != job['stop_reason']
            or any(k in third for k in ('started_at','exit_status','classification','review','trials'))
            or {p.name for p in (archive/'pair-03').iterdir()} != {'input.toml'}):
        raise ValueError('第三对曾经启动或其退出原因不符')
    if not (second.get('status') == 'reviewed' and second.get('exit_status') == 0
            and second.get('review') == 'pair-02/review.json' and second.get('batch_status') == 'completed'
            and not second.get('batch_stop_reason') and second['finished_at'] <= job['finished_at']):
        raise ValueError('第二对的批次完成回执不符')
    log = (archive/'task.log').read_text()
    commit = proof['source_commit']
    if not (re.fullmatch('[0-9a-f]{40}',commit) and commit in log.splitlines()
            and re.search(r'(?m)^## [^\n]+\npid \d+',log)
            and 'WSL time sync paused for evaluation' in log and 'WSL time sync after evaluation: active' in log
            and proof['boot_id'] == (archive/'boot.id').read_text().strip()):
        raise ValueError('启动源码、工作区、启动身份或恢复校时回执不一致')
    pair_dir = archive/'pair-02'
    frozen_path = pair_dir/'review.json'
    frozen = read(frozen_path)
    if (file_digest(frozen_path) != proof['pair_review_sha256'] or frozen['pair'] != 2
            or frozen['classification'] != 'insufficient' or second.get('classification') != 'insufficient'
            or frozen['trials']['diagnosis']['chain']['decision'] != 'insufficient'
            or second.get('reason') != frozen['reason'] or job['summary']['decision'] != 'insufficient'):
        raise ValueError('原始判分或冻结评审摘要不符')
    raw = read(pair_dir/'report/batch-summary.json')
    pair = reviews[-1]
    if (pair['classification'] != 'sufficient' or pair['order'] != ['diagnosis','reference']
            or frozen['order'] != pair['order'] or frozen['exit_status'] != 0 or not all(
                pair['trials'][arm]['business_passed'] and frozen['trials'][arm]['business_passed']
                for arm in pair['order']) or raw['attempts'] != second['trials']):
        raise ValueError('两个正式试次的顺序、批次原始回执或实际评分不符')
    for arm in pair['order']:
        old, new = frozen['trials'][arm], pair['trials'][arm]
        keys = ('directory', 'settings', 'business', 'window', 'exit_status', 'invalid', 'failures')
        if any(old[k] != json.loads(json.dumps(new[k], allow_nan=False)) for k in keys):
            raise ValueError(f'{arm} 冻结配置或业务回执与补充复算不符')
    if any(file_digest(archive/f"pair-{number:02d}"/'input.toml') != schedule['pairs'][number-1]['config_sha256']
           for number in (2,3)):
        raise ValueError('冻结的试次配置摘要不符')
    b = pair['trials']['diagnosis']
    work = pair_dir/'report'/b['directory']
    if proof['diagnostic_inputs_sha256'] != {name:file_digest(work/name) for name in SUPPLEMENTAL_INPUTS}:
        raise ValueError('旁证及 OS 核心原始数据的 SHA256 不符')
    redo = b['chain']['redo']
    evidence_path = archive/'supplemental-chain.json'
    signed_chain = read(evidence_path)
    if (file_digest(evidence_path) != proof.get('supplemental_chain_sha256')
            or signed_chain.get('decision') != 'sufficient'
            or signed_chain.get('redo') != json.loads(json.dumps(redo, allow_nan=False))):
        raise ValueError('信号前冻结的补充证据与独立复核结果不一致')
    winner = (redo.get('chains') or [{}])[-1]
    sidecars = redo.get('sidecars',{})
    names = winner.get('redo_renames',{})
    if not (b['diagnosis']['evidence_sufficient'] and b['chain']['decision'] == 'sufficient'
            and redo.get('decision') == 'sufficient' and redo.get('evidence_sufficient') is True
            and redo.get('lost') == 0 and all(type(sidecars.get(k)) is int and sidecars[k] > 0
                                             for k in ('directories','inotify'))
            and names.get('verified') is True and names.get('paired_rename_count',0) > 0
            and names.get('verified_recycled_inode_count',0) > 0 and any(
                (op.get('identity') or {}).get('kind') == 'ext4_directory_brackets_inode'
                for op in winner.get('operations',[]))):
        raise ValueError('零丢失证据未同时确认目录资源和成对的 redo 重命名')
    return {'receipt':proof,'frozen_pair_classification':frozen['classification'],
            'frozen_job_decision':job['summary']['decision'],'frozen_job_stop_reason':job['stop_reason'],
            'independent_pair_classification':pair['classification'],'reviewed_pair':2}


def replay(archive, *, depth=0):
    """根据实测目录和任务索引重建已开始的配对。仅预建 input.toml 的目录不计入工作量。"""
    errors = []
    reviews = []
    schedule = read(archive / "schedule.json")
    job = read(archive / "pairs.json")
    experiment = schedule.get("experiment", "009-1")
    if experiment not in ("009-1", "009-2") or experiment != job.get("experiment", "009-1"):
        raise ValueError("任务与冻结计划的实验编号缺失或不一致")
    legacy = (experiment == "009-1" and "max_pairs" not in schedule and "max_pairs" not in job
              and [row["pair"] for row in schedule["pairs"]] == [1, 2])
    limit = 2 if legacy else 3
    expected = list(range(1, limit + 1))
    if not legacy and (schedule.get("max_pairs") != limit or job.get("max_pairs") != limit):
        errors.append("missing_or_inconsistent_pair_budget")
    if [row["pair"] for row in schedule["pairs"]] != expected:
        errors.append("invalid_schedule")
    resume = job.get("resume_from")
    previous = 0
    resumptions = []
    if resume is not None:
        if experiment != "009-2" or depth >= limit - 1:
            raise ValueError("实验或恢复链长度无效")
        parent = parent_directory(archive / "parents", resume["job"])
        if set((archive / "parents").iterdir()) != {parent}:
            raise ValueError("存在额外的父任务快照")
        prior = replay(parent, depth=depth + 1)
        if resume != parent_receipt(parent, resume["repair_note"], prior):
            raise ValueError("父任务回执摘要、原始盲区或已用额度不一致")
        if schedule != read(parent / "schedule.json") or read(archive / "artifacts.json") != read(parent / "artifacts.json"):
            raise ValueError("续测与父任务的冻结输入或制品不一致")
        previous = resume["after_pair"]
        reviews.extend({**pair, "source_directory": str(parent.relative_to(archive) /
                                                        pair.get("source_directory", f"pair-{pair['pair']:02d}"))}
                       for pair in prior["pairs"])
        resumptions = [*prior["summary"].get("resumptions", []), resume]
        if len({r["job"] for r in resumptions}) != len(resumptions):
            raise ValueError("父任务在恢复链中重复")
    elif (archive / "parents").exists():
        errors.append("unindexed_parent_snapshot")
    indexed = [row["pair"] for row in job["pairs"] if "started_at" in row]
    actual = set(indexed)
    for folder in archive.glob("pair-*"):
        if folder.is_dir() and any((folder / name).exists() for name in ("report", "exit.status", "review.json")):
            if folder.name not in {f"pair-{n:02d}" for n in expected}:
                errors.append(f"unexpected_pair:{folder.name}")
            if folder.name[5:].isdecimal():
                actual.add(int(folder.name[5:]))
    numbers = sorted(actual)
    if indexed != numbers or numbers != expected[previous:previous + len(numbers)]:
        errors.append("started_pair_sequence_mismatch")
    if not legacy and job.get("started_pairs") != previous + len(numbers):
        errors.append("started_pair_count_mismatch")
    classified = {row["pair"]: row["classification"] for row in job["pairs"] if "classification" in row}
    supplement_requested = (archive/'supplemental-stop.json').is_file()
    mismatches = []
    for number in numbers:
        try:
            pair = review_pair(archive / f"pair-{number:02d}", number, experiment=experiment)
            if resumptions:
                pair["source_directory"] = f"pair-{number:02d}"
            reviews.append(pair)
            if number in classified and classified[number] != pair["classification"]:
                mismatches.append(number)
        except (OSError, KeyError, ValueError, TypeError, RuntimeError) as error:
            errors.append(f"pair-{number:02d}: {error}")
    numbers = [*expected[:previous], *numbers]
    summary = summarize(reviews, legacy=legacy, resumed_after=[item["after_pair"] for item in resumptions])
    if resumptions:
        summary["resumptions"] = resumptions
    accepted_supplement = None
    if supplement_requested:
        try:
            accepted_supplement = verify_supplemental_stop(archive, job, schedule, reviews)
            if mismatches != [2] or errors or summary['decision'] != 'sufficient':
                raise ValueError('原始判定差异、序列或复算结果不符合补充复核条件')
            reviews[-1]['frozen_classification'] = accepted_supplement['frozen_pair_classification']
            mismatches.clear()
        except (OSError, KeyError, ValueError, TypeError, IndexError) as exc:
            accepted_supplement = None
            errors.append(f'supplemental_stop_invalid: {exc}')
            summary['decision'] = 'invalid'
    errors.extend(f'pair-{n:02d}:classification_mismatch' for n in mismatches)
    if accepted_supplement:
        summary.update(supplemental_evidence=True, supplemental_stop=accepted_supplement)
    decision = summary["decision"]
    status = archive / "exit.status"
    job_exit = int(status.read_text()) if status.is_file() else None
    job_status = job["status"]
    if job_exit is None:
        errors.append("missing_job_exit")
    if not legacy:
        blind_stop = job_status == "stopped" and job.get("stop_reason") == "instrumentation_blind_spot"
        if (decision == "blind_spot") != blind_stop:
            errors.append("instrumentation_blind_spot_status_mismatch")
        if decision == "sufficient" and not accepted_supplement and (job_status != "completed" or job.get("stop_reason") != "evidence_sufficient"):
            errors.append("sufficient_job_status_mismatch")
        if job_status == "exhausted" and (decision != "insufficient" or numbers != expected
                                          or job.get("stop_reason") != "pair_limit_reached"):
            errors.append("exhausted_job_status_mismatch")
        if decision == "insufficient" and numbers == expected and job_status != "exhausted":
            errors.append("missing_exhausted_status")
    if job_status == "completed" and (decision != "sufficient" or job_exit != 0):
        errors.append("completed_job_receipt_mismatch")
    if job_status != "completed" and job_exit == 0:
        errors.append("failed_job_with_zero_exit")
    summary.update(policy="fixed_two_pairs" if legacy else "first_sufficient_pair", started_pairs=len(numbers),
                   job_status=job_status, job_exit_status=job_exit, review_errors=errors)
    if experiment == "009-2":
        summary["experiment"] = experiment
    return {"summary": summary, "pairs": reviews}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path, help="009-1 或 009-2 回收的任务目录")
    parser.add_argument("--out", type=Path, required=True, help="写出重算的完整回执")
    args = parser.parse_args(argv)
    try:
        result = replay(args.archive)
    except (OSError, KeyError, ValueError, TypeError, RuntimeError) as error:
        result = {"summary": {"decision": "invalid", "review_errors": [str(error)]}, "pairs": []}
    summary = result["summary"]
    args.out.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps(summary, ensure_ascii=False))
    success = summary["decision"] == "sufficient" and (summary.get("job_status") == "completed"
                                                        or summary.get("supplemental_evidence") is True)
    return 0 if success and not summary["review_errors"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
