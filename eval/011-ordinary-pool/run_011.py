"""准备和执行 011 的普通池配对或一对 40 档入口诊断。"""

import argparse
import os
from pathlib import Path
from runpy import run_path
import shutil
import signal
import time
import tomllib
from zipfile import ZipFile

from evidence_011 import BASELINE, COMMON_APP, HERE, ORDINARY_MAX, ReconciliationError, audit, trial_metrics, verify_runtime
from evidence_010 import PLAN_DIGESTS, archive, read
from batch import CORRECTNESS, describe_plan
from run import arguments, command

ORDERS = ((32, 40), (40, 32), (32, 40))
ENTRY_ORDER = (("reference", "diagnostic"),)
WAIT_ORDER = (("reference", "diagnostic", "diagnostic"),)
VERSION_ORDERS = (("a", "b", "c"),) * 3
COOLDOWN = 60
MAX_REPLACEMENTS = 1
save, digest = archive["save"], archive["digest"]
prior = run_path(str(HERE.parent / "010-stock-buckets/run.py"))
run_batch, clock_preflight = prior["run_batch"], prior["clock_preflight"]


def prepare(out, *, entry_pair=False, entry_arm=None, isolated_mysql=False, wait_causes=False, version_jars=None):
    """冻结原有三对池容量，或只生成同为 40 档的参照、诊断各一场。"""
    if wait_causes and (not isolated_mysql or not entry_pair or entry_arm is not None):
        raise ValueError("012-3 需要完整的一参照两诊断")
    if isolated_mysql and not (entry_pair or entry_arm):
        raise ValueError("独立采集需要一对入口诊断或指定单轮")
    out.mkdir(parents=True, exist_ok=False)
    source = tomllib.loads(BASELINE.read_text())
    jars = tuple(version_jars.values()) if version_jars else (source["jar"],)
    if entry_pair or entry_arm:
        for path in jars:
            with ZipFile(path) as jar:
                if "BOOT-INF/classes/com/voucherx/common/ClaimEntryProbe.class" not in jar.namelist():
                    raise ValueError("入口配对需要含入口探针的应用 JAR")
    source["fixtures"]["buckets"] = 128
    source["app"].update(COMMON_APP)
    source["observation"]["verify_trial_inputs"] = True
    source["batch"].update(repeat=1, cooldown_seconds=COOLDOWN, retry_invalid_per_round=0, retry_invalid_total=0)
    entry_pair = entry_pair or entry_arm is not None
    orders = ENTRY_ORDER if entry_pair else ORDERS
    if entry_pair:
        source["observation"]["commit_pairing_scope"] = "target_window"
    if isolated_mysql:
        source["observation"]["isolated_mysql"] = True
    experiment = "012-2" if isolated_mysql else ("011-2" if entry_pair else "012-1")
    if wait_causes:
        experiment, orders = "012-3", WAIT_ORDER
        source["observation"]["wait_causes"] = True
    if version_jars:
        if not wait_causes or set(version_jars) != set(VERSION_ORDERS[0]) or len(set(jars)) != 3:
            raise ValueError("012-4 需要三份不同的 JAR 和相同的等待原因探针")
        experiment, orders = "012-4", VERSION_ORDERS
    schedule = {"experiment": experiment, "orders": orders,
                "max_replacements": 0 if entry_pair else MAX_REPLACEMENTS,
                "cooldown_seconds": COOLDOWN, "baseline_sha256": digest(BASELINE), "inputs": {},
                "artifacts": {path: digest(path) for path in (*jars, source["environment"]["otel"]["agent"])}}
    if version_jars and len({schedule["artifacts"][path] for path in jars}) != 3:
        raise ValueError("012-4 的三个 JAR 摘要相同或重复")
    common_preview = None
    for arm in dict.fromkeys(orders[0]):
        maximum = 40 if entry_pair else arm
        if version_jars:
            source["jar"] = version_jars[arm]
        diagnostic = bool(version_jars) or arm == "diagnostic"
        source["app"][ORDINARY_MAX] = maximum
        if entry_pair:
            source["observation"]["probes"].update(commit_details=diagnostic, claim_entry_details=diagnostic)
        path = out / (f"{arm}.toml" if entry_pair else f"pool-{maximum}.toml")
        path.write_text(archive["toml_text"](source))
        options = arguments(["--config", str(path.resolve()), "--out", str(out / "preview-only"), "--dry-run"])
        preview = describe_plan(options)
        config, = preview["rounds"].values()
        if (config["logical_sha256"] != PLAN_DIGESTS[128] or config["request_counts"] != {"claim": 57450, "redeem": 5100}
                or preview["sequence"] != ["repeated-burst"]
                or any(config["effective_app"][k]["value"] != v for k, v in (COMMON_APP | {ORDINARY_MAX: maximum}).items())):
            raise ValueError(f"{path} 展开后的请求计划、有效配置或轮序偏离冻结输入")
        if wait_causes:
            otel = config["run_environment"]["otel"]
            if (not otel["enabled"] or otel["sampler"] != "parentbased_traceidratio" or otel["sampler_arg"] != .05
                    or config["observation"].get("wait_causes") is not True):
                raise ValueError("012-3 需要 5% OTel 和冻结的等待原因配置")
        if entry_pair:
            flags = dict(config["probes"])
            if [flags.pop(key) for key in ("claim_entry_details", "commit_details")] != [diagnostic] * 2:
                raise ValueError(f"{arm} 入口或提交探针开关不符")
            common = dict(config, probes=flags)
            if common_preview is not None and common_preview != common:
                raise ValueError("参照和诊断的有效配置在两个探针开关之外有差异")
            common_preview = common
        save(out / f"preview-{arm}.json", preview)
        schedule["inputs"][str(arm)] = {"file": path.name, "sha256": digest(path), "logical_sha256": config["logical_sha256"]}
    if entry_arm:
        schedule["orders"] = ((entry_arm,),)
        schedule["entry_arm"] = entry_arm
    save(out / "schedule.json", schedule)
    return schedule


def wait_probe_retry_schedule(parent):
    """确认前三轮中只有探针二因发生器少发无效，生成单轮补跑安排。"""
    schedule = read(parent / "inputs/schedule.json")
    progress = read(parent / "pairs.json")
    if (schedule["experiment"] != "012-3" or schedule["orders"] != [list(WAIT_ORDER[0])]
            or schedule["max_replacements"] != 0 or progress["status"] != "stopped"
            or progress["stop_reason"] != "pair_retry_budget_exhausted" or len(progress["attempts"]) != 1):
        raise ValueError("需要 012-3 因少发停止的原始三轮回执")
    trials = progress["attempts"][0]["trials"]
    if ([trial["arm"] for trial in trials] != list(WAIT_ORDER[0])
            or len({trial["directory"] for trial in trials}) != 3
            or any(not trial["correctness"] or trial["invalid"] or not trial["cleaned_at"] for trial in trials[:2])):
        raise ValueError("原组三轮顺序、对照或探针一回执不符")
    failed = trials[-1]
    failures = set(failed["invalid"])
    if (failed["correctness"] is False or not failed.get("cleaned_at") or not failed.get("entry_collector")
            or "driver" not in failures
            or any(reason not in {"driver", "scenario_driver", "evidence:KeyError:'status'"}
                   and not (reason.startswith("stage:") and reason.endswith(":driver")) for reason in failures)):
        raise ValueError("探针二须因发生器少发无效且已清理")
    folder = parent / failed["directory"]
    report = read(folder / failed["worker"] / "report/repeated-burst/steady-summary.json")
    if not any(report["generator_omissions"].values()):
        raise ValueError("探针二没有发生器少发回执")
    item = schedule["inputs"]["diagnostic"]
    if digest(folder / "input.toml") != item["sha256"]:
        raise ValueError("探针二原始输入摘要不符")
    return dict(schedule, orders=[["diagnostic"]], entry_arm="diagnostic", retry_trial=failed["directory"])


def prepare_wait_probe_retry(out, parent):
    schedule = wait_probe_retry_schedule(parent)
    out.mkdir(parents=True, exist_ok=False)
    for arm, item in schedule["inputs"].items():
        source = parent / "inputs" / item["file"]
        if digest(source) != item["sha256"]:
            raise ValueError(f"{arm} 原始冻结输入摘要不符")
        shutil.copyfile(source, out / item["file"])
        shutil.copyfile(parent / "inputs" / f"preview-{arm}.json", out / f"preview-{arm}.json")
    save(out / "schedule.json", schedule)
    return schedule


def score(folder, code, maximum, artifacts, *, version_jar=None):
    """对照父子进程退出码、冻结评分和独立核账，保留部分或失败的逐场回执。"""
    result = {"batch_exit": code, "worker_exit": None, "invalid": [], "correctness": None,
              "scenario_match": None, "business_passed": None}
    report = folder / "report"
    try:
        batch = read(report / "batch-summary.json")
        if batch["stop_reason"] == "business_correctness":
            result["correctness"] = False
        row, = batch["attempts"]
        worker = report / row["directory"]
        work = worker / "report" / row["template"]
        result.update(worker=str(worker.relative_to(folder)), invalid=list(row["invalid"]),
                      failures=row["failures"], scenario_match=row.get("scenario_match"),
                      business_passed=row.get("business_passed"), batch_stop_reason=batch["stop_reason"])
        if CORRECTNESS.intersection(row["failures"]):
            result["correctness"] = False
        try:
            result["worker_exit"] = read(worker / "exit.status")
            if (row["template"] != "repeated-burst" or read(folder / "exit.status") != code
                    or result["worker_exit"] != row["exit_status"] or row["frozen_input_error"]):
                result["invalid"].append("execution_receipt")
        except (OSError, ValueError) as error:
            result["invalid"].append(f"execution_receipt:{error}")
        if code or result["worker_exit"] or batch["status"] != "completed":
            if not result["invalid"] and result["correctness"] is not False:
                result["invalid"].append("execution_failed")
        preflight = work / "fixture-preflight.json"
        if preflight.is_file():
            result["invalid"].extend(f"preflight:{key}" for key, passed in read(preflight)["checks"].items() if not passed)
        env = read(work.parent / "environment.json")
        if (env["jar_sha256"] != artifacts[env["arguments"]["jar"]]
                or env["agent_sha256"] != artifacts[env["arguments"]["agent"]]
                or (version_jar is not None and env["arguments"]["jar"] != version_jar)):
            result["invalid"].append("artifact_mismatch")
        if version_jar is not None:
            summary = read(work / "steady-summary.json")
            result["runtime"] = verify_runtime(work, maximum, historical=False)
            result["drain_seconds"] = summary["drain_confirmed_upper_s"]
            result["generator_omissions"] = summary["generator_omissions"]
            result["invalid"].extend(summary["invalid"])
        audited = audit(work, maximum)
        save(folder / "reconciliation.json", audited[0])
        if result["correctness"] is not False:
            result["correctness"] = True
        metrics = summary if version_jar is not None else trial_metrics(work, maximum, audited)
        if version_jar is None:
            save(folder / "metrics.json", metrics)
        for field in ("business_passed", "scenario_match"):
            if result[field] != metrics[field]:
                result["invalid"].append("score_receipt:" + field)
        if version_jar is None:
            result["invalid"].extend(metrics["measurement_invalid"])
    except ReconciliationError as error:
        result.update(correctness=False, reconciliation_error=str(error))
        save(folder / "reconciliation.json", {"passed": False, "error": str(error)})
    except (OSError, ValueError, KeyError, IndexError, TypeError, StopIteration) as error:
        result["invalid"].append(f"evidence:{type(error).__name__}:{error}")
    result["invalid"] = sorted(set(result["invalid"]))
    return result


def deployments():
    """列出评测命名空间的容器和网络，核实本场新建的部署已回收。"""
    resources = set()
    for kind, flags, format_name in (("container", ["--all"], "{{.Names}}"), ("network", [], "{{.Name}}")):
        result = command("docker", kind, "ls", *flags, "--filter", "name=vx06-", "--format", format_name)
        resources.update(f"{kind}/{name}" for name in result.stdout.splitlines() if name.startswith("vx06-"))
    return resources


def run_pairs(out, schedule, *, check_collector=None):
    orders = schedule.get("orders", ORDERS)
    budget = schedule.get("max_replacements", MAX_REPLACEMENTS)
    version_comparison = schedule.get("experiment") == "012-4"
    entry_pair = schedule.get("experiment") in ("011-2", "012-2", "012-3", "012-4")
    standalone = False
    if entry_pair:
        arm = schedule.get("entry_arm")
        standalone = arm in ENTRY_ORDER[0]
        expected = [[arm]] if standalone else [list(ENTRY_ORDER[0])]
        if version_comparison:
            if check_collector is None or arm is not None:
                raise ValueError("012-4 需要完整的三组和采集回执")
            expected = [list(order) for order in VERSION_ORDERS]
        if schedule["experiment"] == "012-3":
            retry = schedule.get("retry_trial")
            if check_collector is None or (arm is not None and (arm != "diagnostic" or not retry)):
                raise ValueError("012-3 需要核对采集回执，仅允许补跑少发的探针二")
            if arm is None:
                expected = [list(WAIT_ORDER[0])]
            elif retry != "pair-01-attempt-1/trial-3-diagnostic-pool-40":
                raise ValueError("012-3 补跑目标须为原组第三轮")
        if [list(order) for order in orders] != expected or budget != 0 or (arm and arm not in ENTRY_ORDER[0]):
            raise ValueError("入口诊断每次只允许一对或显式指定的一轮，均不自动重试")
    progress = {"completed_pairs": 0, "replacements": 0, "attempts": [], "status": "ready", "stop_reason": None}
    save(out / "pairs.json", progress)
    cleaned = None
    try:
        save(out / "clock-preflight.json", {"max_step_ms": clock_preflight()})
        for number, order in enumerate(orders, 1):
            attempt_no = 1
            while True:
                attempt = {"pair": number, "attempt": attempt_no, "order": list(order), "status": "running", "trials": []}
                progress["attempts"].append(attempt)
                for position, arm in enumerate(order, 1):
                    maximum = 40 if entry_pair else arm
                    label = f"{arm}-pool-40" if entry_pair else f"pool-{maximum}"
                    folder = out / f"pair-{number:02d}-attempt-{attempt_no}" / f"trial-{position}-{label}"
                    folder.mkdir(parents=True)
                    trial = {"ordinary_max": maximum, "directory": str(folder.relative_to(out))}
                    if entry_pair:
                        trial["arm"] = arm
                    attempt["trials"].append(trial)
                    if cleaned is not None:
                        progress["status"] = "cooldown"
                        save(out / "pairs.json", progress)
                        time.sleep(max(0, COOLDOWN - (time.monotonic() - cleaned)))
                    item = schedule["inputs"][str(arm)]
                    config = folder / "input.toml"
                    shutil.copyfile(out / "inputs" / item["file"], config)
                    if digest(config) != item["sha256"] or any(digest(path) != value for path, value in schedule["artifacts"].items()):
                        raise RuntimeError("开跑前配置或制品摘要发生变化")
                    resources_before = deployments()
                    trial.update(started_at=time.time(), cooldown_seconds=time.monotonic() - cleaned if cleaned is not None else None)
                    progress["status"] = "running"
                    save(out / "pairs.json", progress)
                    print(f"第 {number}/{len(orders)} 对，第 {attempt_no} 次尝试，第 {position} 场，{label}", flush=True)
                    code = run_batch(folder)
                    trial["batch_exit"] = code
                    save(out / "pairs.json", progress)
                    remaining = sorted(deployments() - resources_before)
                    save(folder / "cleanup.json", {"remaining_new_resources": remaining, "verified_at": time.time()})
                    cleaned = time.monotonic()
                    trial["cleaned_at"] = None if remaining else time.time()
                    progress["status"] = "checking_evidence"
                    save(out / "pairs.json", progress)
                    version = {"version_jar": tomllib.loads(config.read_text())["jar"]} if version_comparison else {}
                    trial.update(score(folder, code, maximum, schedule["artifacts"], **version))
                    if entry_pair and trial.get("worker"):
                        try:
                            work = folder / trial["worker"] / "report/repeated-burst"
                            actual = read(work / "app-config.json")
                            diagnostic = version_comparison or arm == "diagnostic"
                            if (version_comparison or schedule["experiment"] == "012-3") and actual["observation"].get("wait_causes") is not True:
                                raise ValueError("实际配置缺少等待原因观测")
                            if check_collector:
                                trial["entry_collector"] = check_collector(work, actual, "diagnostic" if diagnostic else arm)
                            for flag, setting in (("claim_entry_details", "claim-entry-details"),
                                                  ("commit_details", "pool-commit-details")):
                                if (actual["probes"].get(flag, False) is not diagnostic
                                        or actual["app"].get("voucherx.observation." + setting, False) is not diagnostic):
                                    trial["invalid"].append("probe_configuration:" + flag)
                        except (OSError, ValueError, KeyError, TypeError) as error:
                            trial["invalid"].append(f"probe_receipt:{error}")
                    save(folder / "execution.json", trial)
                    save(out / "pairs.json", progress)
                    print(f"普通池 {maximum} 退出，exit={code}，清理遗留={remaining}，业务={trial['business_passed']}，"
                          f"正确性={trial['correctness']}，计量无效原因={trial['invalid']}", flush=True)
                    if trial["correctness"] is False:
                        attempt["status"] = "business_correctness"
                        raise RuntimeError("business_correctness")
                    if remaining:
                        attempt["status"] = "cleanup_failed"
                        raise RuntimeError(f"cleanup_failed: {remaining}")
                    if trial["invalid"]:
                        attempt["status"] = "invalid"
                        if not version_comparison:
                            break
                        if trial.get("drain_seconds") is None or "artifact_mismatch" in trial["invalid"]:
                            raise RuntimeError("012-4 试次缺少排空或制品核验失败")
                if version_comparison and attempt["status"] == "invalid":
                    save(out / "pairs.json", progress)
                    break
                if attempt["status"] != "invalid":
                    attempt["status"] = "completed"
                    if not standalone:
                        progress["completed_pairs"] += 1
                    save(out / "pairs.json", progress)
                    break
                if progress["replacements"] >= budget:
                    raise RuntimeError("pair_retry_budget_exhausted")
                progress["replacements"] += 1
                attempt_no += 1
                save(out / "pairs.json", progress)
                print(f"第 {number} 对将按原顺序补跑，已使用 1/1 次额度", flush=True)
        progress["status"] = "completed"
        if version_comparison and progress["completed_pairs"] != len(orders):
            progress.update(status="completed_with_invalid_trials", stop_reason="measurement_invalid")
            raise SystemExit(1)
    except BaseException as error:
        if progress["status"] != "completed_with_invalid_trials":
            progress.update(status="stopped", stop_reason=str(error) or type(error).__name__)
        raise
    finally:
        selected = [t for a in progress["attempts"] if a["status"] == "completed" for t in a["trials"]]
        if standalone:
            progress["completed_single_arm"] = selected[0]["arm"] if selected else None
        progress["valid_in_completed_pairs"] = {str(n): sum(t.get("arm", t["ordinary_max"]) == n for t in selected)
                                                for n in orders[0]}
        progress["business_passed_in_completed_pairs"] = sum(t["business_passed"] is True for t in selected)
        save(out / "pairs.json", progress)


def interrupted(signum, _frame):
    raise SystemExit(128 + signum)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--prepare", type=Path, help="只解析两档配置并生成预览，新目录")
    mode.add_argument("--run", action="store_true", help="在项目持锁任务中启动正式配对")
    entry = parser.add_mutually_exclusive_group()
    entry.add_argument("--entry-pair", action="store_true", help="011-2 仅一对 40 档，先参照后诊断，零重试")
    entry.add_argument("--entry-arm", choices=ENTRY_ORDER[0], help="011-2 只执行指定的 40 档单轮，零重试")
    args = parser.parse_args()
    if args.prepare:
        prepare(args.prepare, entry_pair=args.entry_pair, entry_arm=args.entry_arm)
        return
    out = Path(os.environ["VOUCHERX_RESULT_DIR"])
    schedule = prepare(out / "inputs", entry_pair=args.entry_pair, entry_arm=args.entry_arm)
    run_pairs(out, schedule)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, interrupted)
    signal.signal(signal.SIGHUP, interrupted)
    main()
