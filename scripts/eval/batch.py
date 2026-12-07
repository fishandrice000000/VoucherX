"""按冻结配置串行执行独立试次，保留无效尝试并完成有限的 CPU 区间探索。"""

from copy import deepcopy
import hashlib
import json
import math
import os
from pathlib import Path
import signal
import statistics
import subprocess
import sys
import time

from config import RATE, configure, round_archive
from evidence import write_json


ROOT = Path(__file__).resolve().parents[2]
CORRECTNESS = {"correctness", "stock_buckets"}


def frozen_hash(path):
    """读取制品或配置摘要，在每个试次前检查整个批次是否仍使用同一输入。"""
    with Path(path).open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def cli_values(options):
    """将存档的 CLI 路径还原为解析器要求的 Path。"""
    cli = dict(options.cli)
    for key in ("config", "jar", "agent", "out"):
        if key in cli:
            cli[key] = Path(cli[key])
    return cli


def derived_trial(options, template, rate=None):
    """通过同一配置解析器派生单试次，重新生成与最终速率相符的请求计划。"""
    document = deepcopy(options.document)
    document["rounds"] = [row for row in document["rounds"] if row["name"] == template]
    document.pop("batch", None)
    cli = cli_values(options)
    cli["out"] = options.out / "preview" / f"{template}-{rate or 'configured'}"
    cli.pop("repeat", None)
    if rate is not None:
        cli["claim_rate"] = rate
    result = configure(cli, ROOT, document_override=document)
    return next(iter(result.rounds.values()))


def describe_plan(options):
    """生成可审阅的最终配置和请求数，不创建输出目录、进程或服务。"""
    rounds = {}
    for name, trial in options.rounds.items():
        archive = round_archive(trial)
        workload = trial.options.workload
        archive["request_counts"] = {kind: sum(row["kind"] == kind for row in workload.rows)
                                     for kind in ("claim", "redeem")}
        rounds[name] = archive
    batch = dict(options.batch)
    sequence = batch.get("sequence") or list(options.rounds)
    if batch.get("strategy") != "cpu_band":
        if batch.get("strategy") == "fixed_rate_steps":
            sequence = [name for name in sequence for _ in range(batch["repeat"])]
        else:
            sequence = sequence * batch.get("repeat", 1)
        seconds = sum(options.rounds[name].options.seconds for name in sequence)
        seconds += max(0, len(sequence) - 1) * batch["cooldown_seconds"]
    else:
        sequence = None
        seconds = None
    return {
        "mode": "steady_capacity", "config": str(options.config), "batch": batch,
        "selected_scenarios": getattr(options, "selected_scenarios", None),
        "sequence": sequence, "minimum_load_and_cooldown_seconds": seconds,
        **({"sequence_condition": "前档全过且实际受理随升档增加时才继续；时长按全档完成估算"}
           if batch.get("strategy") == "fixed_rate_steps" else {}),
        **({"sequence_condition": "当前档有效且通过全部业务门槛才升档，任何未通过或无效即停，最多四场"}
           if batch.get("strategy") == "redemption_steps" else {}),
        "rounds": rounds, "cpu": options.cpu.requested if options.cpu else None,
        "jar": str(options.jar), "agent": str(options.agent) if options.agent else None,
        "note": "预估仅含请求窗口和轮间静置；服务准备、排空、回收和重试另计",
    }


def validate_batch_plan(options):
    """预览和正式执行共用补档预算检查，资源创建前验证所有可能的请求规模。"""
    settings = options.batch
    if settings.get("strategy") == "redemption_steps":
        from redemption_capacity import validate_steps
        validate_steps([round_archive(options.rounds[name]) for name in settings["sequence"]])
    if settings.get("strategy") == "fixed_rate_steps":
        previous_rate, reference = 0, None
        for name in settings["sequence"]:
            trial = options.rounds[name]
            plan = deepcopy(round_archive(trial))
            stages = [s for s in plan.get("stages", []) if s.get("fixed_rate_calibration")]
            rate = trial.options.rate
            if (rate <= previous_rate or len(stages) != 1 or stages[0]["claim_rate"] <= rate
                    or trial.options.effective_app["voucherx.claim.admission.adaptive"]
                    or plan["scenario"]["minimum_valid_trials"] != settings["repeat"]):
                raise ValueError(f"{name} 须逐档提高固定速率，长峰输入须超过令牌速率，轮数须一致")
            floor = stages[0].pop("grant_rate_min", None)
            expected = rate * trial.options.steady_thresholds["throughput_ratio_min"]
            if floor is None or not math.isclose(floor, expected):
                raise ValueError(f"{name} 吞吐门槛须以本档令牌速率为参照")
            for section in ("app_overrides", "effective_app"):
                plan[section].pop(RATE, None)
            plan["scenario"].pop("description", None)
            if reference is not None and plan != reference:
                raise ValueError(f"{name} 与首档的工作负载、参数或采集条件不一致")
            previous_rate, reference = rate, plan
    if settings.get("strategy") == "cpu_band":
        rates = set(range(settings["min_rate"], settings["max_rate"] + 1, 5))
        rates.update(settings["initial_rates"])
        rates.add(settings["max_rate"])
        for template in (settings["screen_round"], settings["confirm_round"]):
            for rate in sorted(rates):
                derived_trial(options, template, rate)


def qualifies(row):
    """候选必须同时有有效计量、业务通过和 CPU 区间命中。"""
    return not row.get("invalid") and not row.get("failures") and row.get("cpu_band_passed") is True


def next_screen_rate(rows, settings):
    """按批准的初始档、降档和有限夹逼规则选择下一个尚未测过的档位。"""
    tested = {row["claim_rate"] for row in rows}
    if len(tested) >= settings["max_screen_rounds"]:
        return None
    initial = settings["initial_rates"]
    if not rows:
        return initial[0]
    valid = [row for row in rows if not row.get("invalid")]
    if not valid:
        return None
    first = valid[0]
    first_high = first["cpu_pct"] > settings.get("cpu_max_pct", 70) or bool(first.get("failures"))
    # 首档超出目标或业务失败时先降档，不继续向上施压。
    if len(tested) == 1 and not first_high and len(initial) > 1:
        return initial[1]
    if any(qualifies(row) for row in valid):
        return None
    minimum, maximum = settings["min_rate"], settings["max_rate"]
    lower, upper = settings.get("cpu_min_pct", 50), settings.get("cpu_max_pct", 70)
    failures = [row for row in valid if row.get("failures")]
    lows = [row for row in valid if row["cpu_pct"] < lower and not row.get("failures")]
    highs = [row for row in valid if row["cpu_pct"] > upper]
    candidates = []
    if failures:
        candidates = [min(row["claim_rate"] for row in failures) - step for step in (25, 50, 75)]
    elif lows and highs:
        low, high = max(row["claim_rate"] for row in lows), min(row["claim_rate"] for row in highs)
        if low < high:
            middle = int(math.floor(((low + high) / 2) / 5 + .5)) * 5
            candidates = [middle]
    elif highs:
        candidates = [min(row["claim_rate"] for row in highs) - step for step in (25, 50, 75)]
    elif lows:
        candidates = [max(row["claim_rate"] for row in lows) + step for step in (25, 50, 75)]
    return next((value for value in candidates if minimum <= value <= maximum and value not in tested), None)


def candidate_rates(rows):
    """保留最多两个已通过短窗的档位，以负载升序安排确认轮。"""
    return sorted({row["claim_rate"] for row in rows if qualifies(row)})[:2]


def recommendation(rows, repetitions, center=60):
    """只从完整的固定次数长窗中选基线，失败和 CPU 出界不能被补跑覆盖。"""
    groups = {}
    for row in rows:
        if row["phase"] == "confirm" and not row.get("invalid"):
            groups.setdefault(row["claim_rate"], []).append(row)
    qualified = []
    for rate, members in groups.items():
        if len(members) == repetitions and all(qualifies(row) for row in members):
            average = statistics.mean(row["cpu_pct"] for row in members)
            qualified.append({"claim_rate": rate, "cpu_mean_pct": average,
                              "cpu_range_pct": [min(row["cpu_pct"] for row in members),
                                                max(row["cpu_pct"] for row in members)]})
    qualified.sort(key=lambda row: (round(abs(row["cpu_mean_pct"] - center), 1), row["claim_rate"]))
    return {"qualified": qualified, "recommended": qualified[0] if qualified else None}


def scenario_groups(rows, rounds):
    """同一冻结场景须恰好完成指定有效轮数；业务失败不得靠额外通过轮覆盖。"""
    groups = {}
    for name, trial in rounds.items():
        metadata = getattr(trial.options, "scenario", None)
        if not metadata:
            continue
        members = [row for row in rows if row["template"] == name]
        valid = [row for row in members if not row["invalid"]]
        expected = metadata["minimum_valid_trials"]
        reasons = []
        if len(valid) != expected:
            reasons.append("valid_trial_count")
        if any(row["failures"] for row in valid) or any(
                CORRECTNESS & set(row["failures"]) for row in members):
            reasons.append("business_failed")
        if not metadata["frozen"]:
            reasons.append("configuration_unfrozen")
        if any(not row.get("trial_eligible", False) for row in valid):
            reasons.append("trial_not_eligible")
        if len({row.get("logical_sha256") for row in valid}) > 1 or len({
                row.get("configuration_sha256") for row in valid}) > 1:
            reasons.append("configuration_mismatch")
        groups[name] = {
            "description": metadata["description"], "required_valid_trials": expected,
            "frozen": metadata["frozen"], "attempt_count": len(members), "valid_count": len(valid),
            "business_pass_count": sum(row.get("business_passed", not row["failures"]) is True for row in valid),
            "eligible_trial_count": sum(row.get("trial_eligible") is True for row in valid),
            "baseline_qualified": not reasons, "reasons": reasons,
            "attempts": [{"attempt": row["attempt"], "directory": row["directory"],
                          "invalid": row["invalid"], "failures": row["failures"],
                          "qualification_status": row.get("qualification_status")}
                         for row in members],
        }
    return groups


class Batch:
    """持有批次状态，子进程独立清理每轮资源后才开始静置。"""

    def __init__(self, options):
        self.options = options
        self.settings = options.batch
        self.attempts = []
        self.decisions = []
        self.retry_count = 0
        self.consecutive_invalid = 0
        self.last_finished = None
        self.child = None
        self.stopped = None
        self.hashes = {str(path.resolve()): frozen_hash(path) for path in
                       (options.jar, options.config, options.agent) if path is not None}
        sources = list((ROOT / "scripts/eval").glob("*.py"))
        sources += list((ROOT / "eval").glob("*/*.py"))
        sources += [ROOT / "eval/002-otel-impact/collector.yaml"]
        sources += sorted({(options.config.parent / trial.options.arrivals["file"]).resolve()
                           for trial in options.rounds.values() if getattr(trial.options, "arrivals", None)})
        self.hashes.update({str(path): frozen_hash(path) for path in sources})

    def save(self, status="running"):
        """每次尝试后写入完整状态，断线时可从原目录识别已完成工作。"""
        center = 60
        if self.settings.get("strategy") == "cpu_band":
            target = self.options.rounds[self.settings["confirm_round"]].options.targets["cpu"]
            center = (target["min_pct"] + target["max_pct"]) / 2
        report = {
            "status": status, "stop_reason": self.stopped, "attempts": self.attempts,
            "attempt_count": len(self.attempts),
            "valid_count": sum(not row["invalid"] for row in self.attempts),
            "business_pass_count": sum(not row["invalid"] and row.get("business_passed", not row["failures"]) is True
                                       for row in self.attempts),
            "retry_count": self.retry_count, "decisions": self.decisions,
            "scenarios": scenario_groups(self.attempts, self.options.rounds),
            **recommendation(self.attempts, self.settings.get("confirm_repetitions", 3), center),
        }
        if self.settings.get("strategy") == "redemption_steps":
            passed = [r for r in self.attempts if not r["invalid"] and not r["failures"] and r["business_passed"]]
            failed = next((r for r in self.attempts if not r["invalid"] and not r["business_passed"]), None)
            report["redemption_boundary"] = {
                "highest_passed": passed[-1]["redemption_capacity"] if passed else None,
                "first_valid_failure": ({"rates": failed.get("redemption_capacity"), "failures": failed["failures"]}
                                        if failed else None),
                "first_invalid": next((r["template"] for r in self.attempts if r["invalid"]), None),
                "highest_tested_is_lower_bound": len(passed) == 4,
            }
        write_json(self.options.out / "batch-summary.json", report)

    def verify_frozen(self):
        for path, digest in self.hashes.items():
            if frozen_hash(path) != digest:
                raise RuntimeError(f"批次冻结文件发生变化：{path}")

    def cooldown(self):
        if self.last_finished is None:
            return 0.0
        deadline = self.last_finished + self.settings["cooldown_seconds"]
        while time.monotonic() < deadline:
            time.sleep(min(1, deadline - time.monotonic()))
        return time.monotonic() - self.last_finished

    def resolve_invalid(self, row):
        """时钟或发生器异常须先检查证据；通过控制回执继续有限重试或结束。"""
        attention = self.options.out / "attention.json"
        resolution = self.options.out / "attention-resolution.json"
        if resolution.exists():
            resolution.unlink()
        write_json(attention, {"attempt": row["attempt"], "invalid": row["invalid"],
                               "required_action": "检查时钟/发生器证据后写 attention-resolution.json，action 为 retry 或 stop，附 reason"})
        self.save("needs_attention")
        print(f"需要检查无效计量：{attention}", flush=True)
        while not resolution.exists():
            time.sleep(1)
        answer = json.loads(resolution.read_text())
        if answer.get("action") not in ("retry", "stop") or not str(answer.get("reason", "")).strip():
            raise RuntimeError("无效的 attention-resolution.json，必须有 action 和排查 reason")
        archived = self.options.out / f"attention-resolution-{row['attempt']:03d}.json"
        resolution.rename(archived)
        attention.unlink()
        self.decisions.append({"kind": "invalid_resolution", "attempt": row["attempt"], **answer})
        self.save()
        return answer["action"] == "retry"

    def attempt(self, phase, template, rate, slot, retry):
        """一个试次一个子进程；原始退出码与评分结果分别归档。"""
        self.verify_frozen()
        gap = self.cooldown()
        self.verify_frozen()
        ordinal = len(self.attempts) + 1
        trial = derived_trial(self.options, template, rate)
        scope = self.options.out
        if getattr(trial.options, "scenario", None):
            scope = scope / "scenarios" / template
        directory = scope / "attempts" / f"{ordinal:03d}-{phase}-{template}-{rate or 'configured'}"
        directory.mkdir(parents=True)
        input_plan = round_archive(trial)
        write_json(directory / "input-plan.json", input_plan)
        command = [sys.executable, "-B", str(ROOT / "scripts/eval/run.py")]
        for key, value in self.options.cli.items():
            if key in {"out", "repeat"}:
                continue
            values = value if isinstance(value, list) else [value]
            for item in values:
                command += ["--" + key.replace("_", "-"), str(item)]
        command += ["--out", str(directory / "report"), "--worker-round", template,
                    "--jar", str(self.options.jar)]
        if self.options.agent:
            command += ["--agent", str(self.options.agent)]
        if rate is not None:
            command += ["--worker-rate", str(rate)]
        print(f"开始试次 {ordinal}：{phase} {trial.options.claim_rate}+{trial.options.redemption_rate}，静置 {gap:.3f}s", flush=True)
        started = time.monotonic()
        with (directory / "task.log").open("w") as log:
            self.child = subprocess.Popen(command, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT,
                                          start_new_session=True)
            try:
                code = self.child.wait()
            except BaseException:
                if self.child.poll() is None:
                    os.killpg(self.child.pid, signal.SIGTERM)
                try:
                    self.child.wait(timeout=90)
                except subprocess.TimeoutExpired:
                    os.killpg(self.child.pid, signal.SIGKILL)
                    self.child.wait()
                code = self.child.returncode
                (directory / "exit.status").write_text(str(code if code >= 0 else 128 - code) + "\n")
                raise
            finally:
                self.child = None
        code = code if code >= 0 else 128 - code
        (directory / "exit.status").write_text(str(code) + "\n")
        self.last_finished = time.monotonic()
        report = directory / "report/steady-summary.json"
        result = {}
        if report.is_file():
            document = json.loads(report.read_text())
            members = document.get("rounds", [document])
            if len(members) == 1:
                result = members[0]
        invalid = list(result.get("invalid", []))
        frozen_error = None
        try:
            self.verify_frozen()
        except (OSError, RuntimeError) as error:
            frozen_error = str(error)
            invalid.append("frozen_input_changed")
        if not result:
            invalid.append("missing_steady_report")
        elif result.get("logical_sha256") != trial.options.workload.logical_sha256:
            invalid.append("logical_plan_mismatch")
        environment_path = directory / "report/environment.json"
        observed_plan = None
        if environment_path.is_file():
            environment = json.loads(environment_path.read_text())
            observed_plan = environment.get("rounds", {}).get(template)
            if observed_plan != input_plan:
                invalid.append("configuration_mismatch")
            expected = self.hashes[str(self.options.jar.resolve())]
            if environment.get("jar_sha256") != expected:
                invalid.append("artifact_mismatch")
            if self.options.agent and environment.get("agent_sha256") != self.hashes[str(self.options.agent.resolve())]:
                invalid.append("artifact_mismatch")
        else:
            invalid.append("missing_environment")
        if code and not invalid and not (set(result.get("failures", [])) & CORRECTNESS):
            invalid.append("worker_exit")
        cpu = result.get("cpu", {}).get("service", {}).get("average_pct")
        if cpu is None or not math.isfinite(cpu):
            invalid.append("cpu_missing")
        row = {
            "attempt": ordinal, "slot": slot, "retry": retry, "phase": phase,
            "template": template, "claim_rate": trial.options.claim_rate,
            "directory": str(directory.relative_to(self.options.out)), "exit_status": code,
            "elapsed_seconds": self.last_finished - started, "cooldown_seconds": gap,
            "invalid": sorted(set(invalid)), "failures": result.get("failures", []),
            "business_passed": not invalid and result.get("business_passed", not result.get("failures", [])),
            "cpu_pct": cpu, "cpu_band_passed": result.get("cpu_band_passed"),
            "grant_tps": result.get("grant_tps"), "terminal_p99_ms": result.get("terminal_p99_ms"),
            "pending_last_minus_first": result.get("pending_last_minus_first"),
            "logical_sha256": trial.options.workload.logical_sha256,
            "configuration_sha256": hashlib.sha256(json.dumps(input_plan, sort_keys=True,
                                                               separators=(",", ":")).encode()).hexdigest(),
            "observed_configuration_sha256": hashlib.sha256(json.dumps(observed_plan, sort_keys=True,
                                                                        separators=(",", ":")).encode()).hexdigest()
            if observed_plan is not None else None,
            "frozen_input_error": frozen_error,
        }
        if phase == "redemption":
            capacity = result.get("redemption_capacity")
            if capacity is None:
                row["invalid"].append("missing_redemption_capacity")
                row["business_passed"] = False
            else:
                row["redemption_capacity"] = capacity["rates"]
                if result.get("scenario_match") is not True:
                    row["invalid"].append("redemption_dispatch_mismatch")
                    row["business_passed"] = False
        if phase == "calibrate":
            peaks = [s for s in result.get("stage_results", []) if "fixed_rate" in s]
            if len(peaks) == 1:
                peak = peaks[0]
                row["fixed_rate"] = peak["fixed_rate"]
                row["pressure"] = {key: peak[key] for key in (
                    "sent", "accepted_cohort", "overload_rejections", "grant_tps", "current_cohort_grant_tps",
                    "carry_in_grants", "entry_p99_ms", "accepted_entry_p99_ms", "rejection_p99_ms",
                    "terminal_p99_ms", "redemption_p99_ms", "redemption_success", "pending_peak",
                    "oldest_pending_peak_s")}
                sent = peak["sent"].get("claim", 0)
                row["pressure"]["overload_share"] = peak["overload_rejections"] / sent if sent else None
                row["recovery"] = [{k: s["recovery"].get(k) for k in (
                    "confirmed", "reason", "started_after_drop_seconds", "confirmed_after_drop_seconds")}
                    for s in result["stage_results"] if s["role"] == "recovery"]
                row["drain_seconds"] = result.get("drain_confirmed_upper_s")
                row["reconciliation"] = result["reconciliation"]
            else:
                row["invalid"].append("missing_fixed_rate_report")
                row["business_passed"] = False
        metadata = getattr(trial.options, "scenario", None)
        if metadata:
            if getattr(trial.options, "stages", None):
                row.update({key: result.get(key) for key in (
                    "scenario_match", "recovery_confirmed", "trial_eligible", "qualification_status")})
            else:
                eligible = (not row["invalid"] and not row["failures"] and metadata["frozen"]
                            and (not trial.options.targets.get("cpu") or row["cpu_band_passed"] is True))
                row.update(scenario_match=not row["invalid"] and not row["failures"],
                           recovery_confirmed=None, trial_eligible=bool(eligible),
                           qualification_status="eligible_trial" if eligible else "not_eligible")
        self.attempts.append(row)
        with (self.options.out / "attempts.jsonl").open("a") as journal:
            journal.write(json.dumps(row, ensure_ascii=False) + "\n")
        self.consecutive_invalid = self.consecutive_invalid + 1 if row["invalid"] else 0
        self.save()
        print(f"结束试次 {ordinal}：exit={code} CPU={cpu} invalid={row['invalid']} failures={row['failures']}", flush=True)
        return row

    def slot(self, phase, template, rate=None):
        """只替补计量无效的试次，业务失败和 CPU 未命中保留为有效结果。"""
        slot = f"{phase}-{len(self.attempts) + 1}"
        retries = self.settings["retry_invalid_per_round"]
        for retry in range(retries + 1):
            row = self.attempt(phase, template, rate, slot, retry)
            if set(row["failures"]) & CORRECTNESS:
                self.stopped = "business_correctness"
                return None
            if self.settings.get("strategy") == "fixed_rate_steps" and (
                    {"drained_with_evidence", "missing_fixed_rate_report"} & set(row["invalid"])):
                self.stopped = "missing_drain_or_calibration_evidence"
                return None
            if not row["invalid"]:
                return row
            if self.consecutive_invalid >= self.settings["stop_after_consecutive_invalid"]:
                self.stopped = "consecutive_invalid"
                return None
            step_exhausted = ("retry_invalid_per_step" in self.settings and
                              sum(r["retry"] > 0 for r in self.attempts if r["template"] == template)
                              >= self.settings["retry_invalid_per_step"])
            if retry >= retries or self.retry_count >= self.settings["retry_invalid_total"] or step_exhausted:
                self.stopped = "invalid_retry_budget"
                return None
            if set(row["invalid"]) & {"missing_steady_report", "worker_exit", "cpu_missing", "logical_plan_mismatch",
                                      "artifact_mismatch", "missing_environment", "configuration_mismatch",
                                      "frozen_input_changed"}:
                self.stopped = "worker_failure"
                return None
            if set(row["invalid"]) & {"wall_clock", "driver"} and not self.resolve_invalid(row):
                self.stopped = "invalid_operator_stop"
                return None
            self.retry_count += 1
        return None

    def explore(self):
        smoke = self.settings.get("smoke_round")
        if smoke:
            row = self.slot("smoke", smoke)
            if row is None or row["failures"]:
                self.stopped = self.stopped or "smoke_business_failure"
                return
        screens = []
        settings = dict(self.settings)
        target = self.options.rounds[settings["screen_round"]].options.targets["cpu"]
        settings.update(cpu_min_pct=target["min_pct"], cpu_max_pct=target["max_pct"])
        while (rate := next_screen_rate(screens, settings)) is not None:
            self.decisions.append({"kind": "screen", "claim_rate": rate,
                                   "previous_attempts": [row["attempt"] for row in screens]})
            row = self.slot("screen", settings["screen_round"], rate)
            if row is None:
                return
            screens.append(row)
        candidates = candidate_rates(screens)
        self.decisions.append({"kind": "candidates", "claim_rates": candidates})
        if not candidates:
            return
        repetitions = settings["confirm_repetitions"]
        if len(candidates) == 2:
            sequence = []
            for index in range(repetitions):
                sequence.extend(candidates if index % 2 == 0 else reversed(candidates))
        else:
            sequence = candidates * repetitions
        self.decisions.append({"kind": "confirmation_sequence", "claim_rates": sequence})
        self.save()
        for rate in sequence:
            if self.slot("confirm", settings["confirm_round"], rate) is None:
                return

    def calibrate_rates(self):
        """收齐每档有效轮再比较，正确性和排空缺证由 slot 即时停止。"""
        previous = None
        for name in self.settings["sequence"]:
            members = []
            for _ in range(self.settings["repeat"]):
                row = self.slot("calibrate", name)
                if row is None:
                    return
                members.append(row)
            accepted = [r["fixed_rate"]["accepted_per_second"] for r in members]
            grants = [r["pressure"]["grant_tps"] for r in members]
            median = statistics.median(accepted)
            reasons = {}
            for row in members:
                for reason in row["failures"]:
                    reasons[reason] = reasons.get(reason, 0) + 1
            self.decisions.append({
                "kind": "fixed_rate_step", "template": name, "valid": len(members),
                "passed": sum(r["business_passed"] and r["scenario_match"] is True for r in members),
                "failure_counts": reasons, "accepted_tps_median": median, "accepted_tps_range": [min(accepted), max(accepted)],
                "grant_tps_median": statistics.median(grants), "grant_tps_range": [min(grants), max(grants)],
            })
            if any(not r["business_passed"] or r["scenario_match"] is not True for r in members):
                self.stopped = "fixed_rate_step_failed"
                return
            if previous is not None and median <= previous:
                self.stopped = "accepted_rate_did_not_increase"
                return
            previous = median
            self.save()

    def run(self):
        validate_batch_plan(self.options)
        self.options.out.mkdir(parents=True, exist_ok=False)
        write_json(self.options.out / "plan.json", describe_plan(self.options))
        write_json(self.options.out / "frozen-inputs.json", self.hashes)
        self.save()
        try:
            if self.settings.get("strategy", "fixed") == "cpu_band":
                self.explore()
            elif self.settings["strategy"] == "fixed_rate_steps":
                self.calibrate_rates()
            elif self.settings["strategy"] == "redemption_steps":
                for template in self.settings["sequence"]:
                    row = self.slot("redemption", template)
                    if row is None:
                        break
                    if row["failures"] or not row["business_passed"]:
                        self.stopped = "redemption_step_failed"
                        break
            else:
                sequence = (self.settings.get("sequence") or list(self.options.rounds)) * self.settings.get("repeat", 1)
                for template in sequence:
                    if self.slot("fixed", template) is None:
                        break
        except BaseException as error:
            self.stopped = self.stopped or f"{type(error).__name__}: {error}"
            self.save("stopped")
            raise
        self.save("stopped" if self.stopped else "completed")
        if self.stopped:
            raise RuntimeError(f"批次已停止：{self.stopped}")


def execute_batch(options):
    """统一入口的批次分支；外层 WSL 启动器在整个调用期间持有源码锁。"""
    Batch(options).run()
