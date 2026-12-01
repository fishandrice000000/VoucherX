#!/usr/bin/env python3
"""007 专用有界串行控制器；只调用既有 run.py，不构建制品。"""

import argparse
from copy import deepcopy
import hashlib
import json
import math
import os
from pathlib import Path
import signal
import subprocess
import sys
import time
import tomllib


ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts/eval"))
from scenario_analysis import coverage

NAMES = {"007-1": "light-medium", "007-2": "opening-burst",
         "007-3": "repeated-burst", "007-4": "hotspot-background"}
CORRECTNESS = {"correctness", "stock_buckets"}
REVIEWABLE_MEASUREMENT = {
    "driver", "wall_clock", "pending_samples", "cpu_samples", "confirmation_pairs",
    "drained_with_evidence", "pool_probe", "otel", "commit_details", "sql_details",
    "scenario_driver", "scenario_confirmation_pairs", "warmup_cpu_samples",
}


def retryable_measurement(attempts):
    """仅已知计量项允许诊断后替补；身份、制品或退出回执缺失不能丢弃后补过。"""
    invalid = [key for row in attempts for key in row["invalid"]]
    normalized = [key.rsplit(":", 1)[-1] if key.startswith("stage:") else key for key in invalid]
    return bool(invalid) and all(key in REVIEWABLE_MEASUREMENT for key in normalized)


def digest(path):
    with Path(path).open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def fingerprint(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def read(path):
    return json.loads(Path(path).read_text())


def save(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_text(json.dumps(value, ensure_ascii=False, indent=2, allow_nan=False) + "\n")
    temporary.replace(path)


def toml_text(document):
    """输出本实验使用的标量、表和表数组；不引入额外运行依赖。"""
    lines = []

    def scalar(value):
        if isinstance(value, bool):
            return str(value).lower()
        if isinstance(value, list):
            return "[" + ", ".join(scalar(item) for item in value) + "]"
        return json.dumps(value, ensure_ascii=False, allow_nan=False)

    def table(values, prefix=()):
        for key, value in values.items():
            if value is not None and not isinstance(value, dict) and not (isinstance(value, list) and value and isinstance(value[0], dict)):
                lines.append(f"{json.dumps(key)} = {scalar(value)}")
        for key, value in values.items():
            name = prefix + (key,)
            heading = ".".join(json.dumps(part) for part in name)
            if isinstance(value, dict):
                lines.extend(("", f"[{heading}]"))
                table(value, name)
            elif isinstance(value, list) and value and isinstance(value[0], dict):
                for item in value:
                    lines.extend(("", f"[[{heading}]]"))
                    table(item, name)
    table(document)
    text = "\n".join(lines) + "\n"
    # 编排器不执行负载的预览同样验证自己输出的 TOML。
    tomllib.loads(text)
    return text


def next_peak(history, initial=300):
    """每个场景最多四个不同有效候选；唯一一次相邻 50 档之间的 25 档夹逼。"""
    if not history:
        return initial
    tested = {item["rate"] for item in history}
    if len(tested) >= 4 or any(item["fit"] for item in history):
        return None
    lows = [item["rate"] for item in history if item["business_passed"] and not item["overload"]]
    highs = [item["rate"] for item in history if not item["business_passed"]]
    brackets = [(low, high) for low in lows for high in highs if low < high]
    if brackets:
        low, high = min(brackets, key=lambda pair: pair[1] - pair[0])
        if high - low != 50 or any((rate - initial) % 50 for rate in tested):
            return None
        candidate = low + 25
    else:
        last = history[-1]
        if last["business_passed"] and last["overload"]:
            return None  # 其它场景形状不符，不能通过调高负载掩盖。
        candidate = last["rate"] + (50 if last["business_passed"] else -50)
    return candidate if 200 <= candidate <= 400 and candidate not in tested else None


def make_document(template, scene, low, high=None, pending=None, *, frozen=False, calibration=False, repeat=1):
    """保留模板环境，只替换已批准的 L/H、活动分配和冻结状态。"""
    document = deepcopy(template)
    selected = next(deepcopy(row) for row in document["rounds"] if row["name"] == NAMES[scene])
    document["rounds"] = [selected]
    document["load"]["claim_rate"] = low
    selected.setdefault("load", {})["claim_rate"] = low
    document["measurement"].update(warmup_seconds=90, warmup_low_rate_seconds=45, warmup_claim_rate_ratio=.5)
    document["measurement"].pop("steady_seconds", None)
    selected.pop("measurement", None)
    if scene == "007-4":
        selected.setdefault("fixtures", {})["hot_activity_share"] = (low - 25) / low
    if calibration:
        selected["stages"] = [{"name": "calibration", "role": "steady", "seconds": 180,
                               "claim_rate": low, "redemption_rate": 10, "activity_rates": [low - 25, 25]}]
    for stage in selected["stages"]:
        stage["claim_rate"] = high if stage["role"] == "burst" else low
        stage["redemption_rate"] = 10
        if stage["role"] == "burst":
            stage["grant_rate_min"] = 166.25
        if "activity_rates" in stage:
            stage["activity_rates"] = [stage["claim_rate"] - 25, 25]
    metadata = selected.setdefault("scenario", {})
    metadata.update(frozen=frozen, minimum_valid_trials=5,
                    description=f"{scene} {NAMES[scene]} L={low} H={high} R={pending}")
    if calibration:
        metadata["require_overload"] = False
    if pending is not None:
        metadata["recovery_pending_max"] = pending
    else:
        metadata.pop("recovery_pending_max", None)
    document["batch"] = {"strategy": "sequence", "sequence": [selected["name"]], "repeat": repeat,
                         "cooldown_seconds": 60, "retry_invalid_per_round": 0,
                         "retry_invalid_total": 0, "stop_after_consecutive_invalid": 2}
    return document


def group_verdict(attempts, expected, *, formal=False):
    valid = [row for row in attempts if not row["invalid"]]
    hard_invalid = sorted({key for row in attempts if row["invalid"] and not retryable_measurement([row])
                           for key in row["invalid"]})
    return {
        "valid_count": len(valid), "expected_valid_count": expected,
        "hard_invalid": hard_invalid,
        "business_pass_count": sum(row.get("business_passed") is True for row in valid),
        "qualified": not hard_invalid and len(valid) == expected and all(row.get("business_passed") is True
            and row.get("scenario_match") is True and (not formal or row.get("trial_eligible") is True) for row in valid)
            and not any(CORRECTNESS & set(row["failures"]) for row in attempts)
            and len({row["configuration_sha256"] for row in valid}) <= 1
            and len({row["logical_sha256"] for row in valid}) <= 1,
    }


def pending_reference(root, attempts):
    """只取合格轮完整 180 秒 steady 窗的有效 PENDING 最大值，不额外加容差。"""
    sources = []
    for attempt in attempts:
        if attempt["invalid"] or attempt.get("business_passed") is not True or attempt.get("scenario_match") is not True:
            raise ValueError("PENDING 参考不能使用无效或未合格轮")
        report = root / attempt["result_file"]
        result = read(report)["rounds"][0]
        stages = [stage for stage in result["stage_results"] if stage["role"] == "steady" and stage["seconds"] == 180]
        if len(stages) != 1:
            raise ValueError("参考轮须恰有一个完整 180 秒 steady 阶段")
        stage = stages[0]
        folder = report.parent / result["round"]
        config = read(folder / "app-config.json")
        rows, checked = coverage(read(folder / "admission.json"), stage["start_seconds"], stage["end_seconds"],
                                 config["observation"]["sample_interval_ms"] / 1000, observed=True)
        age_limit = min(5, config["observation"].get("admission_sample_validity_seconds", 5))
        valid = checked["valid"] and all(
            all(type(row.get(key)) in (int, float) and math.isfinite(row[key]) and row[key] >= 0
                for key in ("pending", "paused", "oldest_pending_seconds"))
            and type(row.get("sample.age.seconds")) in (int, float)
            and 0 <= row["sample.age.seconds"] <= age_limit for row in rows)
        if not valid:
            raise ValueError("PENDING 参考样本不完整或过期")
        peak = max(row["pending"] for row in rows)
        if peak != stage["pending_peak"]:
            raise ValueError("原始 PENDING 最大值与阶段回执不一致")
        sources.append({"result_file": attempt["result_file"], "stage": stage["name"],
                        "pending_max": peak, "sample_count": len(rows), "coverage": checked,
                        "start_seconds": stage["start_seconds"], "end_seconds": stage["end_seconds"],
                        "maximum_at_s": [row["at_s"] for row in rows if row["pending"] == peak],
                        "admission_sha256": digest(folder / "admission.json"),
                        "configuration_sha256": digest(folder / "app-config.json"),
                        "report_sha256": digest(report)})
    if not sources:
        raise ValueError("缺少 PENDING 参考轮")
    return {"value": max(row["pending_max"] for row in sources), "sources": sources}


class Attention(RuntimeError):
    pass


class Controller:
    """一个总任务串行持有状态；无效轮需显式诊断恢复，同组只补尚缺的有效槽。"""

    def __init__(self, args):
        self.args, self.root = args, args.result_root.resolve()
        self.last_finished_monotonic = None
        self.path = self.root / "execution-summary.json"
        self.template = tomllib.loads(args.template.read_text())
        self.jar, self.agent = args.jar.resolve(), args.agent.resolve()
        self.template["jar"] = str(self.jar)
        self.template["environment"]["otel"]["agent"] = str(self.agent)
        paths = [args.template.resolve(), self.jar, self.agent, ROOT / "eval/002-otel-impact/collector.yaml"]
        paths += list((ROOT / "scripts/eval").glob("*.py")) + list((ROOT / "eval").glob("*/*.py"))
        hashes = {str(path.resolve()): digest(path) for path in paths}
        if self.path.exists():
            if not args.resume:
                raise ValueError("结果目录已有控制回执；使用 --resume，不重复发压")
            self.state = read(self.path)
            if self.state["frozen_inputs"] != hashes:
                raise ValueError("总任务冻结的制品、配置或源码发生变化")
        else:
            if args.resume:
                raise ValueError("不存在可恢复的 execution-summary.json")
            self.state = {"version": 1, "status": "prepared", "frozen_inputs": hashes,
                          "last_cleanup_at": None, "consecutive_invalid": 0, "invocations": [],
                          "scenes": {name: {"status": "pending", "groups": {}, "history": [],
                                            "invalid_count": 0, "invalid_replacements": 0} for name in NAMES}}
        self.root.mkdir(parents=True, exist_ok=True)
        self.state["invocations"].append({"started_at": time.time(), "external_job": os.environ.get("VOUCHERX_RESULT_DIR"),
                                          "resume": args.resume, "ack_invalid": args.ack_invalid})
        if self.state["status"] == "needs_attention":
            attention = self.state["attention"]
            if not args.ack_invalid:
                raise Attention("查看 attention.json；诊断后以 --resume --ack-invalid 原因 恢复")
            scene = self.state["scenes"][attention["scene"]]
            if not attention.get("retry_allowed") or scene["invalid_replacements"] >= 2:
                raise Attention("该暂停不可自动替补，或本编号两个无效替补额度已用尽")
            scene["invalid_replacements"] += 1
            self.state.setdefault("resolutions", []).append({"at": time.time(), "reason": args.ack_invalid,
                                                             "attention": attention})
            self.state.pop("attention", None)
            self.state["status"] = "running"
        if self.state["status"] == "stopped":
            raise Attention("总任务已停止，不自动重开正式组")
        self.persist()

    def persist(self):
        save(self.path, self.state)

    def verify_frozen(self):
        for path, expected in self.state["frozen_inputs"].items():
            if digest(path) != expected:
                self.state.update(status="stopped", stop_reason="frozen_input_changed")
                self.persist()
                raise RuntimeError(f"冻结输入变化：{path}")

    def attention(self, scene, reason, *, retry_allowed=False):
        value = {"scene": scene, "reason": reason, "retry_allowed": retry_allowed,
                 "consecutive_invalid": self.state["consecutive_invalid"], "at": time.time()}
        self.state.update(status="needs_attention", attention=value)
        save(self.root / "attention.json", value)
        self.persist()
        raise Attention(reason)

    def cleanup_check(self):
        observed = subprocess.run(["docker", "ps", "-a", "--format", "{{.Names}}"],
                                  text=True, capture_output=True, check=True)
        remaining = [name for name in observed.stdout.splitlines() if name.startswith("vx06-")]
        if remaining:
            raise RuntimeError("评测容器尚未清理：" + ", ".join(remaining))
        for path in Path("/proc").glob("[0-9]*/cmdline"):
            try:
                command = path.read_bytes().split(b"\0")
            except (OSError, ProcessLookupError):
                continue
            if command and Path(os.fsdecode(command[0])).name == "java" and os.fsencode(self.jar) in command:
                raise RuntimeError(f"评测应用 JVM 尚未退出：PID {path.parent.name}")

    def cooldown(self):
        self.cleanup_check()
        if self.last_finished_monotonic is None:
            self.last_finished_monotonic = time.monotonic()
            self.state["last_cleanup_at"] = time.time()
            self.persist()
        waited = time.monotonic()
        while (remaining := self.last_finished_monotonic + 60 - time.monotonic()) > 0:
            time.sleep(min(1, remaining))
        return time.monotonic() - waited

    def ingest(self, scene, group, segment):
        """读取实际 batch/worker 退出回执；已完成记录只能读入一次。"""
        folder = self.root / segment["directory"]
        code = int((folder / "exit.status").read_text())
        summary_path = folder / "report/batch-summary.json"
        batch = read(summary_path) if summary_path.exists() else {}
        attempts = []
        for original in batch.get("attempts", []):
            row = deepcopy(original)
            directory = folder / "report" / row["directory"]
            report = directory / "report/steady-summary.json"
            row.update(directory=str(directory.relative_to(self.root)), result_file=str(report.relative_to(self.root)))
            if report.exists():
                result = read(report)["rounds"][0]
                row["overload"] = bool(result.get("scenario_witness")) and all(
                    item["observed"] for item in result["scenario_witness"])
                row["scenario_match_checks"] = result.get("scenario_match_checks", {})
                row["result_sha256"] = digest(report)
            else:
                row["invalid"] = sorted(set(row["invalid"]) | {"missing_steady_report"})
                row["overload"] = False
            attempts.append(row)
        if not attempts or code and not any(row["invalid"] or CORRECTNESS & set(row["failures"]) for row in attempts):
            attempts.append({"invalid": ["batch_exit_or_missing_receipt"], "failures": [],
                             "business_passed": False, "directory": segment["directory"],
                             "exit_status": code, "result_file": "", "overload": False})
        group["attempts"].extend(attempts)
        segment.update(status="finished", exit_status=code,
                       batch_summary_sha256=digest(summary_path) if summary_path.exists() else None)
        for row in attempts:
            self.state["consecutive_invalid"] = self.state["consecutive_invalid"] + 1 if row["invalid"] else 0
            self.state["scenes"][scene]["invalid_count"] += bool(row["invalid"])
        self.persist()
        if any(CORRECTNESS & set(row["failures"]) for row in attempts):
            self.state.update(status="stopped", stop_reason="business_correctness")
            self.persist()
            raise RuntimeError("正确性失败，整个 007 立即停止")
        self.cleanup_check()
        self.last_finished_monotonic = time.monotonic()
        self.state["last_cleanup_at"] = time.time()
        self.persist()
        if any(row["invalid"] for row in attempts):
            self.attention(scene, "计量或基础设施无效；需诊断后核对是否允许有限替补，连续两轮无效停止检查",
                           retry_allowed=retryable_measurement(attempts))

    def group(self, scene, phase, key, document, expected, *, formal=False):
        """一个逻辑组只有一份冻结计划；恢复只补未完成的有效槽。"""
        state = self.state["scenes"][scene]
        identity = f"{phase}/{key}"
        stable = deepcopy(document)
        stable["batch"].pop("repeat", None)
        expected_hash = fingerprint(stable)
        if identity not in state["groups"]:
            state["groups"][identity] = {"directory": f"{scene}/{identity}", "fingerprint": expected_hash,
                                         "expected": expected, "formal": formal, "segments": [], "attempts": []}
            self.persist()
        group = state["groups"][identity]
        if group["fingerprint"] != expected_hash or group["expected"] != expected:
            raise RuntimeError("已创建组的冻结计划或有效轮数改变")
        for row in group["attempts"]:
            if row.get("result_sha256") and digest(self.root / row["result_file"]) != row["result_sha256"]:
                raise RuntimeError("已完成试次的原始回执发生变化")
        for segment in group["segments"]:
            folder = self.root / segment["directory"]
            if digest(folder / "config.toml") != segment["config_sha256"]:
                raise RuntimeError("已保存的派生配置发生变化")
            if segment["status"] != "finished":
                if not (folder / "exit.status").exists():
                    self.attention(scene, "上次子批次没有退出回执，先排查仍运行的任务；不会重放")
                self.ingest(scene, group, segment)
        valid = [row for row in group["attempts"] if not row["invalid"]]
        if len(valid) > expected:
            raise RuntimeError("有效轮超出冻结数量，不能选取其中通过轮")
        if len(valid) < expected:
            self.verify_frozen()
            cooldown = self.cooldown()
            self.verify_frozen()
            ordinal = len(group["segments"]) + 1
            folder = self.root / group["directory"] / f"segment-{ordinal:03d}"
            folder.mkdir(parents=True, exist_ok=False)
            selected = deepcopy(document)
            selected["batch"]["repeat"] = expected - len(valid)
            config = folder / "config.toml"
            config.write_text(toml_text(selected))
            segment = {"directory": str(folder.relative_to(self.root)), "status": "running",
                       "config_sha256": digest(config), "requested_valid": expected - len(valid),
                       "cooldown_seconds": cooldown, "started_at": time.time()}
            group["segments"].append(segment)
            self.state.update(status="running", current_scene=scene, current_group=identity)
            self.persist()
            command = [sys.executable, "-B", str(ROOT / "scripts/eval/run.py"), "--config", str(config),
                       "--out", str(folder / "report"), "--jar", str(self.jar), "--agent", str(self.agent)]
            save(folder / "command.json", command)
            print(f"{scene} {identity}：执行 {expected - len(valid)} 个有效槽，静置完成", flush=True)
            with (folder / "task.log").open("w") as log:
                child = subprocess.Popen(command, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT,
                                         start_new_session=True)
                segment["pid"] = child.pid
                self.persist()
                try:
                    code = child.wait()
                except BaseException:
                    child.send_signal(signal.SIGINT)
                    try:
                        child.wait(timeout=120)
                    except subprocess.TimeoutExpired:
                        child.kill()
                        child.wait()
                    code = child.returncode
                    code = code if code >= 0 else 128 - code
                    (folder / "exit.status").write_text(str(code) + "\n")
                    raise
            code = code if code >= 0 else 128 - code
            (folder / "exit.status").write_text(str(code) + "\n")
            segment["finished_at"] = time.time()
            self.verify_frozen()
            self.ingest(scene, group, segment)
        group["verdict"] = group_verdict(group["attempts"], expected, formal=formal)
        if group["verdict"]["valid_count"] < expected:
            self.attention(scene, "子批次提前结束，不能自动重放缺少退出证据的有效槽")
        self.persist()
        return group

    def explore(self, scene, low, reference, initial):
        state = self.state["scenes"][scene]
        while "selected_rate" not in state:
            rate = next_peak(state["history"], initial)
            if rate is None:
                state["status"] = "no_matching_candidate"
                self.persist()
                return None
            document = make_document(self.template, scene, low, rate, reference)
            group = self.group(scene, "exploration", f"h{rate}", document, 1)
            row = next(row for row in group["attempts"] if not row["invalid"])
            checks = row.get("scenario_match_checks", {})
            if checks.get("dispatch_matches_plan") is not True or checks.get("cpu_target") is not True:
                self.attention(scene, "实际阶段形状或非过载场景条件不符，不能通过升降 H 掩盖")
            observation = {"rate": rate, "business_passed": row.get("business_passed") is True,
                           "overload": row.get("overload") is True,
                           "fit": row.get("business_passed") is True and row.get("scenario_match") is True}
            state["history"].append(observation)
            if observation["fit"]:
                state["selected_rate"] = rate
            self.persist()
        return state["selected_rate"]

    def confirm(self, scene, low, high, reference):
        document = make_document(self.template, scene, low, high, reference, frozen=True, repeat=5)
        group = self.group(scene, "confirmation", "frozen", document, 5, formal=True)
        self.state["scenes"][scene]["status"] = "qualified" if group["verdict"]["qualified"] else "formal_group_failed"
        self.persist()
        return group

    def run(self):
        self.verify_frozen()
        low_state = self.state["scenes"]["007-1"]
        if "selected_rate" not in low_state:
            for low in (100, 75, 50):
                group = self.group("007-1", "exploration", f"l{low}", make_document(self.template, "007-1", low), 1)
                row = next(row for row in group["attempts"] if not row["invalid"])
                checks = row.get("scenario_match_checks", {})
                if checks.get("dispatch_matches_plan") is not True or checks.get("overload_witness") is not True:
                    self.attention("007-1", "实际轻中负载形状不符，不能仅通过降 L 掩盖")
                if row.get("business_passed") is True and row.get("scenario_match") is True and row.get("cpu_pct", 101) <= 55:
                    low_state["selected_rate"] = low
                    self.persist()
                    break
        if "selected_rate" not in low_state:
            low_state["status"] = "no_matching_candidate"
            self.state.update(status="stopped", stop_reason="007-1_dependency_unqualified")
            self.persist()
            return
        low = low_state["selected_rate"]
        group = self.confirm("007-1", low, None, None)
        if not group["verdict"]["qualified"]:
            self.state.update(status="stopped", stop_reason="007-1_dependency_unqualified")
            self.persist()
            return
        if "pending_reference" not in low_state:
            low_state["pending_reference"] = pending_reference(self.root, [row for row in group["attempts"] if not row["invalid"]])
            self.persist()
        reference = low_state["pending_reference"]["value"]
        for scene in ("007-2", "007-3", "007-4"):
            state = self.state["scenes"][scene]
            if state["status"] in ("qualified", "formal_group_failed", "no_matching_candidate", "calibration_failed"):
                continue
            pending = reference
            if scene == "007-4":
                document = make_document(self.template, scene, low, calibration=True, repeat=3)
                calibration = self.group(scene, "calibration", "low-ab", document, 3)
                if not calibration["verdict"]["qualified"]:
                    state["status"] = "calibration_failed"
                    self.persist()
                    continue
                if "pending_reference" not in state:
                    state["pending_reference"] = pending_reference(self.root, [row for row in calibration["attempts"] if not row["invalid"]])
                    self.persist()
                pending = state["pending_reference"]["value"]
            initial = self.state["scenes"]["007-2"].get("selected_rate", 300) if scene != "007-2" else 300
            high = self.explore(scene, low, pending, initial)
            if high is not None:
                self.confirm(scene, low, high, pending)
        self.state.update(status="completed", all_baselines_qualified=all(
            value["status"] == "qualified" for value in self.state["scenes"].values()))
        self.persist()


def arguments(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    preview = commands.add_parser("plan", help="仅打印有界策略，不创建资源或执行负载")
    preview.add_argument("--template", type=Path, default=Path(__file__).with_name("candidates.toml"))
    run = commands.add_parser("run", help="在现有总 job 和源码锁内串行执行")
    run.add_argument("--template", type=Path, default=Path(__file__).with_name("candidates.toml"))
    run.add_argument("--result-root", type=Path, default=os.environ.get("VOUCHERX_RESULT_DIR"))
    run.add_argument("--jar", type=Path, required=True)
    run.add_argument("--agent", type=Path, required=True)
    run.add_argument("--resume", action="store_true")
    run.add_argument("--ack-invalid", help="诊断无效原因后，显式允许使用本编号的一个替补额度")
    args = parser.parse_args(argv)
    if args.command == "run" and args.result_root is None:
        parser.error("需要 --result-root 或 start-job.sh 提供的 VOUCHERX_RESULT_DIR")
    if args.command == "run" and args.ack_invalid and not args.resume:
        parser.error("--ack-invalid 只能与 --resume 一起使用")
    return args


def main(argv=None):
    args = arguments(argv)
    if args.command == "plan":
        template = tomllib.loads(args.template.read_text())
        print(json.dumps({"scenes": NAMES, "light_candidates": [100, 75, 50], "high_initial": 300,
                          "high_range": [200, 400], "high_step": 50, "maximum_peak_candidates": 4,
                          "one_bracket_step": 25, "formal_valid_trials_per_scene": 5,
                          "hotspot_calibration_valid_trials": 3, "invalid_replacements_per_scene": 2,
                          "cooldown_seconds": 60, "template_sha256": digest(args.template),
                          "template_scenarios": [row["name"] for row in template["rounds"]]},
                         ensure_ascii=False, indent=2))
        return 0
    controller = None
    try:
        controller = Controller(args)
        controller.run()
        return 0
    except Attention as error:
        print(f"暂停，需要诊断：{error}", file=sys.stderr, flush=True)
        return 75
    except BaseException as error:
        if controller is not None and controller.state["status"] != "stopped":
            controller.state.update(status="needs_attention", attention={
                "scene": controller.state.get("current_scene", "007-1"), "reason": str(error),
                "retry_allowed": False, "at": time.time()})
            save(controller.root / "attention.json", controller.state["attention"])
            controller.persist()
        print(f"执行停止：{type(error).__name__}: {error}", file=sys.stderr, flush=True)
        return error.code if isinstance(error, SystemExit) and isinstance(error.code, int) else 130 if isinstance(error, KeyboardInterrupt) else 1


def interrupted(signum, _frame):
    """把外层终止信号交给现有异常清理路径，等待独立会话中的子批次退出。"""
    raise SystemExit(128 + signum)


if __name__ == "__main__":
    signal.signal(signal.SIGHUP, interrupted)
    signal.signal(signal.SIGTERM, interrupted)
    raise SystemExit(main())
