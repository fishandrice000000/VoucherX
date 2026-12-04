"""按发生器时间轴预置发券消费的减速窗口，并核对 JVM 的实际启停回执。"""

from concurrent.futures import ThreadPoolExecutor
import json
import time

from evidence import epoch_seconds, write_json


def pacing_stage(stages):
    return next((stage for stage in stages or () if "grant_pacing_rate" in stage), None)


def run_with_pacing(load, options, app, rows, seconds, during=None):
    stage = pacing_stage(options.stages)
    if stage is None:
        return load(options, app, rows, seconds, during)

    path = app.work / "grant-pacing.json"
    evidence = {"stage": stage["name"]}
    endpoint = "/actuator/grantpacing"

    status, before = app.request(endpoint, management=True)
    if status != 200 or not isinstance(before, dict) or before.get("rate") != 0:
        write_json(path, {**evidence, "before_status": status, "before": before})
        raise RuntimeError("发券减速管理端点未就绪或已安排其他计划")
    evidence["before"] = before

    def arm(starting):
        # 计划与发流共用单调时钟原点。同机 JVM 接收 Unix 毫秒，实际启停由 JVM 自行计时。
        origin_ms = round(time.time_ns() / 1_000_000 + (starting - time.monotonic()) * 1000)
        plan = {"rate": stage["grant_pacing_rate"], "startMs": origin_ms + stage["start_seconds"] * 1000,
                "endMs": origin_ms + stage["end_seconds"] * 1000}
        evidence["plan"] = plan
        evidence["arm_status"], evidence["armed"] = app.request(endpoint, management=True, body=plan)

    with ThreadPoolExecutor(max_workers=1) as pool:
        armed = None

        def prepare(starting):
            nonlocal armed
            armed = pool.submit(arm, starting)
            if during:
                during(starting)

        try:
            return load(options, app, rows, seconds, prepare)
        finally:
            try:
                if armed is not None:
                    armed.result()
                evidence["read_status"], evidence["final"] = app.request(endpoint, management=True)
            finally:
                write_json(path, evidence)


def pacing_evidence(work, stage, window_start, interval_ms):
    """在线评分与离线复算共用，边界误差最多为一个采样间隔。"""
    try:
        raw = json.loads((work / "grant-pacing.json").read_text())
        final = raw["final"]
        armed = raw["armed"]
        plan = raw["plan"]
        origin = float(epoch_seconds(window_start)) * 1000
        rate = stage["grant_pacing_rate"]
        if not all(isinstance(item, dict) for item in (final, armed, plan)):
            raise ValueError("缺少 JVM 减速回执")
        if not all(type(final.get(key)) is int for key in
                   ("rate", "startMs", "endMs", "enabledMs", "releasedMs", "permits")):
            raise ValueError("JVM 减速回执字段不完整")
        errors_ms = {
            name: round(final[key] - (origin + stage[boundary] * 1000), 3)
            for name, key, boundary in (("start", "enabledMs", "start_seconds"), ("end", "releasedMs", "end_seconds"))}
        keys = ("rate", "startMs", "endMs")
        return {
            "stage": stage["name"], "target_deliveries_per_second": rate, "receipt": final,
            "boundary_error_ms": errors_ms,
            "valid": (raw["stage"] == stage["name"] and raw["arm_status"] == raw["read_status"] == 200
                      and all(plan[k] == armed[k] == final[k] for k in keys) and final["rate"] == rate
                      and all(abs(final[key] - (origin + stage[boundary] * 1000)) <= interval_ms
                              for key, boundary in (("startMs", "start_seconds"), ("endMs", "end_seconds")))
                      and final["enabledMs"] < final["releasedMs"] and final["permits"] > 0
                      and all(abs(delta) <= interval_ms for delta in errors_ms.values())),
        }
    except (OSError, KeyError, TypeError, ValueError) as error:
        return {"stage": stage["name"], "valid": False, "error": str(error)}
