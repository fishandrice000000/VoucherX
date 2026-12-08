"""从平台实参、Agent 初始化和本场 Collector 的起止计数核验采样接线。"""

import gzip
import json
from pathlib import Path
import re
from runpy import run_path


VERSION = re.compile(r"VersionLogger\s+-\s+opentelemetry-javaagent\s+-\s+version:\s*(\S+)")
DROPPED = re.compile(
    r"Failed to export (?:telemetry|spans)|Dropped \d+ spans|BatchSpanProcessor dropped", re.I
)
METERS = (
    "otelcol_receiver_accepted_spans",
    "otelcol_exporter_sent_spans",
    "otelcol_receiver_refused_spans",
    "otelcol_exporter_send_failed_spans",
)


def agent_line(state, line, number):
    if "VersionLogger" in line:
        version = VERSION.search(line)
        if version:
            state["versions"].append(version[1])
    if DROPPED.search(line):
        state["exportErrorLines"].append(number)


def tracing(s, runtime):
    ratio = s.trial["otelRatio"]
    proc = runtime.get("actualOtel")
    mask = runtime.get("masks", {}).get("collector")
    state = {**s.agent, "configuredRatio": ratio, "processEnvironment": proc, "collectorMask": mask}
    s.extra["otel"] = state
    if runtime.get("otelRatio") != ratio or not isinstance(proc, dict):
        s.problem("actual-otel-ratio", runtime.get("otelRatio"), proc)
    if not ratio:
        state["status"] = "disabled"
        if proc or mask is not None or state["versions"]:
            s.problem("unexpected-otel-agent-or-collector")
        return
    state["status"] = "unverified"
    if proc != {
        "OTEL_TRACES_SAMPLER": "parentbased_traceidratio",
        "OTEL_TRACES_SAMPLER_ARG": str(ratio),
        "OTEL_EXPORTER_OTLP_ENDPOINT": "http://127.0.0.1:14318",
    }:
        s.problem("actual-otel-sampler", proc)
    if state["versions"] != ["2.28.1"] or state["exportErrorLines"]:
        s.problem("otel-agent-initialization-or-export", state["versions"], state["exportErrorLines"])
    if mask != "10-11":
        s.problem("actual-cpu-mask", "collector", "10-11", mask)
    otel = s.root / "otel"
    names = ("before.prom", "after.prom", "traces.jsonl.gz")
    missing = [name for name in names if not (otel / name).is_file()]
    if missing:
        s.problem("missing-otel-evidence", *missing)
        return
    parser = run_path(str(Path(__file__).resolve().parents[2] / "eval/002-otel-impact/check-traces.py"))[
        "counters"
    ]
    try:
        counts = []
        for name in names[:2]:
            path = otel / name
            if not any(line.startswith("otelcol_process_") for line in path.read_text().splitlines()):
                s.problem("otel-collector-scrape-without-process-metrics", name)
            counts.append(parser(path))
        delta = {k: counts[1][k] - counts[0][k] for k in METERS}
        spans = 0
        with gzip.open(otel / names[-1], "rt", encoding="utf-8") as archive:
            for line in archive:
                for resource in json.loads(line)["resourceSpans"]:
                    spans += sum(len(scope["spans"]) for scope in resource["scopeSpans"])
        state.update(counterDelta=delta, fileSpans=spans)
        if delta[METERS[0]] != spans or delta[METERS[1]] != spans or delta[METERS[2]] or delta[METERS[3]]:
            s.problem("otel-span-count-mismatch", spans, delta)
        elif (
            proc
            and state["versions"] == ["2.28.1"]
            and not state["exportErrorLines"]
            and mask == "10-11"
            and not any(
                i["issue"]
                in (
                    "actual-otel-sampler",
                    "otel-collector-scrape-without-process-metrics",
                    "actual-otel-ratio",
                )
                for i in s.invalid
            )
        ):
            state["status"] = "sampled" if spans else "enabled-zero-samples"
    except (OSError, EOFError, ValueError, KeyError, TypeError) as err:
        s.problem("unreadable-otel-evidence", str(err))
