#!/usr/bin/env python3
"""将 VoucherX 的 OTel 归档导入 DuckDB，按轮统计并追查业务请求。"""

import argparse
import csv
from decimal import Decimal
import json
from pathlib import Path
import re
from runpy import run_path
import sys
from tempfile import TemporaryDirectory
import tomllib

import duckdb


HERE = Path(__file__).resolve().parent
HISTORICAL = run_path(str(HERE.parent / "002-otel-impact/check-traces.py"))
epoch_seconds = HISTORICAL["epoch_seconds"]
read_counters = HISTORICAL["counters"]
LOG_TRACE = HISTORICAL["LOG_TRACE"]
CLAIM = HISTORICAL["CLAIM"]
REDEEM = HISTORICAL["REDEEM"]
AGENT_EXPORT_ERROR = HISTORICAL["AGENT_EXPORT_ERROR"]
AGENT_QUEUE_DROP = re.compile(r"BatchSpanProcessor dropped (\d+) span\(s\).*because the queue is full", re.I)
CONFIRMED_AT = re.compile(r'\bconfirmed_at="([^"]+)"')
COLLECTOR_METRICS = (
    "otelcol_receiver_accepted_spans",
    "otelcol_exporter_sent_spans",
    "otelcol_receiver_refused_spans",
    "otelcol_exporter_send_failed_spans",
)


def ns(seconds):
    return int(Decimal(seconds) * 10**9)


def read_json(path):
    return json.loads(path.read_text(), parse_float=Decimal)


def steady_window(report, row):
    if "start_at_epoch" in row and "end_at_epoch" in row:
        return (ns(row["start_at_epoch"]), ns(row["end_at_epoch"]),
                "client/run.json + trial.json" if row.get("bethere") else "steady-summary.json")
    if not (report.parent.name == "raw" and report.parent.parent.name == "002-otel-impact"):
        raise ValueError("归档缺少稳态起止时间")
    summary = read_json(report / row["round"] / "summary.json")
    start = epoch_seconds(summary["window_start_at"]) + 30
    return ns(start), ns(start + 60), "002 summary.json + 30s warmup + 60s steady"


def sampling_config(report):
    environment = report / "environment.json"
    rounds = read_json(environment).get("rounds", {}) if environment.is_file() else {}
    measurement = report.parent / "measurement.json"
    fallback = read_json(measurement).get("sample_rate") if measurement.is_file() else None
    effective = report.parent / "effective.toml"
    config = effective if effective.is_file() else report.parent / "compare.toml"
    if not config.is_file():
        return rounds, fallback, {}, {}
    with config.open("rb") as stream:
        document = tomllib.load(stream)
    default = {"sampler": "always_on"} | document.get("environment", {}).get("otel", {})
    overrides = {
        entry["name"]: entry.get("environment", {}).get("otel", {})
        for entry in document.get("rounds", [])
    }
    return rounds, fallback, default, overrides


def sample_rate(sampling, round_name):
    rounds, fallback, default, overrides = sampling
    otel = rounds.get(round_name, {}).get("run_environment", {}).get("otel")
    if otel is None:
        override = overrides.get(round_name, {})
        if fallback is not None and not {"sampler", "sampler_arg"}.intersection(override):
            return fallback
        otel = default | override
    if otel.get("sampler") in ("always_on", "parentbased_always_on"):
        return 1.0
    if otel.get("sampler") in ("always_off", "parentbased_always_off"):
        return 0.0
    return otel.get("sampler_arg")


def collector_evidence(folder, count):
    before_path, after_path = folder / "before.prom", folder / "after.prom"
    before = read_counters(before_path) if before_path.is_file() else None
    after = read_counters(after_path) if after_path.is_file() else None
    matches = None
    if count is not None and before is not None and after is not None and all(
        key in after for key in COLLECTOR_METRICS
    ):
        accepted, sent, refused, failed = (after[key] - before[key] for key in COLLECTOR_METRICS)
        matches = accepted == sent == count and refused == failed == 0
    return before, after, matches


def confirmed_event(line):
    if match := CLAIM.search(line):
        if 'event="claim_acceptance_confirmed"' in line and 'first_acceptance="true"' in line:
            return match[1], "claim_acceptance_confirmed", None
        if 'event="claim_terminal_confirmed"' in line and 'first_completion="true"' in line:
            return match[1], "claim_terminal_confirmed", 'granted="true"' in line
    if 'first_redemption="true"' in line and (match := REDEEM.search(line)):
        return match[1], "redemption_confirmed", None
    return None


def import_events(db, path, run_id, round_name):
    if not path.is_file():
        return None, None
    dropped = 0
    errors = []
    with TemporaryDirectory(prefix="voucherx-otel-") as directory:
        csv_path = Path(directory) / "business-events.csv"
        with path.open(encoding="utf-8", errors="replace") as log, csv_path.open(
            "w", encoding="utf-8", newline=""
        ) as output:
            writer = csv.writer(output)
            for number, line in enumerate(log, 1):
                if AGENT_EXPORT_ERROR.search(line):
                    errors.append(number)
                if drop := AGENT_QUEUE_DROP.search(line):
                    dropped += int(drop[1])
                if event := confirmed_event(line):
                    request_id, name, granted = event
                    confirmed_at = CONFIRMED_AT.search(line)
                    timestamp = confirmed_at[1] if confirmed_at else line.split(maxsplit=1)[0]
                    trace = LOG_TRACE.search(line)
                    trace_id, span_id = trace.groups() if trace else (None, None)
                    writer.writerow((run_id, round_name, request_id, name, ns(epoch_seconds(timestamp)),
                                     trace_id, span_id, number, granted))
        if csv_path.stat().st_size:
            db.execute("COPY business_events FROM ? (FORMAT CSV, HEADER FALSE)", [str(csv_path)])
    return dropped, errors


def import_round(db, report, row, run_id, rate):
    round_name = row["round"]
    if Path(round_name).name != round_name or round_name in ("", ".", ".."):
        raise ValueError(f"无效轮次名 {round_name!r}")
    start, end, window_source = steady_window(report, row)
    if start >= end:
        raise ValueError("稳态起点必须早于终点")
    collector = report / "otel" if row.get("bethere") else report / "collector" / round_name
    span_path = collector / "traces.jsonl.gz"
    count = None
    if span_path.is_file():
        db.execute((HERE / "import-spans.sql").read_text(), [run_id, round_name, str(span_path)])
        count = db.execute("SELECT count(*) FROM spans WHERE run_id = ? AND round = ?",
                           [run_id, round_name]).fetchone()[0]
    enabled = row["otel"]
    if not enabled:
        status = "disabled"
    elif count is None:
        status = "missing"
    else:
        status = "present" if count else "empty"
    before, after, matches = collector_evidence(collector, count)
    app_log = report / "platform.log" if row.get("bethere") else report / round_name / "app.log"
    dropped, errors = import_events(db, app_log, run_id, round_name)
    pending_window = row.get("pending_growth_window_seconds", 10 if "pending_last_minus_first" in row else None)
    db.execute(
        """INSERT INTO rounds VALUES (
            ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
        )""",
        [run_id, round_name, str(report), enabled, rate if enabled else None, start, end, window_source,
         status, str(span_path) if count is not None else None, count,
         json.dumps(before) if before is not None else None,
         json.dumps(after) if after is not None else None, matches,
         str(app_log) if dropped is not None else None, dropped, errors,
         *(row.get(key) for key in ("grant_tps", "terminal_p99_ms", "redemption_p99_ms", "pending_last_minus_first")),
         pending_window],
    )


def rows(cursor):
    columns = [(name, kind == duckdb.sqltype("JSON")) for name, kind, *_ in cursor.description]
    if len({name for name, _ in columns}) != len(columns):
        raise ValueError("查询结果列名须唯一，请给同名列加别名")
    return [
        {name: json.loads(value) if is_json and value is not None else value
         for (name, is_json), value in zip(columns, values)}
        for values in cursor.fetchall()
    ]


def prepare(args):
    report = args.report.resolve()
    archive = report.parent
    run_id = args.run or (archive.parent.name if archive.name == "raw" else archive.name)
    if (report / "trial.json").is_file():
        trial = read_json(report / "trial.json")
        timing = read_json(report / "client/run.json")
        start = Decimal(timing["epochNs"]) / 10**9
        rate = trial["otelRatio"]
        candidates = [{"round": report.name, "bethere": True, "otel": bool(rate), "rate": rate,
                       "start_at_epoch": start, "end_at_epoch": start + trial["load"]["formalSeconds"]}]
        run_id = args.run or archive.name + "-" + report.name
    else:
        candidates = read_json(report / "steady-summary.json")["rounds"]
    selection = [row for row in candidates
                 if args.round is None or row["round"] == args.round]
    if not selection:
        raise ValueError("归档中没有匹配的轮次")
    if len({row["round"] for row in selection}) != len(selection):
        raise ValueError("归档的稳态报告含有重复轮次名")
    sampling = sampling_config(report)
    imported, reused = [], []
    args.db.parent.mkdir(parents=True, exist_ok=True)
    with duckdb.connect(str(args.db), config={"threads": "2"}) as db:
        db.execute("BEGIN")
        db.execute((HERE / "schema.sql").read_text())
        existing = db.execute("SELECT DISTINCT report FROM rounds WHERE run_id = ?", [run_id]).fetchall()
        if existing and existing != [(str(report),)]:
            raise ValueError(f"批次 {run_id!r} 已指向其他归档，请指定不同的 --run")
        for row in selection:
            name = row["round"]
            if db.execute("SELECT 1 FROM rounds WHERE run_id = ? AND round = ?", [run_id, name]).fetchone():
                reused.append(name)
                continue
            try:
                import_round(db, report, row, run_id, row.get("rate", sample_rate(sampling, name)))
            except (OSError, ValueError, KeyError, duckdb.Error) as error:
                raise ValueError(f"导入轮次 {name} 失败，{error}") from error
            imported.append(name)
        db.execute("COMMIT")
        manifest = rows(db.execute("SELECT * FROM rounds WHERE run_id = ? AND round IN ? ORDER BY round",
                                   [run_id, imported + reused]))
    return {"db": str(args.db.resolve()), "run_id": run_id, "imported": imported, "reused": reused, "rounds": manifest}


def query(db, args):
    sql = args.sql.read_text()
    statements = db.extract_statements(sql)
    if len(statements) != 1 or statements[0].type != duckdb.StatementType.SELECT:
        raise ValueError("查询文件须包含一条返回数据的 SELECT")
    return rows(db.execute(sql))


def trace(db, args):
    key = [args.run, args.round]
    manifest = rows(db.execute(
        "SELECT * FROM rounds WHERE run_id = ? AND round = ?", key
    ))
    if not manifest:
        raise ValueError("数据库中找不到指定批次和轮次")
    field, value = ("request_id", args.request_id) if args.request_id else ("trace_id", args.trace_id.lower())
    events = rows(db.execute(f"""
        SELECT * FROM business_events WHERE run_id = ? AND round = ? AND {field} = ?
        ORDER BY at_ns, app_log_line
    """, [*key, value]))
    trace_ids = {event["trace_id"] for event in events if event["trace_id"]}
    if args.trace_id:
        trace_ids.add(value)
    spans = rows(db.execute("""
        SELECT *, (end_ns - start_ns) / 1000000.0 AS duration_ms
        FROM spans WHERE run_id = ? AND round = ? AND trace_id IN ?
        ORDER BY start_ns, trace_id, span_id
    """, [*key, sorted(trace_ids)]))
    exported = {(span["trace_id"], span["span_id"]) for span in spans}
    for event in events:
        context = event["trace_id"], event["span_id"]
        event["span_evidence"] = (
            "found" if context in exported else "absent" if all(context) else "no_context"
        )
    return {
        "round": manifest[0],
        "lookup": {field: value},
        "trace_ids": sorted(trace_ids),
        "missing_trace_ids": sorted(trace_ids - {span["trace_id"] for span in spans}),
        "events": events,
        "spans": spans,
    }


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    importer = commands.add_parser("prepare", help="导入一个批次的离线归档")
    importer.add_argument("report", type=Path)
    importer.add_argument("--db", type=Path, required=True)
    importer.add_argument("--run", help="数据库中的批次名，默认使用归档目录名")
    importer.add_argument("--round", help="只导入指定轮次")

    reader = commands.add_parser("query", help="运行一份 SQL 查询")
    reader.add_argument("db", type=Path)
    reader.add_argument("--sql", type=Path, required=True)
    reader.add_argument("--format", choices=("json",), default="json")

    lookup = commands.add_parser("trace", help="按业务号或 trace ID 取证")
    lookup.add_argument("db", type=Path)
    lookup.add_argument("--run", required=True)
    lookup.add_argument("--round", required=True)
    search = lookup.add_mutually_exclusive_group(required=True)
    search.add_argument("--request-id", help="抢券请求 ID 或核销请求号")
    search.add_argument("--trace-id")
    return parser.parse_args()


def main():
    args = parse_args()
    try:
        if args.command == "prepare":
            result = prepare(args)
        else:
            with duckdb.connect(str(args.db), read_only=True, config={"enable_external_access": "false"}) as db:
                command = query if args.command == "query" else trace
                result = command(db, args)
        print(json.dumps(result, ensure_ascii=False, default=str, allow_nan=False))
    except (OSError, ValueError, KeyError, duckdb.Error) as error:
        print(str(error), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
