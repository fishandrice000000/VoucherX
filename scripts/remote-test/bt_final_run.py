#!/usr/bin/env python3
"""Run only the final campaign in the separately locked WSL job directory."""

import argparse
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import time

import bt_job
from bt_final_plan import (DIRECTED, GROUPS, ORDER, REHEARSAL_PREFIX, REPLACEMENT_VERSION,
                           SUPPLEMENT_ORDERS, SUPPLEMENT_VERSION, VARIABLE, config, fingerprint, identity)
from bt_score_environment import breaker_settings


MAX_ATTEMPTS = 4
MIN_FREE_BYTES = 15 * 1024**3
METHODS = {
    "dual-lock": "OrderLockIT#finalDualLock",
    "payment-race": "PaymentLedgerIT#finalPaymentRace",
    "mq-confirmation": "PurchaseDeliveryIT#finalBrokerConfirmation",
    "mq-redelivery": "PurchaseDeliveryIT#finalBrokerRedelivery",
    "mq-dead-letter": "PurchaseDeliveryIT#finalBrokerDeadLetter",
    "pool-isolation": "PurchaseDeliveryIT#finalPaymentIsolation",
}


def atomic(path, value):
    temp = path.with_suffix(".tmp")
    bt_job.write(temp, value)
    temp.replace(path)


def verify_environment(raw, counterpart, runtime, t):
    """Compare stable readbacks before either arm sends traffic."""
    expected_change = VARIABLE[t["final"]["group"]]
    observed = dict(settings={key: runtime[key] for key in bt_job.REPLAY_SETTINGS},
                    images={key: info["image"] for key, info in runtime["containers"].items()})
    observed["settings"]["requestedApp"] = {key: value for key, value in runtime["requestedApp"].items()
                                               if key != expected_change}
    if t["final"]["group"] == 6:
        if runtime["requestedApp"][expected_change] != (t["arm"] == "B"):
            raise ValueError("Unexpected payment breaker arm")
    if t["final"]["version"] in SUPPLEMENT_ORDERS:
        expected_breakers = breaker_settings(t, dependency_breakers=True)
        actual_breakers = runtime["breakerSettings"]
        if actual_breakers != expected_breakers:
            changed = sorted(key for key in expected_breakers.keys() | actual_breakers.keys()
                             if actual_breakers.get(key) != expected_breakers.get(key))
            raise ValueError(f"Unexpected breaker readback before traffic: {changed}")
        observed["breakerSettings"] = {key: value for key, value in actual_breakers.items()
                                       if key != expected_change}
    observed.update(
        masks={key: mask for key, mask in runtime["masks"].items()},
        artifacts=runtime["artifacts"],
        platformJar=runtime.get("revision"),
        brokerFlush=runtime["brokerFlushDiskType"],
        redo=runtime["mysqlRedoCapacityBytes"],
        logicalInputs=fingerprint(t),
        driverSocketMode=t["final"].get("socketMode"),
    )
    if counterpart is not None:
        if counterpart.exists():
            if json.loads(counterpart.read_text()) != observed:
                raise ValueError("The paired environment differs before traffic")
        else:
            atomic(counterpart, observed)
    bt_job.write(raw / "pair-environment.json", observed)


def component(raw, name):
    raw.mkdir()
    start = time.time_ns()
    reports = raw / "reports"
    reports.mkdir()
    evidence = raw / "originals.jsonl"
    cmd = [
        "mvn", "-B", "-ntp", f"-Dfinal.scenario={name}",
        f"-Dit.test={METHODS[name]}", "-Dfailsafe.failIfNoSpecifiedTests=true",
        f"-Dfinal.evidence={evidence}", "test-compile", "failsafe:integration-test", "failsafe:verify",
    ]
    bt_job.write(raw / "invocation.json", dict(command=cmd, startedNs=start, scenario=name))
    with (raw / "component.log").open("x") as log:
        status = subprocess.run(cmd, stdout=log, stderr=subprocess.STDOUT).returncode
    method = METHODS[name].split("#")[0]
    for path in (bt_job.ROOT / "target/failsafe-reports").glob("*"):
        if path.is_file() and (method in path.name or path.name == "failsafe-summary.xml"):
            shutil.copy2(path, reports / path.name)
    (raw / "exit.status").write_text(f"{status}\n")
    rows = [json.loads(line) for line in evidence.read_text().splitlines()] if evidence.exists() else []
    seen = sum(row.get("hit") is True for row in rows)
    required = 100 if name in ("dual-lock", "payment-race") else 60 if name == "pool-isolation" else 20
    result = dict(componentExit=status, required=required, evidenceRows=len(rows), hit=seen,
                  elapsedSeconds=(time.time_ns() - start) / 1e9, valid=seen >= required, businessPass=status == 0)
    bt_job.write(raw / "report.json", result)
    bt_job.write(raw / "sha256.json", {str(p.relative_to(raw)): bt_job.digest(p)
                 for p in sorted(raw.rglob("*")) if p.is_file() and p.name != "sha256.json"})
    return result


def perform(root, group, slot, action, state, collect_before_retry=False, recheck=False):
    key = f"{group:03d}/{slot}"
    history = state.setdefault(key, [])
    accepted = any(attempt.get("valid") for attempt in history)
    if (accepted and not recheck) or len(history) >= MAX_ATTEMPTS:
        return accepted
    parent = root / identity(group)
    parent.mkdir(exist_ok=True)
    for attempt in range(len(history) + 1, MAX_ATTEMPTS + 1):
        if shutil.disk_usage(root).free < MIN_FREE_BYTES:
            raise OSError("Final campaign paused below the recorded WSL disk floor")
        path = parent / f"{slot}-a{attempt}"
        if not path.exists():
            started = time.time_ns()
            try:
                result = action(path)
            except Exception as failure:
                path.mkdir(exist_ok=True)
                result = {"valid": False, "executionError": repr(failure)}
            atomic(path / "decision.json", dict(result, startedNs=started, finishedNs=time.time_ns()))
        if (path / "decision.json").exists():
            result = json.loads((path / "decision.json").read_text())
        else:
            result = {"valid": False, "executionError": "interrupted-before-receipt"}
            atomic(path / "decision.json", result)
        compact = {key: result[key] for key in ("valid", "componentExit", "executionExit", "businessPass", "executionError",
                                                "measurementIssueCount", "startedNs", "finishedNs") if key in result}
        history.append(dict(compact, path=str(path.relative_to(root)), attempt=attempt))
        atomic(root / "state.json", state)
        print(identity(group), slot, attempt, compact, flush=True)
        if result["valid"]:
            return True
        if collect_before_retry and attempt < MAX_ATTEMPTS:
            receipt = path / "collected.sha256"
            expected = bt_job.digest(path / "decision.json")
            deadline = time.monotonic() + 900
            while not receipt.is_file() or receipt.read_text().strip() != expected:
                if time.monotonic() >= deadline:
                    raise TimeoutError(f"Waiting for durable original collection: {path}")
                time.sleep(2)
    return False


def paired(root, work, groups, state, rehearsal_only=False, collect_before_retry=False, recheck=(), *, version=1):
    work.mkdir(exist_ok=True, parents=True)
    from bt_capacity_artifacts import prepare, prepare_broker

    build_start = time.time_ns()
    descriptor = {"series": "final-" + root.name, "revision": bt_job.output("git", "rev-parse", "HEAD")}
    payloads = work / descriptor["revision"]
    if not payloads.exists() and (work / "artifacts.json").exists():
        previous = json.loads((work / "artifacts.json").read_text()).get("key", {}).get("revision")
        # 最初的预跑沿用已校验的旧布局。设施修复使用该修订独立封存的制品。
        if previous == descriptor["revision"]:
            payloads = work
    payloads.mkdir(exist_ok=True)
    platform, mock, classes, proof, mode = prepare(payloads, descriptor, None, bt_job.write, {})
    broker = prepare_broker(payloads, descriptor, bt_job.write)
    artifacts = proof["artifacts"]
    phases = {"buildStart": build_start, "buildEnd": time.time_ns()}
    atomic(root / "build.json", dict(proof, broker=broker, mode=mode, phases=phases))
    all_valid = True
    for group in groups:
        order = SUPPLEMENT_ORDERS[version][group] if version in SUPPLEMENT_ORDERS else ORDER
        prerun_seed = order[0][0]
        prerun_prefix = REHEARSAL_PREFIX[version]

        def round_for(t, path, *, pair=None):
            error = bt_job.record_round(
                path, work / f"{group}-{path.name}", os.environ, t, classes, "split32",
                platform_cpus=8, foreground_maxima=(48, 96, 32), lock_resources=(32, 32),
                issue_resources=(32, 32), platform_jar=platform, mock_pay_delay=(100, 120),
                redo_capacity_bytes=bt_job.DEFAULT_REDO_CAPACITY_BYTES, build_phases=phases,
                expected_artifacts=artifacts, pair_environment=pair, mock_jar=mock,
                prebuilt_mock=proof["mockImage"], prebuilt_broker=broker,
            )
            report_path = path / "report.json"
            report = json.loads(report_path.read_text()) if report_path.exists() else {}
            return dict(valid=not error and report.get("valid") is True, executionError=error,
                        executionExit=int((path / "exit.status").read_text()),
                        businessPass=not report.get("businessIssues") if report else None,
                        measurementIssueCount=len(report.get("measurementIssues", [])))

        rehearsal_outcomes = []
        for arm in ("A", "B"):
            t = config(group, prerun_seed, arm, sample=True, version=version)
            slot = f"{prerun_prefix}-{arm.lower()}"
            valid = perform(root, group, slot, lambda path: round_for(t, path), state, collect_before_retry,
                            f"{group:03d}/{slot}" in recheck)
            rehearsal_outcomes.append(valid)
        # 渠道超时注入在两臂相同，任何一侧实际命中和对账均可校准接线。
        rehearsed = any(rehearsal_outcomes) if group == 6 and version == 1 else all(rehearsal_outcomes)
        if not rehearsed:
            all_valid = False
            for seed, arm in order:
                slot = f"{seed}-{arm.lower()}"
                key = f"{group:03d}/{slot}"
                state.setdefault(key, [dict(valid=False, skipped="prerun-exhausted")])
            atomic(root / "state.json", state)
            continue
        if rehearsal_only:
            continue
        for seed, arm in order:
            t = config(group, seed, arm, version=version)
            counterpart = payloads / f"{group}-{seed}.json"
            valid = perform(root, group, f"{seed}-{arm.lower()}",
                            lambda path: round_for(t, path, pair=counterpart), state, collect_before_retry)
            all_valid &= valid
    return all_valid


def validate_offline(groups, version):
    for group in (group for group in groups if group in VARIABLE):
        order = SUPPLEMENT_ORDERS[version][group] if version in SUPPLEMENT_ORDERS else ORDER
        hashes = {}
        for seed, arm in order:
            t = config(group, seed, arm, version=version)
            other = config(group, seed, "B" if arm == "A" else "A", version=version)
            assert fingerprint(t) == fingerprint(other)
            hashes[seed] = fingerprint(t)
        assert len(set(hashes.values())) == len(hashes)
    print("Final pair identities and independent seeds verified")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--offline", action="store_true")
    parser.add_argument("--groups", nargs="+", type=int, choices=GROUPS)
    supplement = parser.add_mutually_exclusive_group()
    supplement.add_argument("--supplement", action="store_true", help="Use the independent 14-arm supplement")
    supplement.add_argument("--supplement-replacement", action="store_true",
                            help="Use the independent 8-arm mixed supplement with seed 131706")
    parser.add_argument("--resume")
    parser.add_argument("--rehearsal-repair", help="Record a facility-only source correction before formal input")
    parser.add_argument("--repair-group", type=int, choices=VARIABLE, action="append", default=[],
                        help="Apply a facility repair to an independently invalid experimental group")
    parser.add_argument("--recheck", action="append", default=[],
                        choices=[f"{group:03d}/{prefix}-{arm}" for prefix in REHEARSAL_PREFIX.values()
                                 for group in VARIABLE for arm in "ab"])
    parser.add_argument("--await-collection", action="store_true")
    parser.add_argument("--rehearsal-only", action="store_true")
    args = parser.parse_args()
    if args.supplement_replacement:
        version = REPLACEMENT_VERSION
    elif args.supplement:
        version = SUPPLEMENT_VERSION
    else:
        version = 1
    order = SUPPLEMENT_ORDERS.get(version)
    if order is not None:
        groups = args.groups or list(order)
        if any(group not in order for group in groups) or len(set(groups)) != len(groups):
            parser.error(f"Expected distinct supplement groups from {', '.join(map(str, order))}")
    else:
        groups = args.groups or [1, 2, 7, 3, 4, 5, 6]
    validate_offline(groups, version)
    if args.offline:
        return 0
    if args.recheck and not args.rehearsal_repair:
        parser.error("A facilities repair receipt is required to recheck a successful calibration")
    runner = Path.home() / "voucherx-runner"
    out = Path(os.environ["VOUCHERX_RESULT_DIR"]).resolve(strict=True)
    if out.parent != runner / "results" or bt_job.ROOT != runner / "src":
        raise ValueError("Use the WSL source lock and start-job.sh")
    os.umask(0o077)

    def interrupted(*_):
        raise KeyboardInterrupt()

    signal.signal(signal.SIGTERM, interrupted)
    if args.resume:
        original = (out.parent / args.resume).resolve(strict=True)
        if original.parent != out.parent or not original.name.startswith("bt-final-"):
            raise ValueError("Resume only an existing final campaign")
        root = original
    else:
        root = out
    revision = bt_job.output("git", "rev-parse", "HEAD")
    if order is not None and bt_job.output("git", "status", "--porcelain", "--untracked-files=no"):
        raise ValueError("Supplement requires the committed source revision")
    manifest = root / "campaign.json"
    state = json.loads((root / "state.json").read_text()) if (root / "state.json").exists() else {}
    if manifest.exists():
        description = json.loads(manifest.read_text())
        if description.get("version", 1) != version:
            raise ValueError("Cannot resume a different final campaign version")
        if order is not None and description["groups"] != groups:
            raise ValueError("Cannot change the supplement group order on resume")
        if description["revision"] != revision:
            formal_runs = {slot: history for slot, history in state.items()
                           if slot.split("/")[1][:1].isdigit() and any("path" in row for row in history)}
            if not args.repair_group:
                allowed = not formal_runs
            else:
                affected = tuple(f"{group:03d}/" for group in args.repair_group)
                allowed = not any(key.startswith(affected) and any(row.get("valid") for row in history)
                                  for key, history in formal_runs.items())
            if not args.rehearsal_repair or not allowed:
                raise ValueError("The final campaign revision changed")
            description.setdefault("rehearsalRepairs", []).append(dict(previous=description["revision"],
                            current=revision, group=args.repair_group, reason=args.rehearsal_repair,
                            recheck=args.recheck, atNs=time.time_ns()))
            description["revision"] = revision
            atomic(manifest, description)
    else:
        description = dict(revision=revision, maxAttempts=MAX_ATTEMPTS, minDiskBytes=MIN_FREE_BYTES)
        if order is not None:
            description.update(version=version, officialOrder={group: order[group] for group in groups}, groups=groups)
        else:
            description.update(officialOrder=ORDER, directed=DIRECTED, groups=GROUPS)
        if version == REPLACEMENT_VERSION:
            description["replacement"] = dict(originalSeed=131703, replacementSeed=131706,
                                              reason="Two original attempts dispatched the final planned purchase after the formal window")
        atomic(manifest, description)
    valid = True
    for group in groups:
        for scenario in DIRECTED.get(group, ()):
            valid &= perform(root, group, scenario, lambda path: component(path, scenario), state, args.await_collection)
    groups = [n for n in groups if n in VARIABLE]
    if groups:
        valid &= paired(root, runner / "state" / "bt-final" / root.name, groups, state, args.rehearsal_only,
                        args.await_collection, args.recheck, version=version)
    return int(not valid)


if __name__ == "__main__":
    sys.exit(main())
