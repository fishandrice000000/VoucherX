"""从部署、计时与指标回执验证试次环境，分开保存请求值和实际值。"""

from collections import Counter, defaultdict
from bisect import bisect_right
import bt_mock
from bethere_ledger import OUTCOME_SETTING, OUTCOME_STORE
import bt_consumer_resources as consumers
from bt_plan import (DEPENDENCY_BREAKER_DEFAULTS, EXPERIMENT_B, FAST_RUN_PROFILE, GATE_FIXTURE_QUANTITY,
                     LEGACY_ADMISSION_DEFAULTS, LEGACY_MATRIX, NORMAL_RUN_KINDS, PAYMENT_TIMEOUT_KEY,
                     PAYMENT_BREAKER_DEFAULTS, PAYMENT_BREAKER_DEFAULTS_VERSION,
                     accounts, credential_identity, experiment_b_admission, fast_gate_fixtures, http_timeouts, payment_post,
                     rest_after_deploy_seconds)
from bt_score import MS, NS, body, delta_ms, in_window, distribution


def breaker_settings(trial, *, dependency_breakers, payment_breaker_defaults_version=None):
    """按冻结输入与运行器声明的默认版本核对实际配置。"""
    final = trial.get("final")
    if final is not None:
        from bt_final_plan import SUPPLEMENT_VERSION

        payment_breaker_defaults_version = (PAYMENT_BREAKER_DEFAULTS_VERSION
                                            if final["version"] == SUPPLEMENT_VERSION else None)
    expected = {"bethere.breaker.scope": "dependency-v1"} if dependency_breakers else {}
    for dep in (("redis", "rocketmq", "payment-channel") if dependency_breakers
                else ("redis-reserve", "mq-send", "new-payment")):
        short_payment_window = (dep == "payment-channel"
                                and payment_breaker_defaults_version == PAYMENT_BREAKER_DEFAULTS_VERSION)
        defaults = PAYMENT_BREAKER_DEFAULTS if short_payment_window else DEPENDENCY_BREAKER_DEFAULTS
        expected.update({f"bethere.breaker.{dep}.{tag}": value for tag, value in defaults.items()})
    expected.update({key: trial["app"][key] for key in expected if key in trial["app"]})
    return expected


def expected_settings(trial, requested_app=None, *, order_outcomes=False, dependency_breakers=False,
                      payment_breaker_defaults_version=None):
    # 旧归档未单列平台资源预算，按当时的 18 个消费者、40 个普通连接复算。
    requested_app = requested_app or {}
    expected = {
        "spring.datasource.hikari.maximum-pool-size": requested_app.get("spring.datasource.hikari.maximum-pool-size", 40),
        "spring.datasource.hikari.minimum-idle": 32,
        "bethere.check-in.datasource.hikari.maximum-pool-size": 4,
        "bethere.check-in.datasource.hikari.minimum-idle": 0,
        "bethere.admission.fixed-rate": requested_app.get("bethere.admission.fixed-rate",
                                                          LEGACY_ADMISSION_DEFAULTS["bethere.admission.fixed-rate"]),
        "bethere.admission.initial-rate": LEGACY_ADMISSION_DEFAULTS["bethere.admission.initial-rate"],
        "bethere.admission.minimum-rate": 10,
        "bethere.admission.maximum-rate": LEGACY_ADMISSION_DEFAULTS["bethere.admission.maximum-rate"],
        "bethere.admission.increase-step": LEGACY_ADMISSION_DEFAULTS["bethere.admission.increase-step"],
        "bethere.admission.decrease-factor": LEGACY_ADMISSION_DEFAULTS["bethere.admission.decrease-factor"],
        "bethere.admission.resume-rate": 50,
        "bethere.admission.warning-limit": LEGACY_ADMISSION_DEFAULTS["bethere.admission.warning-limit"],
        "bethere.admission.resume-limit": 60,
        "bethere.admission.sample-delay": "PT0.5S",
        "bethere.admission.sample-validity": "PT5S",
        "bethere.admission.growth-samples": 2,
        "bethere.admission.resume-samples": 2,
        "bethere.reservation.first-check-delay": "PT15S",
        "bethere.reservation.scan-delay": "PT1S",
        "bethere.reservation.batch-size": 32,
        "bethere.reservation.per-version-limit": 8,
        "bethere.order.payment-window": "PT10M",
        "bethere.inventory.default-bucket-count": 128,
        "bethere.inventory.max-bucket-attempts": 16,
        "bethere.background.concurrency": requested_app.get("bethere.background.concurrency", 18),
        "bethere.admission.protection-limit": 500,
        "bethere.admission.token-capacity": 100,
        "bethere.lookup.get-concurrency": 8,
        "bethere.lookup.get-per-second": 200,
        "bethere.lookup.post-concurrency": 8,
        "bethere.lookup.post-per-second": 200,
        "bethere.lookup.verification-concurrency": 2,
        "bethere.lookup.verification-per-second": 32,
        "bethere.payment.reconcile.concurrency": 4,
        "bethere.payment.reconcile.burst-capacity": 20,
        "bethere.payment.reconcile.rate-per-second": 20,
        "bethere.mq.send-timeout": "PT1S",
        "bethere.redis.command-timeout": "PT1S",
        "bethere.payment.http.call-timeout": "PT1S",
    }
    recovery_kinds = ("payment-notice", "issue-ticket") if order_outcomes else ("lock-order", "payment-notice", "issue-ticket")
    for kind in recovery_kinds:
        for tag, v in (
            ("batch-size", 64),
            ("first-check-delay", "PT5S"),
            ("retry-interval", "PT10S"),
            ("scan-delay", "PT0.5S"),
        ):
            expected[f"bethere.recovery.{kind}.{tag}"] = v
    if requested_app.get(consumers.PAYMENT_CONTRACT) == consumers.OUTBOX:
        expected = {key: value for key, value in expected.items()
                    if not key.startswith("bethere.recovery.payment-notice.")}
        expected.update({
            consumers.PAYMENT_CONTRACT: consumers.OUTBOX,
            **({"bethere.payment.confirmation-waiter-capacity": 512,
                "bethere.payment.executor.response-timeout": "PT5S"} if PAYMENT_TIMEOUT_KEY in trial.get("load", {})
               else {"bethere.payment.confirmation-wait": "PT0.25S"}),
            "bethere.payment.callback.threads": 32,
            "bethere.payment.callback.queue-capacity": 256,
            "bethere.payment.outbox.send-threads": 8,
            "bethere.payment.outbox.send-queue-capacity": 256,
            "bethere.payment.outbox.ack-writers": 1,
            "bethere.payment.outbox.ack-queue-capacity": 4096,
            "bethere.payment.outbox.ack-batch-size": 32,
            "bethere.payment.outbox.ack-max-wait": "PT0.1S",
            "bethere.payment.outbox.first-check-delay": "PT5S",
            "bethere.payment.outbox.scan-delay": "PT0.5S",
            "bethere.payment.outbox.batch-size": 64,
            "bethere.payment.outbox.retry-interval": "PT10S",
            "bethere.recovery.issue-ticket.first-check-delay": "PT30S",
            "bethere.recovery.issue-ticket.scan-delay": "PT5S",
            "bethere.recovery.issue-ticket.retry-interval": "PT30S",
            "bethere.recovery.issue-ticket.deadline-lead": "PT10S",
        })
    expected.update(breaker_settings(trial, dependency_breakers=dependency_breakers,
                                    payment_breaker_defaults_version=payment_breaker_defaults_version))
    expected.update({k: v for k, v in requested_app.items() if k.startswith((consumers.BASE, consumers.ORDINARY, consumers.SPLIT))})
    if order_outcomes:
        expected.update({
            "bethere.purchase.handoff": "broker",
            OUTCOME_SETTING: OUTCOME_STORE,
            "bethere.purchase.dead-letter.scan-delay": "PT10S",
            "bethere.purchase.dead-letter.cooldown": "PT1M",
            "bethere.purchase.dead-letter.rate-per-second": 16,
            "bethere.purchase.dead-letter.max-rounds": 2,
            "bethere.purchase.dead-letter.batch-size": 128,
            "bethere.purchase.delivery.pending-alert-age": "PT1M",
        })
    else:
        expected.update({k: v for k, v in requested_app.items() if k.startswith("bethere.purchase.registration.")})
        if "bethere.purchase.handoff" in requested_app:
            expected["bethere.purchase.handoff"] = requested_app["bethere.purchase.handoff"]
    if trial.get("capacity", {}).get("stage") == EXPERIMENT_B:
        expected.update(experiment_b_admission(trial["capacity"].get("admissionProfile")))
    expected.update({k: v for k, v in trial["app"].items() if not k.startswith("bethere.eval.")})
    return expected


def params(s, deployment, runtime):
    settings = deployment.get("settings", {})
    platform = settings.get("platform", {}).get("settings", {})
    channel = settings.get("channel", {}).get("settings", {})
    order_outcomes = getattr(s, "order_outcomes", False)
    dependency_breakers = platform.get("bethere.breaker.scope") == "dependency-v1"
    for k, v in expected_settings(s.trial, runtime.get("requestedApp"), order_outcomes=order_outcomes,
                                  dependency_breakers=dependency_breakers,
                                  payment_breaker_defaults_version=runtime.get("paymentBreakerDefaultsVersion")).items():
        want = str(v).lower()
        if k.endswith("delay") and want.endswith("s") and not want.startswith("pt"):
            want = "pt" + want
        if str(platform.get(k)).lower() != want:
            s.problem("actual-platform-setting", k, v, platform.get(k))
    if order_outcomes:
        obsolete = sorted(k for k in platform if k.startswith(("bethere.purchase.registration.", "bethere.recovery.lock-order.")))
        if obsolete:
            s.problem("obsolete-platform-setting", *obsolete)
    if getattr(s, "payment_outbox", False):
        obsolete = sorted(k for k in platform if k.startswith(("bethere.background.payment-notice.",
                          "bethere.recovery.payment-notice.", "bethere.payment.direct-confirm",
                          "bethere.payment.callback.fast-ack")))
        if PAYMENT_TIMEOUT_KEY in s.trial["load"] and "bethere.payment.confirmation-wait" in platform:
            obsolete.append("bethere.payment.confirmation-wait")
        if obsolete:
            s.problem("obsolete-payment-platform-setting", *obsolete)
        if s.trial["load"].get("purchaseSampling") == "three-of-four-by-phase":
            required_roster = credential_identity(accounts(s.trial))
            if runtime.get("credentialRoster") != required_roster:
                s.problem("frozen-credential-roster", required_roster, runtime.get("credentialRoster"))
            if runtime.get("platformMysqlMaxConnections") != 312 or sum(consumers.pool_budgets(platform).values()) != 244:
                s.problem("spec20-platform-pool-budget", runtime.get("platformMysqlMaxConnections"))
    if getattr(s, "mock_memory", False):
        for key, expected in runtime.get("requestedApp", {}).items():
            if key.startswith(("bethere.payment.executor.", "bethere.payment.merge-prepare",
                               "bethere.payment.direct-confirm", "bethere.payment.callback.fast-ack")):
                if str(platform.get(key)).lower() != str(expected).lower():
                    s.problem("actual-platform-setting", key, expected, platform.get(key))
        for k, v in bt_mock.expected_settings(runtime.get("requestedMockPayDelay", (None, None))).items():
            if channel.get(k) != v:
                s.problem("actual-mock-setting", k, v, channel.get(k))
    else:
        for k, v in (
            ("spring.datasource.hikari.maximum-pool-size", runtime.get("requestedMockPoolMaximum", 16)),
            ("spring.datasource.hikari.minimum-idle", 2),
        ):
            if channel.get(k) != v:
                s.problem("actual-mock-setting", k, v, channel.get(k))


def ordered_times(*timestamps):
    return all(type(stamp) is int and stamp >= 0 for stamp in timestamps) and all(
        start <= end for start, end in zip(timestamps, timestamps[1:])
    )


def fast_phases(s, lifecycle, runtime):
    """校对新试次从实际部署就绪至评分开始的阶段回执。"""
    phase_order = (
        "buildStart", "buildEnd", "setupStart", "credentialsStart", "credentialsEnd", "deployStart",
        "composeUpEnd", "proxyReady", "brokerReady", "platformReady", "observerReady", "deployEnd",
        "restStart", "restEnd", "driverStart", "driverEnd", "checksStart", "checksEnd", "snapshotStart",
        "snapshotEnd", "finalProofStart", "brokerArchiveStart", "brokerArchiveEnd", "finalProofEnd",
        "cleanupStart", "cleanupEnd", "exportStart", "exportEnd", "scoreStart",
    )
    if not ordered_times(*(lifecycle.get(name) for name in phase_order)):
        s.problem("fast-deployment-phase-order")
    rest_start, rest_end = (lifecycle.get(name) for name in ("restStartMonoNs", "restEndMonoNs"))
    wall_start, wall_end = (lifecycle.get(name) for name in ("restStart", "restEnd"))
    rest_ms = delta_ms(rest_end, rest_start) if ordered_times(rest_start, rest_end) else None
    wall_ms = delta_ms(wall_end, wall_start) if ordered_times(wall_start, wall_end) else None
    expected = rest_after_deploy_seconds(s.trial)
    if runtime.get("runProfile") != FAST_RUN_PROFILE or runtime.get("restAfterDeploySeconds") != expected:
        s.problem("fast-runtime-profile")
    if rest_ms is None or rest_ms < expected * 1000 or wall_ms is None or abs(wall_ms - rest_ms) > 10:
        s.problem("rest-after-deployment-too-short")
    first_clock = s.extra["clock"]["firstSampleNs"]
    if type(wall_start) is not int or first_clock is None or first_clock > wall_start + 250 * MS:
        s.problem("rest-observer-not-ready")

    intervals = {
        "build": ("buildStart", "buildEnd"),
        "deploymentPreparation": ("setupStart", "deployStart"),
        "credentials": ("credentialsStart", "credentialsEnd"),
        "composeUp": ("deployStart", "composeUpEnd"),
        "postChecks": ("checksStart", "checksEnd"),
        "snapshot": ("snapshotStart", "snapshotEnd"),
        "finalEvidence": ("finalProofStart", "finalProofEnd"),
        "brokerArchive": ("brokerArchiveStart", "brokerArchiveEnd"),
        "export": ("exportStart", "exportEnd"),
    }
    durations = {"restAfterDeploy": rest_ms, "restAfterDeployWall": wall_ms}
    for label, (start, end) in intervals.items():
        a, b = lifecycle.get(start), lifecycle.get(end)
        durations[label] = delta_ms(b, a) if ordered_times(a, b) else None
    for label in ("artifact", "mockImage"):
        start, end = lifecycle.get(label + "Start"), lifecycle.get(label + "End")
        if start is None and end is None and "capacity" not in s.trial:
            continue
        if ordered_times(lifecycle.get("buildStart"), start, end, lifecycle.get("buildEnd")):
            durations[label] = delta_ms(end, start)
        else:
            s.problem("fast-build-phase-order", label)
    return durations


def fast_readiness(s, lifecycle):
    """用发生器的独立回执约束夹具、工作进程、发流及清场时序。"""
    evidence = s.file("client/readiness.json", {})
    fixture, driver = (evidence.get(k, {}) for k in ("fixture", "driver"))
    fixture_start, fixture_end = (fixture.get(k, {}) for k in ("started", "finished"))
    driver_start, joined, released, cleanup_start, cleanup_end = (
        driver.get(k, {}) for k in ("started", "joined", "released", "cleanupStarted", "cleanupFinished")
    )
    points = (driver_start, fixture_start, fixture_end, joined, released, cleanup_start, cleanup_end)
    drain = s.extra.get("driverDrain", {})
    run = s.run
    warm_start, warm_end = run.get("warmupStartNs"), run.get("warmupEndNs")
    load = s.trial["load"]
    if (not all(ordered_times(*(point.get(clock) for point in points)) for clock in ("atNs", "monotonicNs"))
            or not ordered_times(lifecycle.get("restEnd"), lifecycle.get("driverStart"), driver_start.get("atNs"))
            or fixture_start.get("atNs") != run.get("prepStartNs")
            or not ordered_times(joined.get("atNs"), run.get("preparedNs"), released.get("atNs"),
                                 warm_start, warm_end, s.begin, s.end, s.stop, drain.get("atNs"),
                                 cleanup_start.get("atNs"), cleanup_end.get("atNs"), lifecycle.get("driverEnd"))
            or warm_end - warm_start != load["warmupSeconds"] * NS
            or s.stop - s.end != load["valleySeconds"] * NS):
        s.problem("fast-driver-phase-order")
    if "capacity" in s.trial:
        workers = driver.get("workers", {})
        plan_ready = driver.get("planReady", {})
        declared = {str(worker.get("cpu")): worker.get("readiness") for worker in run.get("workers", ())}
        valid = set(workers) == {"8", "9"} and workers == declared
        for clock in ("atNs", "monotonicNs"):
            valid &= ordered_times(fixture_end.get(clock), plan_ready.get(clock), joined.get(clock))
            for worker in workers.values():
                valid &= ordered_times(driver_start.get(clock), worker.get("bindingStarted", {}).get(clock),
                                       worker.get("bindingFinished", {}).get(clock), worker.get("ready", {}).get(clock),
                                       joined.get(clock))
                valid &= ordered_times(plan_ready.get(clock), worker.get("ready", {}).get(clock))
        if not valid:
            s.problem("fast-worker-readiness")
    if ordered_times(fixture_start.get("monotonicNs"), fixture_end.get("monotonicNs")):
        return delta_ms(fixture_end["monotonicNs"], fixture_start["monotonicNs"])
    return None


def audit_fast_gate(s):
    """校对新背景场次的库存和实际准备的冻结验票分母。"""
    fixtures = s.file("client/fixtures.json", {})
    gate = fixtures.get("gateSessionId")
    session = next((row for row in s.platform["sessions"] if row["id"] == gate), {})
    inventory = fixtures.get("gateInventory", {})
    planned = [row for row in s.plan if row["action"] == "gate"]
    tickets = {row["id"]: row for row in s.platform["tickets"] if row["session_id"] == gate}
    bound = {row.get("expectedTicketId") for row in planned}
    if (gate is None or gate in (fixtures.get("sessionId"), fixtures.get("warmupSessionId"))
            or (inventory.get("quantity"), inventory.get("buckets"), inventory.get("defaultedBuckets"))
            != (GATE_FIXTURE_QUANTITY, 128, False)
            or (session.get("total_quantity"), session.get("bucket_count"), session.get("defaulted_buckets"))
            != (GATE_FIXTURE_QUANTITY, 128, 0)
            or not 0 < len(planned) <= GATE_FIXTURE_QUANTITY
            or fixtures.get("preparedGateTickets") != len(planned) or len(bound) != len(planned)
            or bound != tickets.keys()
            or any(row.get("expectedSessionId") != gate
                   or tickets.get(row.get("expectedTicketId"), {}).get("account_id") != row["accountId"]
                   for row in planned)):
        s.problem("fast-gate-fixture")


def environment(s):
    deploy = s.file("snapshot/deployment.json", {})
    runtime = s.file("runtime.json", {})
    lifecycle = s.file("deployment-phases.json", {})
    cpu_count = runtime.get("platformCpuCount", 4)
    if type(cpu_count) is not int or cpu_count not in consumers.PLATFORM_CPU_MASKS:
        s.problem("platform-cpu-count", cpu_count)
        cpu_count = 4
    masks = {
        **dict.fromkeys(consumers.PLATFORM_CPU_ROLES, consumers.PLATFORM_CPU_MASKS[cpu_count]),
        "mock-channel": "20-21",
        "proxy": "10-11",
        "collector-process": "10-11",
        "driver": "8,12,14,16,18" if s.batch == "bt-010" else "8-9",
    }
    actual = runtime.get("masks", {})
    if getattr(s, "mock_memory", False):
        if any(role == "channel-mysql" or mask == "22-23" for role, mask in actual.items()):
            s.problem("mock-reserved-cpu-mask")
        audit_mock(s, runtime, deploy)
    else:
        masks["channel-mysql"] = "22-23"
    for role, expected in masks.items():
        if actual.get(role) != expected:
            s.problem("actual-cpu-mask", role, expected, actual.get(role))
    queues = runtime.get("queues", [])
    if len(queues) != 1 or (queues[0].get("readQueueNums"), queues[0].get("writeQueueNums")) != (8, 8):
        s.problem("actual-mq-queues")
    jvm = runtime.get("jvmActual", "")
    flags = {token.removeprefix("-XX:") for token in jvm.split()}
    for flag in ("InitialHeapSize=268435456", "MaxHeapSize=805306368", f"ActiveProcessorCount={cpu_count}"):
        if flag not in flags:
            s.problem("actual-jvm", flag)
    from bt_score_otel import tracing

    tracing(s, runtime)
    if (
        not runtime.get("revision")
        or not runtime.get("artifacts")
        or deploy.get("revision") != runtime.get("revision")
    ):
        s.problem("deployment-revision")
    params(s, deploy, runtime)
    s.extra["environment"] = {
        "matrixSize": runtime.get("matrixSize", LEGACY_MATRIX),
        "masks": actual,
        "revision": runtime.get("revision"),
        "artifacts": runtime.get("artifacts"),
        "otelRatio": runtime.get("otelRatio"),
        "jvm": jvm,
        "queues": queues,
    }
    if getattr(s, "broker_handoff", False):
        flush = s.file("broker-config.json", {}).get("flushDiskType")
        if flush != "SYNC_FLUSH" or runtime.get("brokerFlushDiskType") != flush:
            s.problem("broker-flush-disk-type", flush, runtime.get("brokerFlushDiskType"))
        s.extra["environment"].update(purchaseHandoff="broker", brokerFlushDiskType=flush)
    if getattr(s, "order_outcomes", False):
        if runtime.get("outcomeStore") != OUTCOME_STORE:
            s.problem("missing-runtime-outcome-store", runtime.get("outcomeStore"))
        s.extra["environment"]["outcomeStore"] = OUTCOME_STORE
    if PAYMENT_TIMEOUT_KEY in s.trial["load"]:
        payment_http(s, runtime)
    run = s.run
    durations = {
        "deploy": delta_ms(lifecycle.get("deployEnd"), lifecycle.get("deployStart")),
        "restAfterDeploy": delta_ms(lifecycle.get("restEnd"), lifecycle.get("deployEnd")),
        "prepare": delta_ms(run.get("preparedNs"), run.get("prepStartNs")),
        "warmup": delta_ms(run.get("warmupEndNs"), run.get("warmupStartNs")),
        "formalInput": s.trial["load"]["formalSeconds"] * 1000,
        "valleyInput": s.trial["load"]["valleySeconds"] * 1000,
        "drainAndPostChecks": delta_ms(lifecycle.get("driverEnd"), s.stop),
        "cleanup": delta_ms(lifecycle.get("cleanupEnd"), lifecycle.get("cleanupStart")),
    }
    s.extra["phaseDurationsMs"] = durations
    if s.run_profile == FAST_RUN_PROFILE:
        durations.update(fast_phases(s, lifecycle, runtime))
        durations["fixture"] = fast_readiness(s, lifecycle)
        if fast_gate_fixtures(s.trial):
            audit_fast_gate(s)
    elif s.trial["kind"] in NORMAL_RUN_KINDS and (durations["restAfterDeploy"] or 0) < 60000:
        s.problem("rest-after-deployment-too-short")
    # 采集失败的行保留；采集稀疏时不能以零作无竞争的证据。
    gauges = []
    names = {"bethere.admission.pending", "bethere.admission.rate", "bethere.purchase.pending.oldest.seconds"}
    for row in s.rows("app-samples.jsonl"):
        if in_window(row["ns"], s.begin, s.end) and "error" not in row:
            gauges.append(
                {"ns": row["ns"], **{m["name"]: m["value"] for m in row["meters"] if m["name"] in names}}
            )
    locks = [r for r in s.rows("bucket-waits.jsonl") if in_window(r["ns"], s.begin, s.end) and "waits" in r]
    counts = Counter()
    roles = Counter()
    for row in locks:
        for w in row["waits"]:
            table = w.get("table", "inventory_bucket")
            counts[table] += 1
            roles[(table, w.get("waitingPool") or "unknown", w.get("blockingPool") or "unknown")] += 1
    waits = [{"ns": r["ns"], "waits": sum(w.get("table", "inventory_bucket") == "inventory_bucket" for w in r["waits"]),
              "connections": r.get("connections")} for r in locks]
    s.extra["windowSamples"] = {"admission": gauges, "bucketLocks": waits}
    s.extra["rowLockWaits"] = {"samples": len(locks), "edgesByTable": dict(counts),
        "byPool": [{"table": t, "waiting": w, "blocking": b, "observations": n}
                   for (t, w, b), n in roles.most_common()]}
    if s.trial["kind"] in ("formal", "rerun", "prerun") and (not gauges or not waits):
        s.problem("missing-formal-resource-samples")
    settings = runtime.get("requestedApp", {})
    if s.trial["kind"] in ("formal", "rerun", "prerun"):
        from bt_score_sampling import audit

        audit(s, runtime)
    final = s.file("final-queues.json", {})
    s.extra["endQueues"] = (final["groups"] if "groups" in final else final.get("brokerQueues", []))
    if not consumers.ready(final, settings):
        s.problem("missing-final-queue-progress")
    else:
        for name, group in consumers.groups(final).items():
            for row, q in consumers.pending(group):
                s.problem("undrained-broker-queue", name, row["queue"], row["maxOffset"],
                          q.get("localConsumedOffset"), business=True)
    if not getattr(s, "order_outcomes", False) and settings.get("bethere.purchase.registration.mode") == "adaptive":
        registered = None
        if getattr(s, "broker_handoff", False):
            registered = (rid for rid, row in s.requests.items() if row.get("accepted_at") is not None)
        s.extra["registrationBatches"] = registration_batches(s.event, s.begin, s.end, registered=registered)
    if consumers.BASE + "mode" in settings:
        consumer_windows(s, settings, final, runtime.get("mockPoolSource"))
    errors = s.file("execution-errors.json", [])
    if errors:
        s.problem("execution-errors", errors)


def payment_http(s, runtime):
    """核对发生器的实际时限，并分别保留客户端超时与平台返回的未知结论。"""
    expected = http_timeouts(s.trial)
    if s.run.get("httpTimeoutsMs") != expected or runtime.get("clientHttpTimeoutsMs") != expected:
        s.problem("client-http-timeout-receipt", expected, runtime.get("clientHttpTimeoutsMs"),
                  s.run.get("httpTimeoutsMs"))
    for worker in s.run.get("workers", ()):
        if worker.get("httpTimeoutsMs") != expected:
            s.problem("client-worker-http-timeout-receipt", worker.get("cpu"), expected)
    outcomes, mismatches = Counter(), 0
    for c in s.calls:
        payment = payment_post(c.get("method"), c.get("path", ""))
        if c.get("clientTimeoutMs") != expected["payment" if payment else "default"]:
            mismatches += 1
        if payment and c.get("sentNs") is not None:
            status, receipt = c["status"], body(c)
            if not status:
                outcomes["clientTimeout" if receipt.get("error") == "TimeoutError" else "clientTransportError"] += 1
            elif status == 504 and receipt.get("code") == "PAYMENT_RESULT_UNKNOWN":
                outcomes["platformUnknown"] += 1
            elif status == 503 and receipt.get("code") == "PAYMENT_BUSY":
                reasons = {"PREPARATION_CONNECTION": "preparationConnection",
                           "CHANNEL_CIRCUIT_OPEN": "channelCircuitOpen"}
                outcomes[reasons.get(receipt.get("reason"), "busyWithoutPreparationFailure")] += 1
    if mismatches:
        s.problem("client-http-timeout-mismatch", mismatches)
    s.extra["paymentHttp"] = {"timeoutsMs": expected, "outcomes": dict(outcomes)}



def audit_mock(s, runtime, deploy):
    opening = runtime.get("containers", {}).get("mock-channel", {})
    closing = s.file("mock-final-container.json", {})
    startup = runtime.get("mockStartupStatus", {})
    logged = deploy.get("settings", {}).get("channel", {})
    boot, run = runtime.get("mockBootId"), runtime.get("project")
    if (runtime.get("mockLedgerFormat") != bt_mock.FORMAT or not boot or not run
            or opening != closing or not opening.get("running") or opening.get("health") != "healthy"
            or opening.get("restarts") != 0 or not opening.get("containerId")
            or (startup.get("bootId"), startup.get("runId")) != (boot, run)
            or any(startup.get(k) != 0 for k in ("payments", "attempts", "sends"))
            or (logged.get("bootId"), logged.get("runId")) != (boot, run)):
        s.problem("mock-deployment-identity", boot, run)
    samples = []
    for r in s.rows("mock-ledger.jsonl"):
        if not r.get("error") and (r.get("bootId"), r.get("runId")) != (boot, run):
            s.problem("mock-sample-identity", r["ns"])
        if in_window(r["ns"], s.begin, s.end) and "heapUsedBytes" in r:
            samples.append(r)
    callbacks = s.channel["callbacks"]
    s.extra["mockLedger"] = {
        "runId": run,
        "bootId": boot,
        "results": dict(Counter(row["state"] for row in callbacks if "state" in row)),
        "httpSendAttempts": sum(r["sent_count"] for r in callbacks),
        "heapUsedBytes": distribution(row["heapUsedBytes"] for row in samples),
        "inFlightPeak": max((r["callbacks"]["IN_FLIGHT"] for r in samples), default=None),
        "scheduledPeak": max((r["scheduled"] for r in samples), default=None),
    }
    # 用实际渠道收悉与平台通知号关联，区分回调写入与直接收悉。
    notice_ids = {n["notice_id"] for n in s.platform["notices"]}
    s.extra["mockLedger"]["ackedWithoutNotice"] = sum(
        bool(row.get("acknowledged")) and row["notice_id"] not in notice_ids for row in callbacks
    )
    execution = defaultdict(list)
    prefixes = ("bethere.payment.executor.",)
    if PAYMENT_TIMEOUT_KEY in s.trial.get("load", {}):
        prefixes += ("bethere.payment.confirmation.flight", "bethere.payment.calls")
    for row in s.rows("app-samples.jsonl"):
        if in_window(row["ns"], s.begin, s.end):
            for meter in row.get("meters", ()):
                if meter["name"].startswith(prefixes):
                    tags = tuple(sorted(meter.get("tags", {}).items()))
                    execution[(meter["name"], meter["statistic"], tags)].append(meter["value"])
    s.extra["paymentExecutor"] = [
        {"meter": name, "statistic": statistic, "tags": dict(tags), **distribution(values),
         "first": values[0], "last": values[-1]}
        for (name, statistic, tags), values in sorted(execution.items())
    ]



def registration_batches(events, begin, end, *, registered=None):
    """提交次数按成功批次事件落窗，跨窗的逐笔回执单独用全场原号核对。"""
    all_batches = events.get("acceptance_batch", [])
    batches = [row for row in all_batches if in_window(row["atNs"], begin, end)]
    sizes = [len(row["requestIds"]) for row in batches]
    requests = sum(sizes)
    accepted_ids = registered if registered is not None else (row["requestId"] for row in events.get("accepted", []))
    accepted = Counter(accepted_ids)
    batched = Counter(rid for row in all_batches for rid in row["requestIds"])

    def summary(durations):
        ms = [value / 1_000_000 for value in durations]
        return dict(distribution(ms), mean=sum(ms) / len(ms) if ms else None)

    report = {
        "commits": len(batches),
        "commitsPerSecond": len(batches) * 1_000_000_000 / (end - begin),
        "requests": requests,
        "batchSize": dict(distribution(sizes), mean=requests / len(batches) if batches else None),
        "singleRowCommits": sizes.count(1),
        "queueMs": summary(ns for row in batches for ns in row["queueNs"]),
        "transactionMs": summary(row["transactionNs"] for row in batches),
        "commitMs": summary(row["commitNs"] for row in batches),
        "connectionMsPerRequest": sum(row["connectionNs"] for row in batches) / 1_000_000 / requests if requests else None,
        "allPhases": {
            "acceptedOutsideBatches": (accepted - batched).total(),
            "batchedWithoutAcceptance": (batched - accepted).total(),
            "repeatedInBatches": batched.total() - len(batched),
        },
    }
    if registered is not None:
        report["reconciledAgainst"] = "snapshot/platform.json:requests.accepted_at"
    return report


def consumer_windows(s, settings, final, mock_source):
    """从同窗首末累计计数和分组八队列观测复算占用、借连接与停发排空。"""
    windows = defaultdict(list)
    pools = defaultdict(list)
    complete = {}
    end_groups = consumers.groups(final)
    for row in s.rows("queue-progress.jsonl"):
        sample = row.get("diagnostics", {})
        if not consumers.ready(sample, settings):
            continue
        for name, group in consumers.groups(sample).items():
            if in_window(row["ns"], s.begin, s.end):
                windows[name].append((row["ns"], group))
            if row["ns"] >= s.stop:
                # 只在已经追到最终主题水位且缓存和在途均清零时开始计时。
                ends = {(q["queue"], q["maxOffset"]) for q in end_groups.get(name, {}).get("brokerQueues", [])}
                seen = {(q["queue"], q["maxOffset"]) for q in group["brokerQueues"]}
                if ends == seen and not list(consumers.pending(group)):
                    complete.setdefault(name, row["endedNs"])
                else:
                    complete.pop(name, None)
        if in_window(row["ns"], s.begin, s.end) and consumers.pools_ready(sample, settings):
            for name, pool in sample["pools"].items():
                pools[name].append(pool)
    mock_file = "mock-pool.jsonl" if mock_source == "process" else "channel-connections.jsonl"
    if not getattr(s, "mock_memory", False):
        for row in s.rows(mock_file):
            if in_window(row["ns"], s.begin, s.end) and "pool" in row:
                pools["mock"].append(row["pool"])
    s.extra["connectionPools"] = {k: consumers.pool_summary(v) for k, v in pools.items() if v}
    groups = {}
    for name, samples in windows.items():
        first_ns, first = samples[0]
        last_ns, last = samples[-1]
        duration = last_ns - first_ns
        if not duration:
            continue
        a, b = first["session"], last["session"]
        if name not in complete and name in end_groups and consumers.ready(final, settings):
            end = end_groups[name]
            if not list(consumers.pending(end)):
                complete[name] = end["brokerObservedMs"] * 1_000_000
        groups[name] = {
            "tag": last["tag"], "limit": b["limit"], "entered": b["entered"] - a["entered"],
            "exited": b["exited"] - a["exited"], "sampleSeconds": duration / 1e9,
            "fullPercent": 100 * (b["fullNanos"] - a["fullNanos"]) / duration,
            "meanActive": (b["occupiedNanos"] - a["occupiedNanos"]) / duration,
            "cachedPeak": max(sum(q["cached"] for q in g["queues"]) for _, g in samples),
            "drainObservedMs": delta_ms(complete.get(name), s.stop),
        }
    s.extra["consumerGroups"] = groups
    waits = defaultdict(list)
    for e in s.event["broker_store"]:
        if in_window(e["atNs"], s.begin, s.end) and not e.get("reconsume") and e.get("delivery") == "first":
            waits[e["kind"]].append(delta_ms(e["atNs"], e["brokerMs"] * 1_000_000))
    s.extra["firstBrokerToCallbackMs"] = {k: distribution(v) for k, v in waits.items()}
    # 以同一消息最近一次已开始的回调配对，重试与首投均计入成功回调的占用。
    starts = defaultdict(list)
    for e in s.event["broker_store"]:
        starts[(e["kind"], e["msgId"], e["businessId"])].append(e["atNs"])
    for times in starts.values():
        times.sort()
    durations = defaultdict(list)
    for e in s.event["message_applied"]:
        if in_window(e["atNs"], s.begin, s.end):
            candidates = starts.get((e["kind"], e["msgId"], e["businessId"]), [])
            pos = bisect_right(candidates, e["atNs"])
            if pos:
                durations[e["kind"]].append(delta_ms(e["atNs"], candidates[pos - 1]))
    s.extra["successfulCallbackMs"] = {k: {**distribution(v), "total": sum(v)} for k, v in durations.items()}
