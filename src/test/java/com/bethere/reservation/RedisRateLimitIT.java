package com.bethere.reservation;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import com.bethere.session.SessionVersion;
import com.bethere.session.TimeWindow;
import com.bethere.admission.RedisRateLimitStore.AppliedRate;
import com.bethere.purchase.SubmitPurchaseCommand;
import com.bethere.observation.PurchasePipelineMetrics;

import io.lettuce.core.RedisClient;

/** 用真实 Redis 核对调速、重放和令牌余额。 */
@Testcontainers
final class RedisRateLimitIT {

    /** 仅保存本测试的令牌状态。 */
    @Container
    private static final GenericContainer<?> REDIS = new GenericContainer<>("redis:7.4-alpine")
            .withExposedPorts(6379);

    /** 由 JUnit 创建测试实例。 */
    RedisRateLimitIT() {
    }

    /**
     * 清空仅供本测试类使用的 Redis，给每个用例相同账本起点。
     * @throws Exception 不能访问测试容器
     */
    @BeforeEach
    void clearRedis() throws Exception {
        assertThat(REDIS.execInContainer("redis-cli", "FLUSHDB").getExitCode()).isZero();
    }

    /**
     * 在真实预占成功后丢回执；从另一条连接核实额度、原归属和到期索引，随后按原号结清。
     * @throws Exception 隔离 Redis 容器或 Lua 调用失败
     */
    @Test
    void losesOnlyRegisteredNewReceiptAndKeepsReservation() throws Exception {
        String endpoint = "redis://" + REDIS.getHost() + ":" + REDIS.getMappedPort(6379);
        Clock clock = Clock.systemUTC();
        var store = new LuaReservationStore(properties(endpoint, 10, 8), clock,
                new PurchasePipelineMetrics(new io.micrometer.core.instrument.simple.SimpleMeterRegistry(), clock),
                breaker());
        var client = RedisClient.create(endpoint);
        try (var connection = client.connect()) {
            UUID target = UUID.randomUUID();
            var probe = new com.bethere.eval.ExperimentProbe(null, false, false);
            probe.register("lose-reservation", java.util.List.of(target));
            org.springframework.test.util.ReflectionTestUtils.setField(store, "experiment", probe);
            store.configureReserveEndpoint(probe, endpoint);
            var version = new SessionVersion(23, 1);
            Instant now = clock.instant();
            String server = store.serverId();
            var window = new TimeWindow(now.minusSeconds(2), now.plusSeconds(120));
            assertThat(store.prepareIfAbsent(version, server, 2, window)).isTrue();
            assertThat(store.enableIfReady(version, server, 2, window)).isTrue();
            var command = new SubmitPurchaseCommand(9, 23, target, now, false);
            assertThat(store.reserveOrReuse(command, version, server, true))
                    .isEqualTo(PurchaseReservationResult.Problem.OUTCOME_UNKNOWN);
            String base = "bethere:session:23:1";
            var redis = connection.sync();
            assertThat(redis.hget(base, "quota")).isEqualTo("1");
            assertThat(redis.hget(base + ":holders", "9")).isEqualTo(target.toString());
            assertThat(redis.zscore(base + ":due", "9:" + target)).isPositive();
            var held = store.findExistingReservation(version, server, 9, target).orElseThrow();
            assertThat(held.arrivedAt()).isEqualTo(now);
            assertThat(store.settleIfHeld(held.reservation(), RedisReservationStore.Settlement.LOCKED)).isTrue();
            assertThat(redis.hget(base + ":ordered", "9")).isEqualTo(target.toString());
            assertThat(redis.hget(base, "quota")).isEqualTo("1");
            var other = new SubmitPurchaseCommand(10, 23, UUID.randomUUID(), now, false);
            assertThat(store.reserveOrReuse(other, version, server, true))
                    .isInstanceOf(PurchaseReservationResult.Held.class);
        } finally {
            store.shutdown();
            client.shutdown();
        }
    }

    /**
     * 真实变速回读余额，同轮重试及旧轮查询只读原账本，初始化保留尚无余额的状态。
     * @throws Exception 无法执行测试 Redis 客户端操作
     */
    @Test
    void appliesNewRateOnceWithoutRefillingOnOldOrRepeatedRounds() throws Exception {
        String endpoint = "redis://" + REDIS.getHost() + ":" + REDIS.getMappedPort(6379);
        var config = new RedisPurchaseProperties(endpoint, Duration.ofSeconds(1), 10, 100, Duration.ofSeconds(15), 8,
                32);
        var store = new LuaReservationStore(config, Clock.systemUTC(), new PurchasePipelineMetrics(
                new io.micrometer.core.instrument.simple.SimpleMeterRegistry(), Clock.systemUTC()), breaker());
        var client = RedisClient.create(endpoint);
        try (var connection = client.connect()) {
            assertThat(store.current()).isEmpty();
            Instant now = Instant.now();
            String server = store.serverId();
            assertThat(store.prepareIfAbsent(new SessionVersion(1, 1), server, 10,
                    new TimeWindow(now.minusSeconds(1), now.plusSeconds(60)))).isTrue();
            assertThat(store.current()).contains(new AppliedRate(1, 10));
            var commands = connection.sync();
            String ledger = "bethere:reservation-ledger:" + server;
            commands.hdel(ledger, "rate-round", "rate");
            var initial = store.apply(new AppliedRate(1, 10));
            assertThat(initial.kind()).isEqualTo("initialized");
            assertThat(initial.creditMilli()).isNull();
            assertThat(initial.creditAtMs()).isNull();
            assertThat(commands.hget(ledger, "credit")).isNull();
            commands.hset(ledger, "credit", "500");
            commands.hset(ledger, "last", Long.toString(now.toEpochMilli()));
            var change = store.apply(new AppliedRate(4, 3));
            var applied = commands.hgetall(ledger);
            assertThat(Long.parseLong(applied.get("credit"))).isLessThan(100_000);
            assertThat(change.kind()).isEqualTo("changed");
            assertThat(change.creditMilli()).isEqualTo(Long.parseLong(applied.get("credit")));
            assertThat(change.creditAtMs()).isEqualTo(Long.parseLong(applied.get("last")));
            for (var target : java.util.List.of(new AppliedRate(4, 3), new AppliedRate(3, 9))) {
                var repeat = store.apply(target);
                assertThat(repeat.effective()).isEqualTo(new AppliedRate(4, 3));
                assertThat(repeat.kind()).isEqualTo("retained");
                assertThat(repeat.creditMilli()).isEqualTo(change.creditMilli());
                assertThat(repeat.creditAtMs()).isEqualTo(change.creditAtMs());
            }
            assertThat(commands.hgetall(ledger)).isEqualTo(applied);
            assertThat(store.current()).contains(new AppliedRate(4, 3));
        } finally {
            store.shutdown();
            client.shutdown();
        }
    }

    /**
     * 两个重建者竞争同一个租约，已过期的所有者不能写入或发布。分页中新增的原号进入待发布位图。
     * @throws Exception 无法连接测试 Redis 或确认脚本结果
     */
    @Test
    void fencesAnExpiredBuilderAndIncludesConcurrentReservations() throws Exception {
        String endpoint = "redis://" + REDIS.getHost() + ":" + REDIS.getMappedPort(6379);
        Clock clock = Clock.systemUTC();
        var store = new LuaReservationStore(properties(endpoint, 10, 8), clock,
                new PurchasePipelineMetrics(new io.micrometer.core.instrument.simple.SimpleMeterRegistry(), clock),
                breaker());
        var client = RedisClient.create(endpoint);
        try (var connection = client.connect()) {
            var commands = connection.sync();
            String server = store.serverId();
            var version = new SessionVersion(19, 1);
            Instant now = clock.instant();
            var window = new TimeWindow(now.minusSeconds(2), now.plusSeconds(60));
            assertThat(store.prepareIfAbsent(version, server, 1, window)).isTrue();
            assertThat(store.enableIfReady(version, server, 1, window)).isTrue();
            String ownerKey = "bethere:purchase-filter:owner";
            String leaseMillis = "37000";
            assertThat(store.call("index-begin", "first", leaseMillis)).isEqualTo(server);
            assertThat(commands.pttl(ownerKey)).isBetween(30_000L, 37_000L);
            assertThat(store.call("index-begin", "next", leaseMillis)).isEqualTo("WAIT");
            commands.pexpire(ownerKey, 1);
            org.awaitility.Awaitility.await().until(() -> commands.exists(ownerKey) == 0);
            assertThat(store.call("index-begin", "next", leaseMillis)).isEqualTo(server);
            assertThat(store.call("index-add", "first", server, leaseMillis, UUID.randomUUID().toString()))
                    .isEqualTo("LOST");
            assertThat(store.call("index-publish", "first", server)).isEqualTo("LOST");
            commands.pexpire(ownerKey, 8_000);
            commands.configSet("slowlog-log-slower-than", "0");
            try {
                assertThat(store.call("index-active", "next", server, leaseMillis, "0", "7")).isEqualTo("0");
                String calls = REDIS.execInContainer("redis-cli", "--raw", "SLOWLOG", "GET", "100").getStdout();
                assertThat(calls).containsPattern("(?i)hscan\\nbethere:active-purchases:.*\\n0\\ncount\\n7");
            } finally {
                commands.configSet("slowlog-log-slower-than", "-1");
            }
            assertThat(commands.pttl(ownerKey)).isBetween(30_000L, 37_000L);
            commands.pexpire(ownerKey, 8_000);
            UUID history = UUID.randomUUID();
            assertThat(store.call("index-add", "next", server, leaseMillis, history.toString())).isEqualTo("OK");
            assertThat(commands.pttl(ownerKey)).isBetween(30_000L, 37_000L);
            UUID id = UUID.randomUUID();
            assertThat(store.reserveOrReuse(new SubmitPurchaseCommand(15, 19, id, now, false), version, server, true))
                    .isInstanceOf(PurchaseReservationResult.Held.class);
            assertThat(store.call("index-probe", "0", id.toString())).isEqualTo("BUILD");
            assertThat(store.call("index-publish", "next", server)).isEqualTo("OK");
            assertThat(store.call("index-probe", "0", history.toString())).isEqualTo("MAYBE|" + server + "|");
            assertThat(store.call("index-probe", "0", id.toString())).isEqualTo("MAYBE|" + server + "|");
            commands.set("bethere:purchase-filter:ready", "previous-redis-process");
            assertThat(store.call("index-probe", "0", id.toString())).isEqualTo("BUILD");
        } finally {
            store.shutdown();
            client.shutdown();
        }
    }

    /**
     * Redis 实际按单版上限和总预算的较小值返回到期成员。小 COUNT 沿游标清理完旧版。
     * @throws Exception 无法读取真实 Redis 或核对清理命令
     */
    @Test
    void usesConfiguredInspectionBudgetAndCleanupHint() throws Exception {
        assertThatThrownBy(() -> properties("", 0, 1)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> properties("", 10, 0)).isInstanceOf(IllegalArgumentException.class);
        String endpoint = "redis://" + REDIS.getHost() + ":" + REDIS.getMappedPort(6379);
        Clock clock = Clock.systemUTC();
        var store = new LuaReservationStore(properties(endpoint, 10, 1), clock,
                new PurchasePipelineMetrics(new io.micrometer.core.instrument.simple.SimpleMeterRegistry(), clock),
                breaker());
        var client = RedisClient.create(endpoint);
        try (var connection = client.connect()) {
            Instant now = clock.instant();
            var window = new TimeWindow(now.minusSeconds(1), now.plusSeconds(120));
            var oldVersion = new SessionVersion(11, 1);
            String server = store.serverId();
            assertThat(store.prepareIfAbsent(oldVersion, server, 20, window)).isTrue();
            assertThat(store.enableIfReady(oldVersion, server, 20, window)).isTrue();
            for (long user = 1; user <= 11; user++) {
                var command = new SubmitPurchaseCommand(user, 11, UUID.randomUUID(), now, false);
                assertThat(store.reserveOrReuse(command, oldVersion, server, true))
                        .isInstanceOf(PurchaseReservationResult.Held.class);
            }
            assertThat(store.findDue(now.plusSeconds(30), 32).due()).hasSize(10);
            assertThat(store.findDue(now.plusSeconds(30), 3).due()).hasSize(3);

            var commands = connection.sync();
            commands.configSet("slowlog-log-slower-than", "0");
            var target = new SessionVersion(11, 2);
            assertThat(store.fenceBefore(target, server)).isTrue();
            String cursor = "H:0";
            for (int page = 0; page < 100 && !"DONE".equals(cursor); page++) {
                cursor = store.cleanBefore(target, server, cursor);
            }
            assertThat(cursor).isEqualTo("DONE");
            assertThat(commands.hlen("bethere:active-purchases:" + server)).isZero();
            assertThat(commands.exists("bethere:session:11:1")).isZero();
            assertThat(commands.hget("bethere:reservation-ledger:" + server, "count")).isEqualTo("0");
            String calls = REDIS.execInContainer("redis-cli", "--raw", "SLOWLOG", "GET", "100").getStdout();
            assertThat(calls).containsPattern("(?i)hscan\\nbethere:active-purchases:.*\\n[0-9]+\\ncount\\n1");
            assertThat(calls).containsPattern("(?i)sscan\\nbethere:versions-with-holds:.*\\n[0-9]+\\ncount\\n1");
            commands.configSet("slowlog-log-slower-than", "-1");
        } finally {
            store.shutdown();
            client.shutdown();
        }
    }

    /**
     * 真实预占 Lua 和只读 Lua 使用同一个许可。开路不增加占用，恢复后仍检查原实例。
     * @throws Exception Redis 容器或脚本执行失败
     */
    @Test
    void sharedBreakerBlocksReadsAndReservationsUntilRedisRecovers() throws Exception {
        String endpoint = "redis://" + REDIS.getHost() + ":" + REDIS.getMappedPort(6379);
        Clock clock = Clock.systemUTC();
        var meters = new io.micrometer.core.instrument.simple.SimpleMeterRegistry();
        var breaker = new com.bethere.admission.DependencyCircuitBreaker(Duration.ofSeconds(10),
                Duration.ofSeconds(1), 1, 50, 1);
        var store = new LuaReservationStore(properties(endpoint, 10, 8), clock,
                new PurchasePipelineMetrics(meters, clock), breaker);
        try {
            String server = store.serverId();
            var version = new SessionVersion(81, 1);
            var command = new SubmitPurchaseCommand(82, 81, java.util.UUID.randomUUID(), clock.instant(), false);
            breaker.tryAcquire().orElseThrow().complete(false);
            assertThatThrownBy(store::serverId).isInstanceOf(com.bethere.common.ResultUnavailableException.class);
            assertThat(store.reserveOrReuse(command, version, server, true))
                    .isEqualTo(PurchaseReservationResult.Problem.BREAKER_OPEN);
            org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(4)).until(() -> !breaker.rejecting());
            assertThat(store.serverId()).isEqualTo(server);
            assertThat(breaker.state()).isEqualTo(com.bethere.admission.CircuitBreaker.State.CLOSED);
            assertThat(meters.find("bethere.dependency.operations").tag("outcome", "breaker_rejected")
                    .counters()).hasSize(2);
        } finally {
            store.shutdown();
        }
    }

    /** @return 与部署默认值一致的独立 Redis 熔断器 */
    private static com.bethere.admission.CircuitBreaker breaker() {
        return new com.bethere.admission.DependencyCircuitBreaker(Duration.ofSeconds(10), Duration.ofSeconds(3),
                8, 50, 2);
    }

    /**
     * 创建使用真实 Redis 地址和指定巡检、清理预算的属性。
     * @param endpoint Redis URI 或校验用空值
     * @param perVersion 单版预算
     * @param cleanupCount 清理 COUNT 提示
     * @return 测试用购票属性
     */
    private static RedisPurchaseProperties properties(String endpoint, int perVersion, int cleanupCount) {
        return new RedisPurchaseProperties(endpoint, Duration.ofSeconds(1), 100, 100, Duration.ofSeconds(15),
                perVersion, cleanupCount);
    }
}
