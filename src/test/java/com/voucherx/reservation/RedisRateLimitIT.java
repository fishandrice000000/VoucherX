package com.voucherx.reservation;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;

import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import com.voucherx.activity.ActivityVersion;
import com.voucherx.activity.TimeWindow;
import com.voucherx.admission.RedisRateLimitStore.AppliedRate;
import com.voucherx.observation.ClaimPipelineMetrics;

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
     * 旧轮次及确认丢失后重试的同轮均只读状态，继续使用原余额和补充时刻。
     * @throws Exception 无法执行测试 Redis 客户端操作
     */
    @Test
    void appliesNewRateOnceWithoutRefillingOnOldOrRepeatedRounds() throws Exception {
        String endpoint = "redis://" + REDIS.getHost() + ":" + REDIS.getMappedPort(6379);
        var config = new RedisClaimProperties(endpoint, Duration.ofSeconds(1), 10, 100, Duration.ofSeconds(15),
                Duration.ofSeconds(10), Duration.ofSeconds(3), 8, 50, 2);
        var store = new LuaReservationStore(config, Clock.systemUTC(), new ClaimPipelineMetrics(
                new io.micrometer.core.instrument.simple.SimpleMeterRegistry(), Clock.systemUTC()));
        var client = RedisClient.create(endpoint);
        try (var connection = client.connect()) {
            assertThat(store.current()).isEmpty();
            Instant now = Instant.now();
            String server = store.serverId();
            assertThat(store.prepareIfAbsent(new ActivityVersion(1, 1), server, 10,
                    new TimeWindow(now.minusSeconds(1), now.plusSeconds(60)))).isTrue();
            assertThat(store.current()).contains(new AppliedRate(1, 10));
            var commands = connection.sync();
            String ledger = "voucherx:reservation-ledger:" + server;
            commands.hset(ledger, "credit", "500");
            commands.hset(ledger, "last", Long.toString(now.toEpochMilli()));
            store.apply(new AppliedRate(4, 3));
            var applied = commands.hgetall(ledger);
            assertThat(Long.parseLong(applied.get("credit"))).isLessThan(100_000);
            assertThat(store.apply(new AppliedRate(4, 3))).isEqualTo(new AppliedRate(4, 3));
            assertThat(store.apply(new AppliedRate(3, 9))).isEqualTo(new AppliedRate(4, 3));
            assertThat(commands.hgetall(ledger)).isEqualTo(applied);
            assertThat(store.current()).contains(new AppliedRate(4, 3));
        } finally {
            store.shutdown();
            client.shutdown();
        }
    }
}
