package com.bethere.session;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.SimpleTransactionStatus;

import com.bethere.session.TicketSessionMapper.PurchaseEntry;
import com.bethere.purchase.PurchaseRequestMapper;
import com.bethere.reservation.PurchaseReservation;
import com.bethere.reservation.RedisPurchaseProperties;
import com.bethere.reservation.RedisReservationStore;
import com.bethere.reservation.RedisReservationStore.ZeroQuotaPage;
import com.bethere.reservation.RedisReservationVersionStore;

/** 核对场次轮转和零名额核查的配置页长进入实际读取与进度判断。 */
final class SessionScanSettingsTest {

    /** 由 JUnit 创建当前用例。 */
    SessionScanSettingsTest() {
    }

    /**
     * 整页继续向后，最后一页不足或恰好用完时都回到起点。
     * @param exact 场次总数是否恰为整页倍数
     */
    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    void scansFullAndFinalPagesThenWraps(boolean exact) {
        var sessions = mock(TicketSessionMapper.class);
        var requests = mock(PurchaseRequestMapper.class);
        var versions = mock(RedisReservationVersionStore.class);
        var redis = mock(RedisPurchaseProperties.class);
        var zero = mock(ZeroQuotaReview.class);
        var manager = mock(PlatformTransactionManager.class);
        when(redis.enabled()).thenReturn(true);
        when(sessions.scanForRecovery(0, 2)).thenReturn(List.of(session(1), session(2)));
        when(sessions.scanForRecovery(2, 2))
                .thenReturn(exact ? List.of(session(3), session(4)) : List.of(session(3)));
        when(sessions.scanForRecovery(4, 2)).thenReturn(List.of());
        var handoff = new com.bethere.purchase.PurchaseHandoff("mysql", "");
        var job = new InitialSessionEntry(sessions, requests, versions, Clock.systemUTC(), redis, zero, manager, 2,
                handoff);

        job.scanPublished();
        job.scanPublished();
        if (exact) {
            job.scanPublished();
        }
        job.scanPublished();

        var ordered = inOrder(sessions);
        ordered.verify(sessions).scanForRecovery(0, 2);
        ordered.verify(sessions).findPurchaseEntry(1);
        ordered.verify(sessions).findPurchaseEntry(2);
        ordered.verify(sessions).scanForRecovery(2, 2);
        ordered.verify(sessions).findPurchaseEntry(3);
        if (exact) {
            ordered.verify(sessions).findPurchaseEntry(4);
            ordered.verify(sessions).scanForRecovery(4, 2);
        }
        ordered.verify(sessions).scanForRecovery(0, 2);
        assertThatThrownBy(() -> new InitialSessionEntry(
                sessions, requests, versions, Clock.systemUTC(), redis, zero, manager, 0, handoff))
                .isInstanceOf(IllegalArgumentException.class);
    }

    /**
     * 以页长一检查两项占用。修订变化使旧进度失效，新的完整差额需重复两遍才能确认。
     * @throws Exception 无法读取模拟的 Redis 核查结果
     */
    @Test
    void restartsZeroQuotaPagingAfterRevisionChange() throws Exception {
        var redis = mock(RedisReservationStore.class);
        var stock = mock(StockBucketMapper.class);
        var requests = mock(PurchaseRequestMapper.class);
        var manager = mock(PlatformTransactionManager.class);
        when(manager.getTransaction(org.mockito.ArgumentMatchers.any()))
                .thenAnswer(call -> new SimpleTransactionStatus());
        when(stock.sumRemaining(1)).thenReturn(3L);
        Instant start = Instant.parse("2026-11-28T00:00:00Z");
        var time = new AtomicReference<>(start);
        var clock = mock(Clock.class);
        when(clock.instant()).thenAnswer(call -> time.get());
        var version = new SessionVersion(1, 1);
        var entry = new PurchaseEntry(1, SessionEntryState.OPEN, "server",
                new TimeWindow(start.minusSeconds(1), start.plusSeconds(60)), 3L, false, null);
        var first = new PurchaseReservation(1, 1, 1, UUID.randomUUID());
        var second = new PurchaseReservation(1, 1, 2, UUID.randomUUID());
        when(redis.readZeroQuota(version, "server", 0, 1, ""))
                .thenReturn(Optional.of(new ZeroQuotaPage("1", 2, List.of(first))),
                        Optional.of(new ZeroQuotaPage("2", 2, List.of(first))));
        when(redis.readZeroQuota(version, "server", 1, 1, "1")).thenReturn(Optional.empty());
        when(redis.readZeroQuota(version, "server", 1, 1, "2"))
                .thenReturn(Optional.of(new ZeroQuotaPage("2", 2, List.of(second))));
        var review = new ZeroQuotaReview(redis, stock, requests, clock, manager,
                Duration.ofSeconds(1), Duration.ofSeconds(10), 1);
        review.observe(version);
        time.set(start.plusSeconds(1));
        review.observe(version);

        for (int index = 0; index < 5; index++) {
            assertThat(review.hasUnexplainedQuota(version, entry)).isFalse();
        }
        assertThat(review.hasUnexplainedQuota(version, entry)).isTrue();
        var ordered = inOrder(redis);
        ordered.verify(redis).readZeroQuota(version, "server", 0, 1, "");
        ordered.verify(redis).readZeroQuota(version, "server", 1, 1, "1");
        ordered.verify(redis).readZeroQuota(version, "server", 0, 1, "");
        ordered.verify(redis).readZeroQuota(version, "server", 1, 1, "2");
        ordered.verify(redis).readZeroQuota(version, "server", 0, 1, "");
        ordered.verify(redis).readZeroQuota(version, "server", 1, 1, "2");
        assertThatThrownBy(() -> new ZeroQuotaReview(redis, stock, requests, clock, manager,
                Duration.ofSeconds(1), Duration.ofSeconds(10), 0)).isInstanceOf(IllegalArgumentException.class);
    }

    /**
     * 建立仅用于按主键遍历的场次行。
     * @param id 场次编号
     * @return 可用于场次轮转的记录
     */
    private static TicketSession session(long id) {
        return new TicketSession(id, 1, "page-" + id, null, 1, SessionEntryState.OPEN);
    }
}
