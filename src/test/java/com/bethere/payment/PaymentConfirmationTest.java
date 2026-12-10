package com.bethere.payment;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

/** 控制两个入口的事务返回顺序，验证合并只认同一资金事实和已完成的裁决。 */
class PaymentConfirmationTest {
    /** 原支付号。 */
    private static final String PAYMENT = "40174fb1-d659-46d2-b1d1-45140eb35d36";
    /** 渠道实收与派发中的原尝试。 */
    private static final PaymentLedger.Progress START = new PaymentLedger.Progress(27, PAYMENT, "attempt",
            "SENT_UNKNOWN", "PAYMENT_VERIFYING", null);
    /** 同一首笔成功回执。 */
    private static final ChannelProtocol.Statement PAID = new ChannelProtocol.Statement(PAYMENT, 27, 18000,
            BigDecimal.TEN, "PAID", "attempt", "PAID", "charge", BigDecimal.ONE, null, null, 18000L, null);

    /** 同步事务暂未结束时，回调等待但不调用持久事务，每个不同通知号仍须各自核对。 */
    @Test
    void waitsForDirectCommitBeforeCheckingEachNotice() {
        var ledger = mock(PaymentLedger.class);
        var notices = mock(NoticeLedger.class);
        var committed = new CompletableFuture<Boolean>();
        var entered = new CompletableFuture<Void>();
        when(ledger.direct(27, "attempt", PAID)).thenAnswer(call -> {
            entered.complete(null);
            return committed.get(5, TimeUnit.SECONDS);
        });

        var confirmation = new PaymentConfirmation(ledger, notices, settings(Duration.ofSeconds(2)),
                new SimpleMeterRegistry(), 2, 8);
        try {
            var direct = CompletableFuture.runAsync(() -> confirmation.direct(START, PAID));
            entered.orTimeout(3, TimeUnit.SECONDS).join();
            var first = new ChannelProtocol.Notice(UUID.randomUUID().toString(), PAID);
            var second = new ChannelProtocol.Notice(UUID.randomUUID().toString(), PAID);
            var a = confirmation.receive(first);
            var b = confirmation.receive(second);
            assertThat(a).isNotDone();
            assertThat(b).isNotDone();
            verify(notices, never()).matchesConfirmed(any());
            committed.complete(true);
            assertThat(a.orTimeout(3, TimeUnit.SECONDS).join()).isEqualTo(NoticeLedger.Result.FAST);
            assertThat(b.orTimeout(3, TimeUnit.SECONDS).join()).isEqualTo(NoticeLedger.Result.FAST);
            direct.orTimeout(3, TimeUnit.SECONDS).join();
            verify(notices).hasAuditEvidence(first.noticeId());
            verify(notices).hasAuditEvidence(second.noticeId());
            verify(notices, never()).matchesConfirmed(any());
            verify(notices, never()).receive(any(), anyBoolean());
        } finally {
            confirmation.stop();
        }
    }

    /** 回调先到且仍在裁决时，跟随等待超时之后独立重新核实，先到者继续执行。 */
    @Test
    void takesOverAfterBoundedWaitWithoutCancellingTheLeader() {
        var ledger = mock(PaymentLedger.class);
        var notices = mock(NoticeLedger.class);
        var commit = new CompletableFuture<NoticeLedger.Result>();
        var entered = new CompletableFuture<Void>();
        var n = new ChannelProtocol.Notice(UUID.randomUUID().toString(), PAID);
        when(notices.receive(n, false)).thenAnswer(call -> {
            entered.complete(null);
            return commit.get(5, TimeUnit.SECONDS);
        });
        when(ledger.direct(27, "attempt", PAID)).thenReturn(true);
        var meters = new SimpleMeterRegistry();
        var confirmation = new PaymentConfirmation(ledger, notices, settings(Duration.ofMillis(20)), meters, 2, 8);
        try {
            var response = confirmation.receive(n);
            entered.orTimeout(3, TimeUnit.SECONDS).join();
            confirmation.direct(START, PAID);
            assertThat(response).isNotDone();
            verify(ledger).direct(27, "attempt", PAID);
            assertThat(meters.get("bethere.payment.confirmation.flight").tag("path", "takeover").counter().count())
                    .isOne();
            commit.complete(NoticeLedger.Result.CONFIRMED);
            assertThat(response.orTimeout(3, TimeUnit.SECONDS).join()).isEqualTo(NoticeLedger.Result.CONFIRMED);
        } finally {
            confirmation.stop();
        }
    }

    /** 回调执行者失败后，正在等候的同步回执重新确认，旧执行者的错误不会被当成收悉。 */
    @Test
    void takesOverAfterTheFirstTransactionFails() {
        var ledger = mock(PaymentLedger.class);
        var notices = mock(NoticeLedger.class);
        var commit = new CompletableFuture<NoticeLedger.Result>();
        var entered = new CompletableFuture<Void>();
        var n = new ChannelProtocol.Notice(UUID.randomUUID().toString(), PAID);
        when(notices.receive(n, false)).thenAnswer(call -> {
            entered.complete(null);
            return commit.join();
        });
        when(ledger.direct(27, "attempt", PAID)).thenReturn(true);
        var confirmation = new PaymentConfirmation(ledger, notices, settings(Duration.ofSeconds(2)),
                new SimpleMeterRegistry(), 2, 8);
        try {
            var response = confirmation.receive(n);
            entered.orTimeout(3, TimeUnit.SECONDS).join();
            var direct = CompletableFuture.runAsync(() -> confirmation.direct(START, PAID));
            assertThat(direct).isNotDone();
            commit.completeExceptionally(new IllegalStateException("事务被回滚"));
            direct.orTimeout(3, TimeUnit.SECONDS).join();
            assertThat(response).hasFailed();
            verify(ledger).direct(27, "attempt", PAID);
        } finally {
            confirmation.stop();
        }
    }

    /**
     * 创建本次合并等待预算。
     * @param wait 测试跟随请求等待的上限
     * @return 平台有效设置
     */
    private PaymentSettings settings(Duration wait) {
        return new PaymentSettings(null, null, null, true, wait);
    }
}
