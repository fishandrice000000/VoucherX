package com.bethere.payment;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.assertj.core.api.Assertions.*;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.*;

import java.math.BigDecimal;
import java.sql.SQLException;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.function.Consumer;
import com.bethere.payment.ChannelProtocol.Notice;
import com.bethere.payment.NoticeLedger.Account;
import com.bethere.payment.NoticeLedger.Result;
import com.bethere.payment.PaymentLedger.Progress;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.http.ResponseEntity;
import org.springframework.transaction.TransactionSystemException;
import org.springframework.transaction.UnexpectedRollbackException;

/** 通过可控事务顺序验证资金只在提交后共享，订阅不占付款线程且只在明确失败时接管。 */
class PaymentConfirmationTest {
    /** 原支付号。 */
    private static final String PAYMENT = "40174fb1-d659-46d2-b1d1-45140eb35d36";
    /** 原付款绑定。 */
    private static final ChannelProtocol.Binding BINDING = new ChannelProtocol.Binding(27, 18000, BigDecimal.TEN);
    /** 已放行的原尝试。 */
    private static final Progress START = new Progress(27, PAYMENT, "attempt", "SENT_UNKNOWN", "PAYMENT_VERIFYING",
            null);
    /** 订单锁内形成的完整付款进度。 */
    private static final Progress COMMITTED = new Progress(27, PAYMENT, "attempt", "PAID", "PAID_PENDING_ISSUE",
            "charge");
    /** 渠道足额支付成功证据。 */
    private static final ChannelProtocol.Statement PAID = new ChannelProtocol.Statement(PAYMENT, 27, 18000,
            BigDecimal.TEN, "PAID", "attempt", "PAID", "charge", BigDecimal.ONE, null, null, 18000L, null);
    /** 每个测试可观察的数据库裁决、回调收悉和指标。 */
    private final PaymentLedger ledger = mock(PaymentLedger.class);
    /** 已确认和冲突通知的审计替身。 */
    private final NoticeLedger notices = mock(NoticeLedger.class);
    /** 本次测试的计量记录。 */
    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    /** 单付款执行名额和原 HTTP 预算。 */
    private final PaymentExecutionSettings execution = new PaymentExecutionSettings(true, 1, 8, Duration.ofMillis(250),
            Duration.ofSeconds(2), Duration.ofSeconds(3));
    /** 回调和付款共用的本机收款协调器。 */
    private PaymentConfirmation confirmation;
    /** 验证线程占位时使用的真实付款执行器。 */
    private PaymentExecutor executor;

    /** 释放各用例的执行资源。 */
    @AfterEach
    void stop() {
        if (executor != null) {
            executor.shutdown();
        }
        if (confirmation != null) {
            confirmation.stop();
        }
    }

    /**
     * 初始化本地裁决和各来路的上下文。
     * @param capacity 全实例订阅上限
     */
    private void create(int capacity) {
        confirmation = new PaymentConfirmation(ledger, notices, new PaymentSettings(null, null, null, true, capacity),
                execution, meters, 2, 8);
    }

    /** 回调独立核对通知号之前，等待同步执行者提交，即使等待超过 250 ms 也不另起确认。 */
    @Test
    void directFirstSharesCommittedPaymentAndChecksEachNotice() {
        create(8);
        var entered = new CompletableFuture<Void>();
        var release = new CompletableFuture<Progress>();
        when(ledger.direct(27, "attempt", PAID)).thenAnswer(call -> {
            entered.complete(null);
            return release.get(3, TimeUnit.SECONDS);
        });
        var direct = CompletableFuture.supplyAsync(() -> confirmation.direct(START, BINDING, PAID, new LocalRequest()))
                .thenCompose(response -> response);
        try {
            entered.orTimeout(2, TimeUnit.SECONDS).join();
            var first = notice();
            var second = notice();
            when(notices.hasAuditEvidence(second.noticeId())).thenReturn(true);
            when(notices.receive(second, false)).thenReturn(Account.DURABLE);
            var a = confirmation.receive(first);
            var b = confirmation.receive(second);
            await().during(Duration.ofMillis(280)).atMost(Duration.ofSeconds(1))
                    .until(() -> !a.isDone() && !b.isDone());
            verify(notices, never()).hasAuditEvidence(any());
            verify(notices, never()).receive(any(), anyBoolean());
            release.complete(COMMITTED);
            assertThat(direct.orTimeout(2, TimeUnit.SECONDS).join()).isEqualTo(COMMITTED);
            assertThat(a.orTimeout(2, TimeUnit.SECONDS).join()).isEqualTo(Result.FAST);
            assertThat(b.orTimeout(2, TimeUnit.SECONDS).join()).isEqualTo(Result.DURABLE);
            verify(notices).hasAuditEvidence(first.noticeId());
            verify(notices).receive(second, false);
            verify(ledger, never()).progress(anyLong(), anyString());
        } finally {
            release.complete(COMMITTED);
        }
    }

    /** 回调执行未结束时付款跟随归还唯一工作名额，第二笔独立付款可继续。 */
    @Test
    void noticeFirstDoesNotOccupyPaymentWorkerOrRepeatConfirmation() {
        create(8);
        executor = new PaymentExecutor(execution, meters);
        var notice = notice();
        var held = hold(notice);
        try {
            var callback = confirmation.receive(notice);
            held.entered().orTimeout(2, TimeUnit.SECONDS).join();
            var payment = executor.execute(request -> confirmation.direct(START, BINDING, PAID, request)
                    .thenApply(ResponseEntity::ok));
            await().atMost(Duration.ofSeconds(1)).until(() -> count("direct", "subscribed") == 1);
            var independent = executor.execute(request -> completedFuture(ResponseEntity.ok().build()));
            await().atMost(Duration.ofSeconds(1)).until(independent::hasResult);
            await().during(Duration.ofMillis(280)).atMost(Duration.ofSeconds(1))
                    .until(() -> !payment.hasResult() && !callback.isDone());
            verifyNoInteractions(ledger);
            held.release().complete(new Account(Result.CONFIRMED, COMMITTED));
            await().atMost(Duration.ofSeconds(1)).until(payment::hasResult);
            assertThat(((ResponseEntity<?>) payment.getResult()).getBody()).isEqualTo(COMMITTED);
            assertThat(callback.orTimeout(1, TimeUnit.SECONDS).join()).isEqualTo(Result.CONFIRMED);
            verifyNoInteractions(ledger);
        } finally {
            held.release().complete(new Account(Result.CONFIRMED, COMMITTED));
        }
    }

    /** 第一次确认明确回滚后，仅由一名有效跟随者重做确认，其他响应共享已提交实收。 */
    @Test
    void takesOverOnlyOnceAfterAProvenRollback() {
        create(8);
        var notice = notice();
        var held = hold(notice);
        when(ledger.direct(27, "attempt", PAID)).thenReturn(COMMITTED);
        try {
            var owner = confirmation.receive(notice);
            held.entered().orTimeout(2, TimeUnit.SECONDS).join();
            var a = confirmation.direct(START, BINDING, PAID, new LocalRequest());
            var b = confirmation.direct(START, BINDING, PAID, new LocalRequest());
            held.release().completeExceptionally(new UnexpectedRollbackException("测试事务明确回滚"));
            assertThat(a.orTimeout(2, TimeUnit.SECONDS).join()).isEqualTo(COMMITTED);
            assertThat(b.orTimeout(2, TimeUnit.SECONDS).join()).isEqualTo(COMMITTED);
            assertThat(owner.orTimeout(2, TimeUnit.SECONDS).join()).isEqualTo(Result.FAST);
            assertThat(count("direct", "takeover")).isOne();
            verify(ledger).direct(27, "attempt", PAID);
            verify(ledger, never()).confirmed(any());
        } finally {
            held.release().complete(new Account(Result.CONFIRMED, COMMITTED));
        }
    }

    /** 提交回执丢失时只读核实，无法看到实收就共享未知，禁止按回滚接管。 */
    @Test
    void verifiesAnUncertainCommitWithoutRetryingWrites() {
        create(8);
        var notice = notice();
        var held = hold(notice);
        try {
            var callback = confirmation.receive(notice);
            held.entered().orTimeout(2, TimeUnit.SECONDS).join();
            var direct = confirmation.direct(START, BINDING, PAID, new LocalRequest());
            held.release().completeExceptionally(new TransactionSystemException("提交结果未知",
                    new SQLException("连接中断", "08006")));
            assertThat(direct.orTimeout(2, TimeUnit.SECONDS).join()).isNull();
            assertThatThrownBy(() -> callback.orTimeout(2, TimeUnit.SECONDS).join()).hasRootCauseInstanceOf(
                    org.springframework.web.server.ResponseStatusException.class);
            var checked = ArgumentCaptor.forClass(ChannelProtocol.Statement.class);
            verify(ledger).confirmed(checked.capture());
            assertThat(checked.getValue()).usingRecursiveComparison()
                    .withComparatorForType(BigDecimal::compareTo, BigDecimal.class)
                    .isEqualTo(PAID);
            verify(ledger, never()).direct(anyLong(), anyString(), any());
        } finally {
            held.release().complete(new Account(Result.CONFIRMED, COMMITTED));
        }
    }

    /** 客户端离开后释放独立订阅位，饱和或撤离都不能干扰同笔正在运行的确认。 */
    @Test
    void freesTheSubscriptionSlotWithoutCancellingConfirmation() {
        create(1);
        var notice = notice();
        var held = hold(notice);
        try {
            var owner = confirmation.receive(notice);
            held.entered().orTimeout(2, TimeUnit.SECONDS).join();
            var departed = new LocalRequest();
            var a = confirmation.direct(START, BINDING, PAID, departed);
            assertThat(a).isNotDone();
            assertThat(confirmation.direct(START, BINDING, PAID, new LocalRequest()).join()).isNull();
            departed.done.complete(null);
            assertThat(a.join()).isNull();
            var retained = confirmation.direct(START, BINDING, PAID, new LocalRequest());
            assertThat(retained).isNotDone();
            assertThat(owner).isNotDone();
            held.release().complete(new Account(Result.CONFIRMED, COMMITTED));
            assertThat(retained.orTimeout(2, TimeUnit.SECONDS).join()).isEqualTo(COMMITTED);
            assertThat(owner.orTimeout(2, TimeUnit.SECONDS).join()).isEqualTo(Result.CONFIRMED);
            verifyNoInteractions(ledger);
        } finally {
            held.release().complete(new Account(Result.CONFIRMED, COMMITTED));
        }
    }

    /** 主动查单先裁决时付款共享其提交；不同金额的成功事实单独验证。 */
    @Test
    void reconcileFirstSharesOnlyAnExactStatement() {
        create(8);
        var locked = new PaymentLedger.Order(27, 1, 18000, BigDecimal.TEN, "PAYMENT_VERIFYING", BigDecimal.ONE,
                PAYMENT, true, "attempt", "SENT_UNKNOWN", null, null);
        var entered = new CompletableFuture<Void>();
        var release = new CompletableFuture<Progress>();
        var resolve = mock(Runnable.class);
        var leader = CompletableFuture.runAsync(() -> confirmation.reconcile(locked, PAID, confirmation.deadline(),
                ForkJoinPool.commonPool(), () -> {
                    entered.complete(null);
                    return release.join();
                }, resolve));
        try {
            entered.orTimeout(2, TimeUnit.SECONDS).join();
            var follower = confirmation.direct(START, BINDING, PAID, new LocalRequest());
            var different = new ChannelProtocol.Statement(PAYMENT, 27, 1, BigDecimal.TEN, "PAID", "attempt", "PAID",
                    "charge", BigDecimal.ONE, null, null, 1L, null);
            assertThat(confirmation.direct(START, BINDING, different, new LocalRequest()).join()).isNull();
            verify(ledger).direct(27, "attempt", different);
            assertThat(follower).isNotDone();
            release.complete(COMMITTED);
            assertThat(follower.orTimeout(2, TimeUnit.SECONDS).join()).isEqualTo(COMMITTED);
            leader.orTimeout(2, TimeUnit.SECONDS).join();
            verifyNoInteractions(resolve);
        } finally {
            release.complete(COMMITTED);
        }
    }

    /**
     * 固定回调的事务完成时机。
     * @param notice 本次渠道通知
     * @return 测试可控制的事务屏障
     */
    private Held hold(Notice notice) {
        var held = new Held(new CompletableFuture<>(), new CompletableFuture<>());
        when(notices.receive(notice, false)).thenAnswer(call -> {
            held.entered().complete(null);
            try {
                return held.release().get(3, TimeUnit.SECONDS);
            } catch (ExecutionException failure) {
                throw failure.getCause();
            }
        });
        return held;
    }

    /** @return 以独立通知号报告同一笔实收 */
    private Notice notice() {
        return new Notice(UUID.randomUUID().toString(), PAID);
    }

    /**
     * 查询本机协调指标。
     * @param source 来路
     * @param path 处理分支
     * @return 已累计操作数
     */
    private double count(String source, String path) {
        return meters.counter("bethere.payment.confirmation.flight", "source", source, "path", path).count();
    }

    /**
     * 确定回调事务的测试屏障。
     * @param entered 回调到达数据库替身的通知
     * @param release 回调事务可见的提交或异常
     */
    private record Held(CompletableFuture<Void> entered, CompletableFuture<Account> release) {
    }

    /** 可独立模拟原付款请求离开的协调器调用。 */
    private static final class LocalRequest implements PaymentExecutor.Request {
        /** 测试中原请求结束时释放本次订阅。 */
        private final CompletableFuture<Void> done = new CompletableFuture<>();
        /** 原请求的独立截止时刻。 */
        private final long deadline = System.nanoTime() + Duration.ofSeconds(2).toNanos();

        /** @return 测试直接提供收款回执，无需真正发送 */
        public boolean beginSend() {
            return true;
        }

        /** @return 当前测试请求的独立截止 */
        public long deadline() {
            return deadline;
        }

        /**
         * 登记原请求离开时的订阅回收。
         * @param detach 释放当前订阅
         */
        public void onEnd(Runnable detach) {
            done.thenRun(detach);
        }

        /**
         * 用独立测试线程执行已选出的接管者。
         * @param confirmation 原来路控制的平台确认
         */
        public void resume(Runnable confirmation) {
            Thread.startVirtualThread(confirmation);
        }
    }
}
