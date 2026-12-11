package com.bethere.payment;

import static org.assertj.core.api.Assertions.*;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.*;
import static java.util.concurrent.CompletableFuture.completedFuture;
import com.bethere.admission.CircuitBreaker;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.math.BigDecimal;
import java.sql.SQLTransientConnectionException;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.*;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;
import org.springframework.http.ResponseEntity;
import org.springframework.mock.web.MockAsyncContext;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.transaction.CannotCreateTransactionException;
import jakarta.servlet.AsyncEvent;
import com.bethere.identity.AuthenticatedAudience;
import org.springframework.web.context.request.async.DeferredResult;

/** 固定一个付款名额，以可控的发送前后停顿验证排队、断开保护和回执处理。 */
class PaymentExecutorTest {
    /** 每个用例独立读取本地计数。 */
    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    /** 控制第一笔任务何时离开准备或发送阶段。 */
    private final CompletableFuture<Void> release = new CompletableFuture<>();
    /** 只在工作线程实际开始运行后放入下一笔请求。 */
    private final CompletableFuture<Void> started = new CompletableFuture<>();
    /** 每个测试独立创建有界执行器。 */
    private PaymentExecutor executor;

    /** 解除测试屏障并关闭工作线程。 */
    @AfterEach
    void close() {
        release.complete(null);
        if (executor != null) {
            executor.shutdown();
        }
    }

    /**
     * 创建单名额的可控执行环境。
     * @param capacity 等待位
     * @param queue 排队毫秒数
     * @param response 整次 HTTP 等待毫秒数
     */
    private void create(int capacity, int queue, int response) {
        executor = new PaymentExecutor(new PaymentExecutionSettings(true, 1, capacity, Duration.ofMillis(queue),
                Duration.ofMillis(response), Duration.ofSeconds(2)), meters);
    }

    /**
     * 等待业务线程或时限任务给出 HTTP 结果。
     * @param pending 异步请求
     * @return 已结束的响应状态码
     */
    private int status(Object pending) {
        var response = (DeferredResult<?>) pending;
        await().pollInterval(Duration.ofMillis(5)).atMost(Duration.ofSeconds(3)).until(response::hasResult);
        return ((ResponseEntity<?>) response.getResult()).getStatusCode().value();
    }

    /**
     * 占用唯一名额并等待测试放行。
     * @return 等待中的付款响应
     */
    private Object occupy() {
        var task = executor.execute(send -> {
            started.complete(null);
            release.join();
            return completedFuture(ResponseEntity.ok().build());
        });
        started.orTimeout(2, TimeUnit.SECONDS).join();
        return task;
    }

    /** Spring 绑定应用默认值，关闭开关或覆盖容量后仍校验全部时限。 */
    @Test
    void bindsBudgetsAndChecksQueueAgainstResponseDeadline() {
        var settings = new Binder(new MapConfigurationPropertySource(Map.of())).bindOrCreate(
                "bethere.payment.executor", PaymentExecutionSettings.class);
        assertThat(settings).isEqualTo(new PaymentExecutionSettings(true, 128, 64, Duration.ofMillis(250),
                Duration.ofSeconds(5), Duration.ofSeconds(10)));
        var override = new Binder(new MapConfigurationPropertySource(Map.of("bethere.payment.executor.enabled", false,
                "bethere.payment.executor.queue-capacity", 0)))
                .bindOrCreate("bethere.payment.executor", PaymentExecutionSettings.class);
        assertThat(override.enabled()).isFalse();
        assertThat(override.queueCapacity()).isZero();
        assertThatThrownBy(() -> create(1, 250, 250)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> create(-1, 1, 500)).isInstanceOf(IllegalArgumentException.class);
    }

    /** 队满和排队超时都不能访问账本、渠道或熔断器，释放名额后过期任务也不能启动。 */
    @Test
    void rejectsOverflowAndRemovesExpiredPayments() {
        create(1, 180, 2500);
        var ledger = mock(PaymentLedger.class);
        var channel = mock(ChannelClient.class);
        var breaker = mock(CircuitBreaker.class);
        var http = new PaymentHttp(ledger, channel, breaker, meters, mock(PaymentConfirmation.class),
                mock(PaymentSettings.class), executor);
        var running = occupy();
        var queued = http.pay(1, 2, new PaymentHttp.Attempt("waiting"));
        assertThat(status(http.pay(1, 2, new PaymentHttp.Attempt("overflow")))).isEqualTo(503);
        assertThat(status(queued)).isEqualTo(503);
        release.complete(null);
        assertThat(status(running)).isEqualTo(200);
        assertThat(status(executor.execute(send -> completedFuture(ResponseEntity.ok().build())))).isEqualTo(200);
        verifyNoInteractions(ledger, channel);
        verify(breaker, never()).tryAcquire();
        for (String reason : new String[] { "full", "queue_timeout" }) {
            assertThat(meters.get("bethere.payment.executor.rejected").tag("reason", reason).counter().count()).isOne();
        }
    }

    /** 登记阻塞超过响应预算时，后续线程不能取得渠道发送许可。 */
    @Test
    void timedOutPreparationCannotStartACharge() {
        create(0, 100, 350);
        var sent = new CompletableFuture<Boolean>();
        var result = executor.execute(send -> {
            started.complete(null);
            release.join();
            sent.complete(send.beginSend());
            return completedFuture(ResponseEntity.ok().build());
        });
        started.orTimeout(2, TimeUnit.SECONDS).join();
        assertThat(status(result)).isEqualTo(504);
        release.complete(null);
        assertThat(sent.orTimeout(2, TimeUnit.SECONDS).join()).isFalse();
    }

    /** 渠道已收到请求后 HTTP 超时仍须交给统一账本裁决，旧的超时响应不能被覆盖。
     * @throws Exception 渠道替身配置失败
     */
    @Test
    void finishesSentPaymentAfterResponseTimeout() throws Exception {
        create(1, 200, 550);
        var settings = mock(PaymentSettings.class);
        when(settings.mergePrepare()).thenReturn(true);
        var ledger = mock(PaymentLedger.class);
        var channel = mock(ChannelClient.class);
        var breaker = mock(CircuitBreaker.class);
        var permit = mock(CircuitBreaker.Permit.class);
        var messages = mock(PaymentConfirmation.class);
        var progress = new PaymentLedger.Progress(2, "p", "a", "SENT_UNKNOWN", "PAYMENT_VERIFYING", null);
        var binding = new ChannelProtocol.Binding(2, 18000, BigDecimal.TEN);
        var paid = new ChannelProtocol.Statement("p", 2, 18000, BigDecimal.TEN, "PAID", "a", "PAID", "t",
                BigDecimal.ONE, null, null, 18000L, null);
        when(channel.configured()).thenReturn(true);
        when(breaker.tryAcquire()).thenReturn(Optional.of(permit));
        when(ledger.prepareAndMark(2, 1, "a")).thenReturn(new PaymentLedger.Dispatch(progress, binding));
        when(channel.call("p", binding, "attempts", "a")).thenAnswer(call -> {
            started.complete(null);
            release.join();
            return paid;
        });
        when(messages.direct(eq(progress), eq(binding), eq(paid), any())).thenReturn(completedFuture(progress));
        var http = new PaymentHttp(ledger, channel, breaker, meters, messages, settings, executor);
        var result = http.pay(1, 2, new PaymentHttp.Attempt("a"));
        started.orTimeout(2, TimeUnit.SECONDS).join();
        assertThat(status(result)).isEqualTo(504);
        release.complete(null);
        verify(messages, timeout(2000)).direct(eq(progress), eq(binding), eq(paid), any());
        var ordered = inOrder(ledger, channel, messages);
        ordered.verify(ledger).prepareAndMark(2, 1, "a");
        ordered.verify(channel).call("p", binding, "attempts", "a");
        ordered.verify(messages).direct(eq(progress), eq(binding), eq(paid), any());
        verify(permit).complete(true);
        assertThat(status(result)).isEqualTo(504);
    }

    /**
     * 同一连接暂缺在发送边界前后给出不同结果，正常成功直接回包，应用错误保留原异常。
     * @throws Exception 配置可控渠道失败
     */
    @Test
    void separatesPreparationPoolTimeoutFromConfirmationFailureAndCodeErrors() throws Exception {
        create(2, 250, 2500);
        var ledger = mock(PaymentLedger.class);
        var notices = mock(NoticeLedger.class);
        var channel = mock(ChannelClient.class);
        var breaker = mock(CircuitBreaker.class);
        var permit = mock(CircuitBreaker.Permit.class);
        var runtime = new PaymentSettings(null, null, null, true, 4);
        var settings = new PaymentExecutionSettings(true, 1, 2, Duration.ofMillis(250),
                Duration.ofMillis(2500), Duration.ofSeconds(2));
        var confirmation = new PaymentConfirmation(ledger, notices, runtime, settings, meters, 1, 1);
        var starting = new PaymentLedger.Progress(2, "p", "a", "SENT_UNKNOWN", "PAYMENT_VERIFYING", null);
        var paidProgress = new PaymentLedger.Progress(2, "p", "a", "PAID", "PAID_PENDING_ISSUE", "charge");
        var binding = new ChannelProtocol.Binding(2, 18000, BigDecimal.TEN);
        var paid = new ChannelProtocol.Statement("p", 2, 18000, BigDecimal.TEN, "PAID", "a", "PAID", "charge",
                BigDecimal.ONE, null, null, 18000L, null);
        var capacity = new CannotCreateTransactionException("取付款池连接超时",
                new SQLTransientConnectionException("连接池没有可用连接"));
        var bug = new IllegalStateException("非预期付款错误");
        when(channel.configured()).thenReturn(true);
        when(breaker.tryAcquire()).thenReturn(Optional.of(permit));
        when(channel.call("p", binding, "attempts", "a")).thenReturn(paid);
        when(ledger.prepareAndMark(2, 1, "a")).thenThrow(capacity)
                .thenReturn(new PaymentLedger.Dispatch(starting, binding));
        when(ledger.direct(2, "a", paid)).thenThrow(capacity).thenReturn(paidProgress).thenThrow(bug);
        var http = new PaymentHttp(ledger, channel, breaker, meters, confirmation, runtime, executor);
        try {
            var attempt = new PaymentHttp.Attempt("a");
            var busy = (DeferredResult<?>) http.pay(1, 2, attempt);
            assertThat(status(busy)).isEqualTo(503);
            assertThat(((ResponseEntity<?>) busy.getResult()).getBody())
                    .isEqualTo(Map.of("code", "PAYMENT_BUSY", "reason", "PREPARATION_CONNECTION"));
            verify(channel, never()).call(any(), any(), any(), any());
            verify(permit, never()).complete(anyBoolean());

            var unknown = (DeferredResult<?>) http.pay(1, 2, attempt);
            assertThat(status(unknown)).isEqualTo(504);
            assertThat(((ResponseEntity<?>) unknown.getResult()).getBody())
                    .isEqualTo(Map.of("code", "PAYMENT_RESULT_UNKNOWN"));
            var success = (DeferredResult<?>) http.pay(1, 2, attempt);
            assertThat(status(success)).isEqualTo(200);
            assertThat(((ResponseEntity<?>) success.getResult()).getBody()).isEqualTo(paidProgress);
            var error = (DeferredResult<?>) http.pay(1, 2, attempt);
            await().atMost(Duration.ofSeconds(1)).until(error::hasResult);
            assertThat(error.getResult()).isSameAs(bug);
            verify(permit, times(3)).complete(true);
            verify(permit, never()).complete(false);
            verify(ledger, never()).progress(anyLong(), anyString());
        } finally {
            confirmation.stop();
        }
    }

    /**
     * MVC 连接提前离开后，仍在准备事务后的原任务不能获取发送权。
     * @throws Exception 模拟 HTTP 异步容器调用失败
     */
    @Test
    void disconnectedMvcRequestCannotStartACharge() throws Exception {
        create(1, 250, 2500);
        var ledger = mock(PaymentLedger.class);
        var channel = mock(ChannelClient.class);
        var breaker = mock(CircuitBreaker.class);
        var permit = mock(CircuitBreaker.Permit.class);
        var dispatch = new CompletableFuture<PaymentLedger.Dispatch>();
        when(channel.configured()).thenReturn(true);
        when(breaker.tryAcquire()).thenReturn(Optional.of(permit));
        when(ledger.prepareAndMark(2, 1, "a")).thenAnswer(call -> {
            started.complete(null);
            return dispatch.get(2, TimeUnit.SECONDS);
        });
        var runtime = new PaymentSettings(null, null, null, true, 4);
        var http = new PaymentHttp(ledger, channel, breaker, meters, mock(PaymentConfirmation.class), runtime,
                executor);
        var mvc = MockMvcBuilders.standaloneSetup(http).build();
        var request = org.springframework.test.web.servlet.request.MockMvcRequestBuilders
                .post("/api/orders/2/payments").requestAttr(AuthenticatedAudience.USER_ID, 1L)
                .contentType("application/json").content("{\"attemptId\":\"a\"}");
        var submitted = mvc.perform(request).andReturn();
        var context = (MockAsyncContext) submitted.getRequest().getAsyncContext();
        try {
            started.orTimeout(1, TimeUnit.SECONDS).join();
            for (var listener : context.getListeners()) {
                listener.onError(new AsyncEvent(context, new java.io.IOException("客户端断开")));
            }
        } finally {
            dispatch.complete(new PaymentLedger.Dispatch(
                    new PaymentLedger.Progress(2, "p", "a", "SENT_UNKNOWN", "PAYMENT_VERIFYING", null),
                    new ChannelProtocol.Binding(2, 18000, BigDecimal.TEN)));
        }
        var next = executor.execute(control -> completedFuture(ResponseEntity.ok().build()));
        assertThat(status(next)).isEqualTo(200);
        verify(channel, never()).call(any(), any(), any(), any());
    }

    /** 关闭执行器时立即清退排队任务，允许正在处理的原单在等待预算内返回。 */
    @Test
    void shutdownDrainsOnlyStartedWork() {
        create(1, 1200, 3000);
        var running = occupy();
        var entered = new AtomicBoolean();
        var queued = executor.execute(send -> {
            entered.set(true);
            return completedFuture(ResponseEntity.ok().build());
        });
        var closed = CompletableFuture.runAsync(executor::shutdown);
        assertThat(status(queued)).isEqualTo(503);
        assertThat(closed).isNotDone();
        release.complete(null);
        closed.orTimeout(2, TimeUnit.SECONDS).join();
        assertThat(status(running)).isEqualTo(200);
        assertThat(entered).isFalse();
        assertThat(status(executor.execute(send -> completedFuture(ResponseEntity.ok().build())))).isEqualTo(503);
    }
}
