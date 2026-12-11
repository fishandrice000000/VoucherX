package com.bethere.payment;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import java.io.IOException;
import java.math.BigDecimal;
import java.time.Duration;
import org.springframework.http.ResponseEntity;

import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;
import com.bethere.admission.CircuitBreaker;
import com.bethere.admission.DependencyCircuitBreaker;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

/** 用实际付款入口、独立熔断器及可控渠道检查本地拒绝与可能已发出的区别。 */
class NewPaymentBreakerTest {
    /** 一次明确拒付为健康回复，下一次通信中断达到阈值且后续付款不会发到渠道。
     * @throws IOException 注册模拟网络故障或调用失败
     */
    @Test
    void classifiesBusinessDeclineAndTransportFailureSeparately() throws IOException {
        var ledger = mock(PaymentLedger.class);
        var channel = mock(ChannelClient.class);
        when(channel.configured()).thenReturn(true);
        var breaker = new DependencyCircuitBreaker(Duration.ofSeconds(10), Duration.ofSeconds(3), 2, 50, 2);
        var meters = new SimpleMeterRegistry();
        var executor = new PaymentExecutor(new PaymentExecutionSettings(false, 1, 0, Duration.ofMillis(250),
                Duration.ofSeconds(5), Duration.ofSeconds(10)), meters);
        var confirmation = mock(PaymentConfirmation.class);
        var http = new PaymentHttp(ledger, channel, breaker, meters, confirmation,
                mock(PaymentSettings.class), executor);
        var order = new PaymentLedger.Order(1, 2, 18000, BigDecimal.TEN, "AWAITING_PAYMENT", BigDecimal.ONE, "p", false,
                "a", "NOT_SENT", null, null);
        var ready = new PaymentLedger.Progress(1, "p", "a", "NOT_SENT", "AWAITING_PAYMENT", null);
        when(ledger.prepare(1, 2, "a")).thenReturn(ready);
        when(ledger.inspectWithoutSending(1, 2, "a")).thenReturn(ready);
        when(ledger.progress(1, "a")).thenReturn(ready);
        when(ledger.markSending(1, "a")).thenReturn(order);
        var decline = new ChannelProtocol.Statement("p", 1, 18000, BigDecimal.TEN, "OPEN", "a", "DECLINED", null, null,
                null, null, null, null);
        when(channel.call("p", order.binding(), "attempts", "a")).thenReturn(decline).thenThrow(new IOException("断开"));
        when(confirmation.direct(eq(ready), eq(order.binding()), eq(decline), any()))
                .thenReturn(CompletableFuture.completedFuture(ready));
        var request = new PaymentHttp.Attempt("a");
        http.pay(2, 1, request);
        assertThat(breaker.state()).isEqualTo(CircuitBreaker.State.CLOSED);
        http.pay(2, 1, request);
        assertThat(breaker.state()).isEqualTo(CircuitBreaker.State.OPEN);
        assertThat(
                response(http.pay(2, 1, request)).getStatusCode().value())
                .isEqualTo(503);
        executor.shutdown();
        verify(channel, times(2)).call("p", order.binding(), "attempts", "a");
        verify(ledger, times(2)).markSending(1, "a");
        verify(ledger, times(2)).prepare(1, 2, "a");
        verify(ledger).inspectWithoutSending(1, 2, "a");
        verify(confirmation).direct(eq(ready), eq(order.binding()), eq(decline), any());
        assertThat(meters.counter("bethere.payment.calls", "outcome", "local_rejection").count()).isOne();
        assertThat(meters.counter("bethere.payment.calls", "outcome", "unknown").count()).isOne();
    }

    /** 开路时保留已付和未知的原号裁决，只读预算内不使用付款执行器。 */
    @Test
    void readsCommittedResultsBeforeExecutorOrLedgerWrites() {
        var ledger = mock(PaymentLedger.class);
        var channel = mock(ChannelClient.class);
        var executor = mock(PaymentExecutor.class);
        when(executor.responseTimeoutMillis()).thenReturn(5_000L);
        var breaker = new DependencyCircuitBreaker(Duration.ofSeconds(10), Duration.ofSeconds(10), 1, 100, 1);
        breaker.tryAcquire().orElseThrow().complete(false);
        var http = new PaymentHttp(ledger, channel, breaker, new SimpleMeterRegistry(), mock(PaymentConfirmation.class),
                mock(PaymentSettings.class), executor);
        when(ledger.inspectWithoutSending(1, 2, "first")).thenReturn(
                new PaymentLedger.Progress(1, null, "first", "NOT_SENT", "AWAITING_PAYMENT", null));
        when(ledger.inspectWithoutSending(1, 2, "paid")).thenReturn(
                new PaymentLedger.Progress(1, "p", "paid", "PAID", "PAID_PENDING_ISSUE", "tx"));
        when(ledger.inspectWithoutSending(1, 2, "unknown")).thenReturn(
                new PaymentLedger.Progress(1, "p", "unknown", "SENT_UNKNOWN", "PAYMENT_VERIFYING", null));

        assertThat(response(http.pay(2, 1, new PaymentHttp.Attempt("first"))).getBody())
                .isEqualTo(java.util.Map.of("code", "PAYMENT_BUSY", "reason", "CHANNEL_CIRCUIT_OPEN"));
        assertThat(response(http.pay(2, 1, new PaymentHttp.Attempt("paid"))).getStatusCode().value())
                .isEqualTo(200);
        assertThat(response(http.pay(2, 1, new PaymentHttp.Attempt("unknown"))).getStatusCode().value())
                .isEqualTo(504);
        verify(ledger).inspectWithoutSending(1, 2, "first");
        verify(ledger).inspectWithoutSending(1, 2, "paid");
        verify(ledger).inspectWithoutSending(1, 2, "unknown");
        verifyNoMoreInteractions(ledger);
        verifyNoInteractions(channel);
        verify(executor, never()).execute(any());
    }

    /** 主库只读名额全部占用时，第九笔立即得到未知答复，未进入付款执行器。 */
    @Test
    void boundsOpenCircuitReadsIndependently() {
        var ledger = mock(PaymentLedger.class);
        var channel = mock(ChannelClient.class);
        var executor = mock(PaymentExecutor.class);
        when(executor.responseTimeoutMillis()).thenReturn(5_000L);
        var breaker = new DependencyCircuitBreaker(Duration.ofSeconds(10), Duration.ofSeconds(10), 1, 100, 1);
        breaker.tryAcquire().orElseThrow().complete(false);
        var http = new PaymentHttp(ledger, channel, breaker, new SimpleMeterRegistry(), mock(PaymentConfirmation.class),
                mock(PaymentSettings.class), executor);
        var release = new CompletableFuture<Void>();
        when(ledger.inspectWithoutSending(1, 2, "a")).thenAnswer(call -> {
            release.join();
            return new PaymentLedger.Progress(1, null, "a", "NOT_SENT", "AWAITING_PAYMENT", null);
        });
        var waiting = new java.util.ArrayList<Object>();
        try {
            for (int n = 0; n < 8; n++) {
                waiting.add(http.pay(2, 1, new PaymentHttp.Attempt("a")));
            }
            var refused = (ResponseEntity<?>) http.pay(2, 1, new PaymentHttp.Attempt("a"));
            assertThat(refused.getStatusCode().value()).isEqualTo(504);
        } finally {
            release.complete(null);
        }
        for (Object result : waiting) {
            assertThat(response(result).getStatusCode().value()).isEqualTo(503);
        }
        verify(ledger, times(8)).inspectWithoutSending(1, 2, "a");
        verify(executor, never()).execute(any());
        verifyNoInteractions(channel);
    }

    /**
     * 准备事务期间其他渠道调用打开了共用熔断器。保守发送标记已提交，当前请求保留原号待核实。
     * @throws IOException 核对渠道调用时声明的传输异常
     */
    @Test
    void openingDuringPreparationCannotSendWithStalePermit() throws IOException {
        var ledger = mock(PaymentLedger.class);
        var channel = mock(ChannelClient.class);
        when(channel.configured()).thenReturn(true);
        var breaker = new DependencyCircuitBreaker(Duration.ofSeconds(10), Duration.ofSeconds(10), 1, 100, 1);
        var meters = new SimpleMeterRegistry();
        var executor = new PaymentExecutor(new PaymentExecutionSettings(false, 1, 0, Duration.ofMillis(250),
                Duration.ofSeconds(5), Duration.ofSeconds(10)), meters);
        var settings = mock(PaymentSettings.class);
        when(settings.mergePrepare()).thenReturn(true);
        var http = new PaymentHttp(ledger, channel, breaker, meters, mock(PaymentConfirmation.class), settings,
                executor);
        var pending = new PaymentLedger.Progress(1, "p", "a", "SENT_UNKNOWN", "PAYMENT_VERIFYING", null);
        when(ledger.prepareAndMark(1, 2, "a")).thenAnswer(call -> {
            breaker.tryAcquire().orElseThrow().complete(false);
            return new PaymentLedger.Dispatch(pending, new ChannelProtocol.Binding(1, 18_000, BigDecimal.TEN));
        });
        when(ledger.inspectWithoutSending(1, 2, "a")).thenReturn(pending);
        try {
            assertThat(response(http.pay(2, 1, new PaymentHttp.Attempt("a"))).getStatusCode().value())
                    .isEqualTo(504);
            verify(channel, never()).call(anyString(), any(), any(String[].class));
            assertThat(breaker.rejecting()).isTrue();
        } finally {
            executor.shutdown();
        }
    }

    /**
     * 等独立只读线程完成并返回 HTTP 状态。
     * @param result Spring MVC 的异步响应
     * @return 已完成的付款结果
     */
    private ResponseEntity<?> response(Object result) {
        var pending = (org.springframework.web.context.request.async.DeferredResult<?>) result;
        org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(3)).until(pending::hasResult);
        return (ResponseEntity<?>) pending.getResult();
    }
}
