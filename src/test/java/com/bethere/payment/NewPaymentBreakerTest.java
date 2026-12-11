package com.bethere.payment;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import java.io.IOException;
import java.math.BigDecimal;
import java.time.Duration;
import org.springframework.http.ResponseEntity;
import org.springframework.web.context.request.async.DeferredResult;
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
                ((ResponseEntity<?>) ((DeferredResult<?>) http.pay(2, 1, request)).getResult()).getStatusCode().value())
                .isEqualTo(503);
        executor.shutdown();
        verify(channel, times(2)).call("p", order.binding(), "attempts", "a");
        verify(ledger, times(2)).markSending(1, "a");
        verify(confirmation).direct(eq(ready), eq(order.binding()), eq(decline), any());
        assertThat(meters.counter("bethere.payment.calls", "outcome", "local_rejection").count()).isOne();
        assertThat(meters.counter("bethere.payment.calls", "outcome", "unknown").count()).isOne();
    }
}
