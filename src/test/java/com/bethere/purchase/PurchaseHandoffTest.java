package com.bethere.purchase;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.*;

import java.time.Clock;
import java.time.Instant;
import java.util.UUID;

import org.junit.jupiter.api.Test;

import com.bethere.common.ResultUnavailableException;
import com.bethere.order.lock.OrderLockMessage;
import com.bethere.order.lock.OrderLockProducer;
import com.bethere.reservation.PurchaseEntryIndex;
import com.bethere.reservation.PurchaseReservation;

/** 以独立测试密钥验证凭证用途隔离、消息归属和发送未知时的读取边界。 */
final class PurchaseHandoffTest {
    /** 仅在当前单元测试中生成的密钥。 */
    private final PurchaseHandoff signer = new PurchaseHandoff("broker", UUID.randomUUID().toString());
    /** 同一份申请用于验证异号和跨人重放。 */
    private final PurchaseReservation hold = new PurchaseReservation(21, 3, 87, UUID.randomUUID());
    /** 微秒之后的部分也必须从原消息恢复。 */
    private final Instant arrival = Instant.parse("2026-12-10T09:00:00.123456789Z");

    /** 使用原始纳秒时刻验窗，拒绝换人、换号、跨用途及消息被改写。 */
    @Test
    void bindsReceiptAndApplicationSeparately() {
        var id = hold.requestId();
        String application = signer.encode(hold, arrival, "redis-a");
        var decoded = signer.decode(id, application);
        assertThat(decoded.hold()).isEqualTo(hold);
        assertThat(decoded.arrived()).isEqualTo(arrival);
        assertThat(decoded.server()).isEqualTo("redis-a");
        String receipt = signer.receipt(87, id, 21);
        assertThat(signer.verifiedSession(87, id, receipt)).isEqualTo(21L);
        assertThat(signer.verifiedSession(88, id, receipt)).isNull();
        assertThat(signer.verifiedSession(87, UUID.randomUUID(), receipt)).isNull();
        assertThat(signer.verifiedSession(87, id, receipt.replace(".21.", ".22."))).isNull();
        assertThat(signer.verifiedSession(87, id, application)).isNull();
        assertThatThrownBy(() -> signer.decode(id, receipt)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> signer.decode(id, application.replace("redis-a", "redis-b")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> signer.decode(UUID.randomUUID(), application))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new PurchaseHandoff("broker", "short")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new PurchaseHandoff("", "").decode(id, application))
                .isInstanceOf(IllegalArgumentException.class);
    }

    /**
     * 丢回执时没有额外查库、补发或释放，持久化后辅助写失败仍给出原号。
     * @throws Exception Redis 测试替身配置错误
     */
    @Test
    void verifiesUnknownOnlyInRedisAndHonorsDurableConfirmation() throws Exception {
        var producer = mock(OrderLockProducer.class);
        var index = mock(PurchaseEntryIndex.class);
        var queries = mock(PurchaseQueryService.class);
        var processing = mock(com.bethere.observation.PurchaseProcessingMetrics.class);
        var service = new DefaultPurchaseSubmissionService(queries, processing, null, index, null, null,
                producer, signer, null, Clock.systemUTC(), null);
        var message = new OrderLockMessage(hold.requestId());
        var command = new SubmitPurchaseCommand(87, 21, hold.requestId(), arrival, true);
        when(producer.sendApplication(eq(message), anyString())).thenReturn(
                OrderLockProducer.SendResult.CONFIRMATION_UNKNOWN, OrderLockProducer.SendResult.CONFIRMATION_UNKNOWN,
                OrderLockProducer.SendResult.CONFIRMED);
        when(index.brokerConfirmed(hold, "redis-a")).thenReturn(false, false, false, true, false);
        assertThat(service.register(command, hold, "redis-a"))
                .isEqualTo(PurchaseSubmissionResult.Problem.OUTCOME_UNKNOWN);
        verify(producer, times(1)).sendApplication(eq(message), anyString());
        assertThat(service.register(command, hold, "redis-a")).isInstanceOf(PurchaseSubmissionResult.Recorded.class);
        doThrow(new ResultUnavailableException(new IllegalStateException("测试断线"))).when(index).confirmBroker(hold,
                "redis-a");
        assertThat(service.register(command, hold, "redis-a")).isInstanceOf(PurchaseSubmissionResult.Recorded.class);
        verifyNoInteractions(queries);
        verify(processing).recordAcceptance(hold.requestId(), arrival);
        verify(producer, times(3)).sendApplication(eq(message), anyString());
    }
}
