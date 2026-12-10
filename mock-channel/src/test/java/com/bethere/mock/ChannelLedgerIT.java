package com.bethere.mock;

import static org.assertj.core.api.Assertions.*;

import java.math.BigDecimal;
import java.util.UUID;
import java.util.concurrent.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

/** 从进程内业务入口验证支付、关闭、退款以及并发快照。 */
class ChannelLedgerIT {
    /** 独立测试账本。 */
    private final ChannelLedger ledger = new ChannelLedger();

    /** 返回用例内固定截止和金额的绑定。
     * @param order 独立订单号
     * @return 此原订单的绑定
     */
    private ChannelProtocol.Binding binding(long order) {
        return new ChannelProtocol.Binding(order, 18000, new BigDecimal("3100000000.123456789"));
    }

    /** 精确保存历史拒付、后续实收和唯一全额退款，并核对原通知内容。 */
    @Test
    void retainsEachAttemptAndOneRefund() {
        var p = UUID.randomUUID();
        var b = binding(11);
        assertThat(ledger.pay(p, "尝试:/A", b, true).attemptResult()).isEqualTo("DECLINED");
        var paid = ledger.pay(p, "尝试:/a", b, false);
        assertThat(paid.timelyPayment()).isTrue();
        assertThat(ledger.pay(p, "尝试:/A", b, false).attemptResult()).isEqualTo("DECLINED");
        assertThat(ledger.pay(p, "尝试:/a", b, false)).isEqualTo(paid);
        assertThat(ledger.pay(p, "new", b, false).attemptResult()).isEqualTo("ALREADY_PAID");
        assertThat(ledger.query(p)).isEqualTo(paid);
        assertThatThrownBy(() -> ledger.pay(p, "new", new ChannelProtocol.Binding(11, 17999, b.deadline()), false))
                .isInstanceOf(ResponseStatusException.class);
        assertThatThrownBy(() -> ledger.close(p, binding(12))).isInstanceOf(ResponseStatusException.class);
        assertThatThrownBy(() -> ledger.pay(p, "new", new ChannelProtocol.Binding(11, 18000, BigDecimal.ONE), false))
                .isInstanceOf(ResponseStatusException.class);
        assertThat(ledger.close(p, b)).isEqualTo(paid);
        assertThatThrownBy(() -> ledger.refund(p, new ChannelProtocol.Refund("other", 18000)))
                .isInstanceOf(ResponseStatusException.class);
        var refund = new ChannelProtocol.Refund(paid.transactionId(), 18000);
        var first = ledger.refund(p, refund);
        assertThat(ledger.refund(p, refund)).isEqualTo(first);
        assertThat(ledger.query(p).status()).isEqualTo("REFUNDED");
        assertThat(ledger.pay(p, paid.attemptId(), b, false)).isEqualTo(paid);
        var snapshot = ledger.snapshot("run");
        assertThat(snapshot.payments()).containsExactly(first);
        assertThat(snapshot.attempts().stream().map(a -> a.delivery().notice().statement())).contains(paid).hasSize(3);
        assertThat(new ChannelLedger().snapshot("run").bootId()).isNotEqualTo(snapshot.bootId());
    }

    /** 仅新拒付产生一条命中记录和一条待通知。
     * @param output 当前用例收集的日志
     */
    @Test
    @ExtendWith(OutputCaptureExtension.class)
    void countsOnlyNewDeclines(CapturedOutput output) {
        var p = UUID.randomUUID();
        var b = binding(44);
        ledger.pay(p, "a", b, true);
        ledger.pay(p, "a", b, true);
        ledger.close(p, b);
        ledger.pay(p, "after-close", b, true);
        var events = ChannelFaultHitTest.events(output);
        assertThat(events).hasSize(1);
        var event = events.getFirst();
        assertThat(event.get("paymentId").asString()).isEqualTo(p.toString());
        assertThat(event.get("attemptId").asString()).isEqualTo("a");
        assertThat(event.get("mode").asString()).isEqualTo("DECLINE");
        assertThat(ledger.snapshot("run").attempts().stream().map(a -> a.delivery().notice().noticeId()))
                .contains(event.get("noticeId").asString());
    }

    /** 先到的关闭指令与已过截止均阻止实收。 */
    @Test
    void rejectsPaymentAfterCloseOrDeadline() {
        var p = UUID.randomUUID();
        var b = binding(22);
        assertThat(ledger.close(p, b).status()).isEqualTo("CLOSED");
        assertThat(ledger.pay(p, "late", b, false).transactionId()).isNull();
        var expired = new ChannelProtocol.Binding(23, 18000, BigDecimal.ONE);
        assertThat(ledger.pay(UUID.randomUUID(), "expired", expired, false).attemptResult()).isEqualTo("CLOSED");
    }

    /** 两个不同 P 并发绑定同一订单时只保留一个，重复支付和关单一起竞争时快照保持一致。
     * @throws Exception 并发等待超时或任一任务失败
     */
    @Test
    void firstBindingCloseAndReplaysAreAtomic() throws Exception {
        var p = UUID.randomUUID();
        var other = UUID.randomUUID();
        var b = binding(33);
        var start = new CountDownLatch(1);
        try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            var competing = workers.submit(() -> {
                start.await();
                try {
                    return ledger.pay(other, "exact", b, false);
                } catch (ResponseStatusException ex) {
                    assertThat(ex.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
                    return null;
                }
            });
            var requests = new java.util.ArrayList<Future<?>>();
            for (int i = 0; i < 50; i++) {
                int action = i;
                requests.add(workers.submit(() -> {
                    start.await();
                    try {
                        return action % 3 == 0 ? ledger.close(p, b)
                                : ledger.pay(p, action % 3 == 1 ? "exact" : "new", b, false);
                    } catch (ResponseStatusException ex) {
                        assertThat(ex.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
                        return null;
                    }
                }));
            }
            start.countDown();
            for (int i = 0; i < 50; i++) {
                var snapshot = ledger.snapshot("run");
                assertThat(snapshot.payments()).hasSizeLessThanOrEqualTo(1);
                for (var attempt : snapshot.attempts()) {
                    assertThat(attempt.delivery().notice().statement()).isEqualTo(attempt.result());
                    assertThat(snapshot.payments()).extracting(ChannelProtocol.Statement::paymentId)
                            .containsExactly(attempt.result().paymentId());
                }
            }
            for (var request : requests) {
                request.get(5, TimeUnit.SECONDS);
            }
            competing.get(5, TimeUnit.SECONDS);
        }
        var snapshot = ledger.snapshot("run");
        assertThat(snapshot.payments()).hasSize(1);
        assertThat(snapshot.attempts().stream().map(a -> a.result().attemptId())).doesNotHaveDuplicates();
        var order = snapshot.payments().getFirst();
        assertThat(snapshot.attempts().stream().filter(a -> "PAID".equals(a.result().attemptResult())))
                .hasSize(order.transactionId() == null ? 0 : 1);
    }
}
