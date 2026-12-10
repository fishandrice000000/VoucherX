package com.bethere.payment;

import java.util.concurrent.CompletableFuture;
import com.bethere.eval.ExperimentProbe;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

/** Mock 专用的无签名回调，付款人的凭据不会赋予渠道身份。 */
@RestController
public class PaymentNotifications {
    /** 试次逐号回调收悉证据。 */
    @Autowired(required = false)
    private ExperimentProbe experiment;
    /** 合并已核实的成功报告，由后台事务裁决其余通知。 */
    private final PaymentConfirmation confirmation;
    /** 按成功核实、通知确认和异常持久收悉分别计数。 */
    private final MeterRegistry meters;

    /**
     * 装配异步通知入口。
     * @param confirmation 支付确认协调器
     * @param meters 回调计量
     */
    public PaymentNotifications(PaymentConfirmation confirmation, MeterRegistry meters) {
        this.confirmation = confirmation;
        this.meters = meters;
    }

    /**
     * 确认实收或可靠保存通知处理义务后，答复渠道已经收悉。
     * @param n 原号及渠道事实
     * @return 异步收悉结果
     */
    @PostMapping("/api/payment-notifications")
    public CompletableFuture<ResponseEntity<Void>> receive(@RequestBody ChannelProtocol.Notice n) {
        return confirmation.receive(n).thenApply(result -> {
            String path = switch (result) {
                case FAST -> "fast";
                case CONFIRMED -> "confirmed";
                case DURABLE -> "durable";
            };
            meters.counter("bethere.payment.callback", "path", path).increment();
            if (experiment != null) {
                experiment.event(result == NoticeLedger.Result.FAST ? "notice_fast_ack" : "notice_committed",
                        "noticeId", n.noticeId(), "orderId", n.statement().orderId(), "path", path);
            }
            return ResponseEntity.noContent().build();
        });
    }
}
