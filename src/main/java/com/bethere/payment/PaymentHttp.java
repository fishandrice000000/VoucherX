package com.bethere.payment;

import com.bethere.messaging.BusinessMessages;
import com.bethere.messaging.ConsumerDataSource;
import java.io.IOException;
import java.util.Map;
import java.util.function.BooleanSupplier;
import com.bethere.admission.CircuitBreaker;
import com.bethere.identity.AuthenticatedAudience;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

/** 已认证观众点击付款或取消时使用本人的原订单。 */
@RestController
@RequestMapping("/api/orders/{orderId}")
public class PaymentHttp implements AuthenticatedAudience {
    /** 本场显式开启才注入的隔离实验探针。 */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.bethere.eval.ExperimentProbe experiment;

    /** 事务内的支付意图和到账裁决。 */
    private final PaymentLedger ledger;
    /** 调用独立 Mock。 */
    private final ChannelClient channel;
    /** 只限制主动新付款的熔断器。 */
    private final CircuitBreaker breaker;
    /** 收款事务提交后触发首次出票。 */
    private final BusinessMessages messages;
    /** 在本实例内限制新付款请求的并发和等待。 */
    private final PaymentExecutor executor;
    /** 启动时确定付款准备事务边界。 */
    private final boolean mergePrepare;
    /** 区分未发出与已经可能送达的调用。 */
    private final MeterRegistry meters;

    /** 组装新付款入口。
     * @param ledger 平台账本
     * @param channel 渠道 HTTP 客户端
     * @param breaker 新付款独立熔断器
     * @param meters 入口计数
     * @param messages 首投与巡检共用的业务消息入口
     * @param settings 本实例付款开关
     * @param executor 执行用户付款的有界线程与等待预算
     */
    public PaymentHttp(PaymentLedger ledger, ChannelClient channel,
            @Qualifier("newPaymentBreaker") CircuitBreaker breaker, MeterRegistry meters, BusinessMessages messages,
            PaymentSettings settings, PaymentExecutor executor) {
        this.ledger = ledger;
        this.channel = channel;
        this.breaker = breaker;
        this.meters = meters;
        this.messages = messages;
        this.executor = executor;
        this.mergePrepare = settings.mergePrepare();
    }

    /** 客户端在发出前保存的付款尝试。
     * @param attemptId 本次尝试号
     */
    public record Attempt(String attemptId) {
    }

    /** 交给付款执行器，在原 HTTP 请求上回复最终可见的已提交进度。
     * @param actor 已认证观众
     * @param orderId 原订单
     * @param attempt 此次或重放的尝试
     * @return 同步回执或承载同样回执的异步结果
     */
    @PostMapping("/payments")
    public Object pay(@RequestAttribute(AuthenticatedAudience.USER_ID) long actor,
            @PathVariable long orderId, @RequestBody Attempt attempt) {
        return executor.execute(beginSend -> submit(actor, orderId, attempt.attemptId(), beginSend));
    }

    /**
     * 依次登记意图、记录发送并更新原尝试进展，渠道往返位于本地事务之间。
     * @param actor 付款人
     * @param orderId 原订单号
     * @param a 付款尝试号
     * @param beginSend 在调用 Mock 前且仅在此处申请本次发送权
     * @return 原尝试的已提交进展与 HTTP 状态
     */
    private ResponseEntity<PaymentLedger.Progress> submit(long actor, long orderId, String a,
            BooleanSupplier beginSend) {
        // 合并模式先借许可，重放或登记失败时直接归还，不产生渠道调用样本。
        var prepared = mergePrepare ? null : ledger.prepare(orderId, actor, a);
        if (prepared != null && !prepared.sendable(a)) {
            return ResponseEntity.ok(prepared);
        }
        boolean configured = channel.configured();
        try (var permit = configured ? breaker.tryAcquire().orElse(null) : null) {
            if (permit == null) {
                var ready = prepared == null ? ledger.prepare(orderId, actor, a) : prepared;
                if (!ready.sendable(a)) {
                    return ResponseEntity.ok(ready);
                }
                if (configured) {
                    observePermit(ready, null);
                }
                meters.counter("bethere.payment.calls", "outcome", configured ? "local_rejection" : "unconfigured")
                        .increment();
                return ResponseEntity.status(503).body(ready);
            }
            PaymentLedger.Dispatch dispatch;
            if (prepared == null) {
                dispatch = ledger.prepareAndMark(orderId, actor, a);
            } else {
                var order = ledger.markSending(orderId, a);
                if (order == null) {
                    return ResponseEntity.ok(ledger.progress(orderId, a));
                }
                dispatch = new PaymentLedger.Dispatch(prepared, order.binding());
            }
            if (dispatch.binding() == null) {
                return ResponseEntity.ok(dispatch.progress());
            }
            // 即使登记事务在 HTTP 等待截止后才提交，也禁止启动新的扣款。原号仍由查单和关单恢复。
            if (!beginSend.getAsBoolean()) {
                return ResponseEntity.status(504).build();
            }
            observePermit(dispatch.progress(), permit);
            try {
                var result = channel.call(dispatch.progress().paymentId(), dispatch.binding(), "attempts", a);
                permit.complete(true);
                meters.counter("bethere.payment.calls", "outcome", "reply").increment();
                if (ledger.direct(orderId, a, result)) {
                    meters.counter("bethere.payment.confirmed", "source", "direct").increment();
                    if (experiment != null) {
                        experiment.event("payment_confirmed", "orderId", orderId, "source", "direct");
                    }
                    messages.first("ISSUE_TICKET", Long.toString(orderId));
                }
            } catch (IOException ex) {
                permit.complete(false);
                meters.counter("bethere.payment.calls", "outcome", "unknown").increment();
            }
        }
        return ResponseEntity.ok(ledger.progress(orderId, a));
    }

    /**
     * 按真正尝试付款的原号记录渠道放行或拒绝，已结算重放不生成此事件。
     * @param ready 付款登记结果
     * @param permit 取得的调用许可，熔断拒绝时为空
     */
    private void observePermit(PaymentLedger.Progress ready, CircuitBreaker.Permit permit) {
        if (experiment != null) {
            experiment.event(permit == null ? "breaker_rejected" : "breaker_permit", "dependency", "payment",
                    "businessId", ready.paymentId(), "orderId", ready.orderId(), "attemptId", ready.attemptId(),
                    "phase", permit == null ? breaker.state() : permit.phaseAtAcquisition());
        }
    }

    /** 主动取消只能影响同一观众的订单。
     * @param actor 已认证观众
     * @param orderId 原订单
     * @return 已关闭或正在核实的订单进度
     */
    @PostMapping("/cancel")
    public Map<String, Object> cancel(@RequestAttribute(AuthenticatedAudience.USER_ID) long actor,
            @PathVariable long orderId) {
        return Map.of("orderId", orderId, "status",
                ConsumerDataSource.deliver(ConsumerDataSource.PAYMENT, () -> ledger.cancel(orderId, actor)));
    }
}
