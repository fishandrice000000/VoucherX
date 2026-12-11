package com.bethere.payment;

import com.bethere.messaging.ConsumerDataSource;
import java.io.IOException;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import static java.util.concurrent.CompletableFuture.completedFuture;
import com.bethere.admission.CircuitBreaker;
import com.bethere.identity.AuthenticatedAudience;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

/** 已认证观众点击付款或取消时使用本人的原订单。 */
@RestController
@RequestMapping("/api/orders/{orderId}")
public class PaymentHttp implements AuthenticatedAudience {
    /** 记录可确认未发送的准备阶段数据库故障和渠道通信异常。 */
    private static final Logger LOG = LoggerFactory.getLogger(PaymentHttp.class);
    /** 本场显式开启才注入的隔离实验探针。 */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.bethere.eval.ExperimentProbe experiment;

    /** 事务内的支付意图和到账裁决。 */
    private final PaymentLedger ledger;
    /** 调用独立 Mock。 */
    private final ChannelClient channel;
    /** 只限制主动新付款的熔断器。 */
    private final CircuitBreaker breaker;
    /** 同步回执和回调共用的收款协调器。 */
    private final PaymentConfirmation confirmation;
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
     * @param confirmation 在主库确认本次同步实收
     * @param settings 本实例付款开关
     * @param executor 执行用户付款的有界线程与等待预算
     */
    public PaymentHttp(PaymentLedger ledger, ChannelClient channel,
            @Qualifier("newPaymentBreaker") CircuitBreaker breaker, MeterRegistry meters,
            PaymentConfirmation confirmation,
            PaymentSettings settings, PaymentExecutor executor) {
        this.ledger = ledger;
        this.channel = channel;
        this.breaker = breaker;
        this.meters = meters;
        this.confirmation = confirmation;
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
     * @return 原请求的异步响应
     */
    @PostMapping("/payments")
    public Object pay(@RequestAttribute(AuthenticatedAudience.USER_ID) long actor,
            @PathVariable long orderId, @RequestBody Attempt attempt) {
        return executor.execute(request -> submit(actor, orderId, attempt.attemptId(), request));
    }

    /**
     * 登记意图并向渠道发送。资金确认可在当前任务内提交，或者挂接同笔确认结果后归还名额。
     * @param actor 付款人
     * @param orderId 原订单号
     * @param a 付款尝试号
     * @param request 原 HTTP 预算和发送权
     * @return 原尝试的已提交进度或可识别的发送前后失败
     */
    private CompletableFuture<ResponseEntity<?>> submit(long actor, long orderId, String a,
            PaymentExecutor.Request request) {
        // 合并模式先借许可，重放或登记失败时直接归还，不产生渠道调用样本。
        boolean sending = false;
        try {
            var prepared = mergePrepare ? null : ledger.prepare(orderId, actor, a);
            if (prepared != null && !prepared.sendable(a)) {
                return completedFuture(ResponseEntity.ok(prepared));
            }
            boolean configured = channel.configured();
            try (var permit = configured ? breaker.tryAcquire().orElse(null) : null) {
                if (permit == null) {
                    var ready = prepared == null ? ledger.prepare(orderId, actor, a) : prepared;
                    if (!ready.sendable(a)) {
                        return completedFuture(ResponseEntity.ok(ready));
                    }
                    if (configured) {
                        observePermit(ready, null);
                    }
                    meters.counter("bethere.payment.calls", "outcome",
                            configured ? "local_rejection" : "unconfigured").increment();
                    return completedFuture(ResponseEntity.status(503).body(ready));
                }
                PaymentLedger.Dispatch dispatch;
                if (prepared == null) {
                    dispatch = ledger.prepareAndMark(orderId, actor, a);
                } else {
                    var order = ledger.markSending(orderId, a);
                    if (order == null) {
                        return completedFuture(ResponseEntity.ok(ledger.progress(orderId, a)));
                    }
                    dispatch = new PaymentLedger.Dispatch(prepared, order.binding());
                }
                if (dispatch.binding() == null) {
                    return completedFuture(ResponseEntity.ok(dispatch.progress()));
                }
                // 准备事务的保守标记已经提交。只有取得原请求发送权后才允许调用渠道。
                if (!request.beginSend()) {
                    return completedFuture(PaymentExecutor.unknown());
                }
                sending = true;
                return charge(dispatch, a, request, permit);
            }
        } catch (RuntimeException failure) {
            if (sending) {
                throw failure;
            }
            if (PaymentDatabaseFailure.cannotBorrow(failure)) {
                meters.counter("bethere.payment.calls", "outcome", "preparation_connection").increment();
                LOG.warn("Payment preparation order={} attempt={} connection unavailable", orderId, a, failure);
                return completedFuture(ResponseEntity.status(503)
                        .body(Map.of("code", "PAYMENT_BUSY", "reason", "PREPARATION_CONNECTION")));
            }
            if (PaymentDatabaseFailure.uncertain(failure)) {
                meters.counter("bethere.payment.calls", "outcome", "preparation_unknown").increment();
                LOG.warn("Payment preparation order={} attempt={} result unknown", orderId, a, failure);
                return completedFuture(PaymentExecutor.unknown());
            }
            throw failure;
        }
    }

    /**
     * 发送原号并处理渠道事实。只将渠道调用结论送进渠道熔断器。
     * @param dispatch 已提交的支付意图
     * @param a 此次发送的尝试号
     * @param request 原 HTTP 的剩余预算和异步交接
     * @param permit 已取得的渠道熔断许可
     * @return 已提交的付款结果或领到原尝试后的结果未知
     */
    private CompletableFuture<ResponseEntity<?>> charge(PaymentLedger.Dispatch dispatch, String a,
            PaymentExecutor.Request request, CircuitBreaker.Permit permit) {
        observePermit(dispatch.progress(), permit);
        ChannelProtocol.Statement result;
        try {
            result = channel.call(dispatch.progress().paymentId(), dispatch.binding(), "attempts", a);
        } catch (IOException ex) {
            permit.complete(false);
            meters.counter("bethere.payment.calls", "outcome", "unknown").increment();
            LOG.info("Channel response unknown payment={} attempt={}", dispatch.progress().paymentId(), a, ex);
            return completedFuture(PaymentExecutor.unknown());
        }
        permit.complete(true);
        meters.counter("bethere.payment.calls", "outcome", "reply").increment();
        return confirmation.direct(dispatch.progress(), dispatch.binding(), result, request)
                .thenApply(progress -> progress == null ? PaymentExecutor.unknown() : ResponseEntity.ok(progress));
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
