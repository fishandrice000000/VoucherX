package com.bethere.payment;

import com.bethere.messaging.ConsumerDataSource;
import java.io.IOException;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Semaphore;
import static java.util.concurrent.CompletableFuture.completedFuture;
import com.bethere.admission.CircuitBreaker;
import com.bethere.identity.AuthenticatedAudience;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.context.request.async.DeferredResult;
import io.opentelemetry.context.Context;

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
    /** 付款、查关和退款共享的渠道熔断器。 */
    private final CircuitBreaker breaker;
    /** 同步回执和回调共用的收款协调器。 */
    private final PaymentConfirmation confirmation;
    /** 在本实例内限制新付款请求的并发和等待。 */
    private final PaymentExecutor executor;
    /** 启动时确定付款准备事务边界。 */
    private final boolean mergePrepare;
    /** 区分未发出与已经可能送达的调用。 */
    private final MeterRegistry meters;
    /** 开路期间只读主库快照的在途上限，读额度耗尽立即结束。 */
    private final Semaphore openReads = new Semaphore(8);

    /** 组装新付款入口。
     * @param ledger 平台账本
     * @param channel 渠道 HTTP 客户端
     * @param breaker 所有渠道主动操作共用的熔断器
     * @param meters 入口计数
     * @param confirmation 在主库确认本次同步实收
     * @param settings 本实例付款开关
     * @param executor 执行用户付款的有界线程与等待预算
     */
    public PaymentHttp(PaymentLedger ledger, ChannelClient channel,
            @Qualifier("paymentChannelBreaker") CircuitBreaker breaker, MeterRegistry meters,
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
        if (breaker.rejecting()) {
            return respondWhileOpen(actor, orderId, attempt.attemptId());
        }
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
            if (breaker.rejecting()) {
                return completedFuture(readWhileOpen(actor, orderId, a));
            }
            if (!channel.configured()) {
                var ready = ledger.prepare(orderId, actor, a);
                if (!ready.sendable(a)) {
                    return completedFuture(ResponseEntity.ok(ready));
                }
                meters.counter("bethere.payment.calls", "outcome", "unconfigured").increment();
                return completedFuture(ResponseEntity.status(503).body(ready));
            }
            try (var permit = breaker.tryAcquire().orElse(null)) {
                if (permit == null || permit.revoked()) {
                    return completedFuture(readWhileOpen(actor, orderId, a));
                }
                var prepared = mergePrepare ? null : ledger.prepare(orderId, actor, a);
                if (prepared != null && !prepared.sendable(a)) {
                    return completedFuture(ResponseEntity.ok(prepared));
                }
                if (permit.revoked()) {
                    return completedFuture(readWhileOpen(actor, orderId, a));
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
                if (permit.revoked()) {
                    // 准备事务已写入保守标记。保留原尝试核实，不再获得本次发送权。
                    return completedFuture(readWhileOpen(actor, orderId, a));
                }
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
     * 开路时用独立名额异步读库，避免占用付款队列或普通请求线程。
     * @param actor 认证账号
     * @param orderId 原订单
     * @param attempt 原尝试号
     * @return 准备中的 HTTP 响应或额度用完时的未知结果
     */
    private Object respondWhileOpen(long actor, long orderId, String attempt) {
        if (!acquireOpenRead()) {
            return PaymentExecutor.unknown();
        }
        var response = new DeferredResult<ResponseEntity<?>>(executor.responseTimeoutMillis());
        response.onTimeout(() -> response.setResult(PaymentExecutor.unknown()));
        var trace = Context.current();
        try {
            Thread.startVirtualThread(() -> {
                try (var ignored = trace.makeCurrent()) {
                    response.setResult(readOpenResult(actor, orderId, attempt));
                } catch (RuntimeException | Error failure) {
                    response.setErrorResult(failure);
                } finally {
                    openReads.release();
                }
            });
        } catch (RuntimeException | Error failure) {
            openReads.release();
            throw failure;
        }
        return response;
    }

    /**
     * 处理已经排队或开始准备后发现开路的请求，沿用它本来的 HTTP 截止。
     * @param actor 认证账号
     * @param orderId 原订单
     * @param attempt 原尝试号
     * @return 原结果、待确认进度或本次发送前拒绝
     */
    private ResponseEntity<?> readWhileOpen(long actor, long orderId, String attempt) {
        if (!acquireOpenRead()) {
            return PaymentExecutor.unknown();
        }
        try {
            return readOpenResult(actor, orderId, attempt);
        } finally {
            openReads.release();
        }
    }

    /** @return 能在开路预算内取到一个不排队的只读名额时为真 */
    private boolean acquireOpenRead() {
        meters.counter("bethere.dependency.operations", "dependency", "payment-channel", "operation",
                "attempts", "outcome", "breaker_rejected").increment();
        meters.counter("bethere.payment.calls", "outcome", "local_rejection").increment();
        boolean acquired = openReads.tryAcquire();
        if (!acquired) {
            meters.counter("bethere.payment.open-read", "outcome", "capacity").increment();
        }
        return acquired;
    }

    /**
     * 在当前线程只读原尝试。连接不可用时保留结果未知语义。
     * @param actor 认证账号
     * @param orderId 原订单
     * @param attempt 原尝试号
     * @return 原结果、含原号的待确认进度或本次发送前拒绝
     */
    private ResponseEntity<?> readOpenResult(long actor, long orderId, String attempt) {
        try {
            var progress = ConsumerDataSource.deliver(ConsumerDataSource.PAYMENT,
                    () -> ledger.inspectWithoutSending(orderId, actor, attempt));
            if (!progress.sendable(attempt)) {
                return ResponseEntity.ok(progress);
            }
            if ("SENT_UNKNOWN".equals(progress.attemptStatus())) {
                return ResponseEntity.status(504).body(Map.of("code", "PAYMENT_RESULT_UNKNOWN",
                        "orderId", progress.orderId(), "paymentId", progress.paymentId(), "attemptId",
                        progress.attemptId(), "attemptStatus", progress.attemptStatus(),
                        "orderStatus", progress.orderStatus()));
            }
            observePermit(progress, null);
            return ResponseEntity.status(503)
                    .body(Map.of("code", "PAYMENT_BUSY", "reason", "CHANNEL_CIRCUIT_OPEN"));
        } catch (RuntimeException failure) {
            if (PaymentDatabaseFailure.uncertain(failure) || PaymentDatabaseFailure.cannotBorrow(failure)) {
                meters.counter("bethere.payment.open-read", "outcome", "unavailable").increment();
                return PaymentExecutor.unknown();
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
        if (permit.revoked()) {
            channel.deferred("attempts");
            return completedFuture(PaymentExecutor.unknown());
        }
        observePermit(dispatch.progress(), permit);
        ChannelProtocol.Statement result;
        try {
            result = channel.call(dispatch.progress().paymentId(), dispatch.binding(), "attempts", a);
        } catch (IOException ex) {
            permit.complete(false);
            if (ex instanceof java.net.http.HttpTimeoutException) {
                meters.counter("bethere.payment.calls", "outcome", "channel_timeout").increment();
            }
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
     * 按原号和熔断器实例记录渠道放行或拒绝，已结算重放不生成此事件。
     * @param ready 付款登记结果
     * @param permit 取得的调用许可，熔断拒绝时为空
     */
    private void observePermit(PaymentLedger.Progress ready, CircuitBreaker.Permit permit) {
        if (experiment != null) {
            experiment.event(permit == null ? "breaker_rejected" : "breaker_permit", "dependency", "payment",
                    "businessId", ready.paymentId(), "orderId", ready.orderId(), "attemptId", ready.attemptId(),
                    "breakerId", System.identityHashCode(breaker),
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
