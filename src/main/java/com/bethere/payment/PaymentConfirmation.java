package com.bethere.payment;

import java.util.Objects;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import com.bethere.messaging.ConsumerDataSource;
import com.bethere.payment.ChannelProtocol.Notice;
import com.bethere.payment.ChannelProtocol.Statement;
import com.bethere.payment.NoticeLedger.Result;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PreDestroy;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

/** 将本进程的同一实收事实归给先到的事务。跟随请求在数据库事务之外等待确认结果。 */
@Service
public class PaymentConfirmation {
    /** 负责原单行锁和资金结论的事务服务。 */
    private final PaymentLedger ledger;
    /** 负责匹配已提交实收及异常通知持久收悉。 */
    private final NoticeLedger notices;
    /** 每一组精确实收事实的当前执行者。 */
    private final ConcurrentMap<Statement, CompletableFuture<Boolean>> flights = new ConcurrentHashMap<>();
    /** 不占用 HTTP 请求线程或跟随线程等待数据库。 */
    private final ThreadPoolExecutor callbacks;
    /** 跟随等待期限。 */
    private final long waitNanos;
    /** 区分谁执行、谁合并以及超时接管。 */
    private final MeterRegistry meters;

    /**
     * 配置等待上限与回调工作预算。
     * @param ledger 统一资金裁决账本
     * @param notices 通知审计事务
     * @param settings 平台支付预算
     * @param meters 合并计量
     * @param callbackThreads 执行回调核实的线程数
     * @param callbackQueue 排队等待回调核实的上限
     */
    public PaymentConfirmation(PaymentLedger ledger, NoticeLedger notices, PaymentSettings settings,
            MeterRegistry meters, @Value("${bethere.payment.callback.threads:32}") int callbackThreads,
            @Value("${bethere.payment.callback.queue-capacity:256}") int callbackQueue) {
        this.ledger = ledger;
        this.notices = notices;
        this.waitNanos = settings.confirmationWait().toNanos();
        this.meters = meters;
        this.callbacks = new ThreadPoolExecutor(callbackThreads, callbackThreads, 0, TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(callbackQueue),
                Thread.ofPlatform().name("bethere-payment-notice-", 0).factory());
    }

    /**
     * 同步回执到达之后才争取裁决权。失败或等候超时则按原尝试重新核实。
     * @param progress 平台为这次发出持久登记的支付与尝试
     * @param reply 渠道响应
     */
    void direct(PaymentLedger.Progress progress, Statement reply) {
        long order = progress.orderId();
        String attempt = progress.attemptId();
        Statement key = key(reply);
        if (key == null || key.orderId() != order || !Objects.equals(key.paymentId(), progress.paymentId())
                || !Objects.equals(key.attemptId(), attempt)) {
            ledger.direct(order, attempt, reply);
            return;
        }
        synchronous(key, "direct", () -> ledger.direct(order, attempt, reply), () -> {
        });
    }

    /**
     * 整单查关也可确认同一笔实收。共享已提交的结果后仍独立结清本轮核实待办。
     * @param original 查询使用的平台原单及支付关联
     * @param reply 渠道响应
     * @param settle 以原订单行锁核实并处理完整渠道回执
     * @param resolve 已共享实收结论后，锁住原单重新核对并结清查单义务
     */
    void reconcile(PaymentLedger.Order original, Statement reply, Supplier<Boolean> settle, Runnable resolve) {
        Statement key = key(reply);
        if (key == null || !Objects.equals(original.paymentId(), key.paymentId()) || !key.matches(original.binding())) {
            settle.get();
            return;
        }
        synchronous(key, "reconcile", settle, resolve);
    }

    /**
     * 以同步来路登记首次裁决资格，等待失败时自行用原号重新核实。
     * @param key 逐字段匹配的实收事实
     * @param source 同步回执或主动核实
     * @param settle 负责主库事务的业务入口
     * @param resolve 成功共享后需要完成的当前入口义务
     */
    private void synchronous(Statement key, String source, Supplier<Boolean> settle, Runnable resolve) {
        var owner = new CompletableFuture<Boolean>();
        var existing = flights.putIfAbsent(key, owner);
        if (existing == null) {
            metric(source, "leader");
            finish(key, owner, settle);
        } else if (follow(existing, source).join()) {
            resolve.run();
        } else {
            settle.get();
        }
    }

    /**
     * 立即登记回调的裁决资格。后到者以异步响应共享提交结果，再核对自己的通知号。
     * @param n 渠道通知
     * @return 提交后可向渠道答复的结果
     */
    CompletableFuture<Result> receive(Notice n) {
        notices.validate(n);
        Statement key = key(n.statement());
        if (key == null) {
            return callback(() -> account(n));
        }
        var owner = new CompletableFuture<Boolean>();
        var existing = flights.putIfAbsent(key, owner);
        if (existing != null) {
            return follow(existing, "notice").thenCompose(committed -> callback(() -> {
                if (committed && !notices.hasAuditEvidence(n.noticeId())) {
                    return Result.FAST;
                }
                return account(n);
            }));
        }
        metric("notice", "leader");
        var result = callback(() -> account(n));
        result.whenComplete((r, failure) -> {
            flights.remove(key, owner);
            owner.complete(failure == null && r != Result.DURABLE);
        });
        return result;
    }

    /**
     * 在回调资源中核对同号证据。尝试与事实一致的普通回调无需新增通知记录。
     * @param n 已通过协议验证的通知
     * @return 成功确认、快速收悉或异常持久收悉
     */
    private Result account(Notice n) {
        if (notices.matchesConfirmed(n)) {
            return Result.FAST;
        }
        try {
            return notices.receive(n, false);
        } catch (DuplicateKeyException conflict) {
            return notices.receive(n, true);
        }
    }

    /**
     * 异步借用回调执行与数据库预算，超额时请渠道按原号重试。
     * @param task 要执行的回调事务或已确认快照核对
     * @return 该操作的异步结果
     */
    private CompletableFuture<Result> callback(Supplier<Result> task) {
        try {
            return CompletableFuture.supplyAsync(() -> ConsumerDataSource.deliver(ConsumerDataSource.CALLBACK, task),
                    callbacks);
        } catch (RejectedExecutionException saturated) {
            metric("notice", "rejected");
            return CompletableFuture.failedFuture(new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE));
        }
    }

    /**
     * 只有裁决事务返回后才完成其他等待者。失败只解除本次执行资格。
     * @param key 精确的实收事实
     * @param owner 本次执行者的唯一实例
     * @param transaction 调用意图准备完成后的事务入口
     */
    private void finish(Statement key, CompletableFuture<Boolean> owner, Supplier<Boolean> transaction) {
        try {
            owner.complete(transaction.get());
        } catch (RuntimeException failure) {
            owner.complete(false);
            throw failure;
        } finally {
            flights.remove(key, owner);
        }
    }

    /**
     * 让每位跟随者独立超时，超时不取消真正持有裁决权的请求。
     * @param existing 正在进行的收款裁决
     * @param source 当前等待者的来路
     * @return 能以已提交结论继续处理时为真
     */
    private CompletableFuture<Boolean> follow(CompletableFuture<Boolean> existing, String source) {
        return existing.copy().completeOnTimeout(false, waitNanos, TimeUnit.NANOSECONDS).thenApply(committed -> {
            metric(source, committed ? "merged" : "takeover");
            return committed;
        });
    }

    /**
     * 只合并完整成功且尚无退款事实的报告，十进制按数值统一精度。
     * @param s 渠道同步或通知提供的报告
     * @return 完整可比较的报告，其他状态没有共享键
     */
    private Statement key(Statement s) {
        if (s == null || !s.timelyPayment() || !"PAID".equals(s.status()) || !"PAID".equals(s.attemptResult())) {
            return null;
        }
        return new Statement(s.paymentId(), s.orderId(), s.amountCents(), s.deadline().stripTrailingZeros(), s.status(),
                s.attemptId(), s.attemptResult(), s.transactionId(), s.paidAt().stripTrailingZeros(), null, null,
                s.receivedCents(), null);
    }

    /**
     * 按来源记录裁决、跟随结论和回调容量拒绝。
     * @param source 同步回执或渠道通知
     * @param path 本次的处理路径
     */
    private void metric(String source, String path) {
        meters.counter("bethere.payment.confirmation.flight", "source", source, "path", path).increment();
    }

    /** 停止回调线程，未收到 204 的原编号由渠道重试。 */
    @PreDestroy
    void stop() {
        callbacks.shutdownNow();
    }
}
