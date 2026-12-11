package com.bethere.payment;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.*;
import java.util.function.Consumer;
import java.util.function.Supplier;
import com.bethere.messaging.ConsumerDataSource;
import com.bethere.payment.ChannelProtocol.Notice;
import com.bethere.payment.ChannelProtocol.Statement;
import com.bethere.payment.NoticeLedger.Result;
import com.bethere.payment.PaymentLedger.Progress;
import io.micrometer.core.instrument.MeterRegistry;
import io.opentelemetry.context.Context;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

/** 只在同笔完整成功事实间共享已经提交的付款进度，跟随者在事务和执行线程之外等待。 */
@Service
public class PaymentConfirmation {
    /** 按照原号和裁决阶段记录已识别的数据库异常。 */
    private static final Logger LOG = LoggerFactory.getLogger(PaymentConfirmation.class);
    /** 原订单行锁内的资金裁决。 */
    private final PaymentLedger ledger;
    /** 回调稳定号和异常证据。 */
    private final NoticeLedger notices;
    /** 每组完整事实当前运行的一轮裁决。 */
    private final ConcurrentMap<Statement, Flight> flights = new ConcurrentHashMap<>();
    /** 付款、回调、主动查关共享的独立订阅上限。 */
    private final Semaphore waiters;
    /** 通知确认和同号审计的执行预算。 */
    private final ThreadPoolExecutor callbacks;
    /** 主动查关跟随到期时只解除订阅，数据库操作仍由原路由线程执行。 */
    private final ScheduledThreadPoolExecutor deadlines;
    /** 通知与主动查关跟随的本实例等待预算。 */
    private final long responseNanos;
    /** 区分执行、共享、取连接失败、接管和等待到期。 */
    private final MeterRegistry meters;

    /**
     * 配置全实例跟随订阅和回调执行预算。
     * @param ledger 统一资金裁决账本
     * @param notices 通知审计账本
     * @param settings 本实例订阅容量
     * @param execution 原付款 HTTP 等待预算
     * @param meters 合并计量
     * @param callbackThreads 执行回调核实的工作线程数
     * @param callbackQueue 排队等待回调核实的容量
     */
    public PaymentConfirmation(PaymentLedger ledger, NoticeLedger notices, PaymentSettings settings,
            PaymentExecutionSettings execution, MeterRegistry meters,
            @Value("${bethere.payment.callback.threads:32}") int callbackThreads,
            @Value("${bethere.payment.callback.queue-capacity:256}") int callbackQueue) {
        this.ledger = ledger;
        this.notices = notices;
        this.waiters = new Semaphore(settings.confirmationWaiterCapacity());
        this.responseNanos = execution.responseTimeout().toNanos();
        this.meters = meters;
        this.callbacks = new ThreadPoolExecutor(callbackThreads, callbackThreads, 0, TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(callbackQueue),
                Thread.ofPlatform().name("bethere-payment-notice-", 0).factory());
        this.deadlines = new ScheduledThreadPoolExecutor(1,
                Thread.ofPlatform().daemon().name("payment-confirmation-deadline").factory());
        deadlines.setRemoveOnCancelPolicy(true);
    }

    /** @return 回调或主动查关本次操作的单调截止，调用方须在首次工作之前取值 */
    long deadline() {
        return System.nanoTime() + responseNanos;
    }

    /**
     * 取得同步回执后裁决或订阅实收，已有发送权的首位执行者在 HTTP 结束后仍可完成裁决。
     * @param progress 平台登记的支付和实际发送的尝试
     * @param binding 发送前已登记的不可变订单绑定
     * @param reply 渠道响应
     * @param request 原 HTTP 请求的剩余预算和撤销通知
     * @return 本次尝试的已提交付款进度，没有可靠结论时为空
     */
    CompletableFuture<Progress> direct(Progress progress, ChannelProtocol.Binding binding, Statement reply,
            PaymentExecutor.Request request) {
        Statement key = key(reply);
        Supplier<Decision> transaction = () -> new Decision(
                ledger.direct(progress.orderId(), progress.attemptId(), reply), null, true);
        var participant = new Participant("direct", request.deadline(), transaction, request::resume);
        if (key == null || !key.matches(binding) || !Objects.equals(key.paymentId(), progress.paymentId())
                || !Objects.equals(key.attemptId(), progress.attemptId())) {
            return standalone(participant).thenApply(Decision::progress);
        }
        subscribe(key, participant, request::onEnd);
        return participant.answer.thenApply(Decision::progress);
    }

    /**
     * 整单查关可裁决同一笔实收。恢复线程保留本次租约，只有已匹配实收才补做共享结果的核实义务。
     * @param original 查询使用的平台注册订单
     * @param reply 渠道回执
     * @param deadline 从本轮查关操作开始计算的单调截止
     * @param executor 拥有本轮租约的主动核实执行器
     * @param settle 在原订单锁下处理渠道整单回执，匹配实收时返回进度
     * @param resolve 共享结果后锁定原单核实并结清本轮查单待办
     */
    void reconcile(PaymentLedger.Order original, Statement reply, long deadline, Executor executor,
            Supplier<Progress> settle, Runnable resolve) {
        Statement key = key(reply);
        var participant = new Participant("reconcile", deadline, () -> new Decision(settle.get(), null, true),
                executor);
        if (key == null || !Objects.equals(original.paymentId(), key.paymentId()) || !key.matches(original.binding())) {
            standalone(participant).join();
            return;
        }
        subscribe(key, participant, expire -> scheduleExpiry(participant, expire));
        // 主动查关的虚拟线程保留原有并发许可及租约，不占用付款执行名额或连接。
        Decision result = participant.answer.join();
        if (!result.settledByCaller() && result.progress() != null && deadline - System.nanoTime() > 0) {
            resolve.run();
        }
    }

    /**
     * 核验通知号后异步处理回调，只在独立的通知义务完成时收悉。
     * @param n 渠道通知
     * @return 已提交的确认、快速收悉或异常收悉
     */
    CompletableFuture<Result> receive(Notice n) {
        long deadline = deadline();
        notices.validate(n);
        var participant = new Participant("notice", deadline, () -> {
            var account = account(n);
            return new Decision(account.paid(), account.result(), true);
        }, callbacks);
        Statement key = key(n.statement());
        CompletableFuture<Result> response = new CompletableFuture<>();
        try {
            // 回调名额从一开始就只用在实际读写，跟随判断本身无需排入工作队列。
            if (key == null) {
                launch(participant, () -> {
                    if (participant.expired()) {
                        participant.answer.complete(Decision.UNKNOWN);
                    } else {
                        standalone(participant);
                    }
                }, () -> participant.answer.complete(Decision.UNKNOWN));
            } else {
                subscribe(key, participant, expire -> response.whenComplete((result, failure) -> expire.run()));
            }
            participant.answer.thenCompose(result -> noticeResult(n, participant, result))
                    .whenComplete((value, failure) -> {
                        if (failure == null) {
                            response.complete(value);
                        } else {
                            response.completeExceptionally(failure);
                        }
                    });
        } catch (RuntimeException failure) {
            response.completeExceptionally(failure);
        }
        var timer = response.orTimeout(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
        return timer.exceptionallyCompose(failure -> CompletableFuture.failedFuture(
                failure instanceof TimeoutException ? unavailable() : failure));
    }

    /**
     * 同笔资金结果可共享，每个回调仍需用自己的通知号核对已入库的原文和冲突证据。
     * @param notice 当前原通知
     * @param participant 当前回调的追踪和时间预算
     * @param decision 裁决结果
     * @return 回调当前可对渠道承诺的收悉结论
     */
    private CompletableFuture<Result> noticeResult(Notice notice, Participant participant, Decision decision) {
        if (decision.notice() != null) {
            return CompletableFuture.completedFuture(decision.notice());
        }
        if (decision.progress() == null) {
            return CompletableFuture.failedFuture(unavailable());
        }
        var audited = new CompletableFuture<Result>();
        launch(participant, () -> {
            try {
                if (participant.expired()) {
                    audited.completeExceptionally(unavailable());
                } else {
                    audited.complete(
                            notices.hasAuditEvidence(notice.noticeId()) ? account(notice).result() : Result.FAST);
                }
            } catch (RuntimeException | Error failure) {
                audited.completeExceptionally(failure);
            }
        }, () -> audited.completeExceptionally(unavailable()));
        return audited;
    }

    /**
     * 在回调资源中核对同号证据。普通回调与已确认实收一致时可省略通知写入。
     * @param n 已通过协议检查的通知
     * @return 回调裁决及匹配实收时的付款进度
     */
    private NoticeLedger.Account account(Notice n) {
        var confirmed = notices.matchesConfirmed(n);
        if (confirmed != null) {
            return new NoticeLedger.Account(Result.FAST, confirmed);
        }
        try {
            return notices.receive(n, false);
        } catch (DuplicateKeyException conflict) {
            return notices.receive(n, true);
        }
    }

    /**
     * 按照当前来路执行不可共享的回执，只映射可识别的数据库故障。
     * @param participant 当前来路的预算和事务
     * @return 此来路已提交的独立裁决
     */
    private CompletableFuture<Decision> standalone(Participant participant) {
        try {
            participant.answer.complete(participant.transaction.get());
        } catch (RuntimeException failure) {
            if (PaymentDatabaseFailure.rolledBack(failure) || PaymentDatabaseFailure.uncertain(failure)) {
                report(participant, null, failure, databasePath(failure));
                participant.answer.complete(Decision.UNKNOWN);
            } else {
                participant.answer.completeExceptionally(failure);
            }
        } catch (Error failure) {
            participant.answer.completeExceptionally(failure);
        }
        return participant.answer;
    }

    /**
     * 以完整资金事实选出第一位执行者，或登记可独立撤销的有界订阅。
     * @param key 完整且按数值归一的成功事实
     * @param participant 本次来路的处理上下文
     * @param onEnd 登记本次原请求结束时的清理
     */
    private void subscribe(Statement key, Participant participant, Consumer<Runnable> onEnd) {
        participant.onEnd = onEnd;
        var initial = new Flight();
        var current = flights.putIfAbsent(key, initial);
        if (current == null) {
            metric(participant.source, "leader");
            if ("notice".equals(participant.source)) {
                launch(participant, () -> execute(key, initial, participant, true),
                        () -> finish(key, initial, participant, Decision.UNKNOWN, null, true));
            } else {
                execute(key, initial, participant, false);
            }
            return;
        }
        synchronized (current) {
            if (current.finished) {
                share(participant, current.paid, current.failure);
                return;
            }
            if (participant.expired() || !waiters.tryAcquire()) {
                metric(participant.source, participant.expired() ? "wait_timeout" : "waiter_rejected");
                participant.answer.complete(Decision.UNKNOWN);
                return;
            }
            current.followers.add(participant);
        }
        metric(participant.source, "subscribed");
        onEnd.accept(() -> withdraw(current, participant));
    }

    /**
     * 只撤销一位尚未取得裁决权的跟随者。
     * @param flight 已登记的本机裁决
     * @param participant 到期或离开的原请求
     */
    private void withdraw(Flight flight, Participant participant) {
        synchronized (flight) {
            if (!flight.followers.remove(participant)) {
                return;
            }
            waiters.release();
        }
        metric(participant.source, participant.expired() ? "wait_timeout" : "wait_detached");
        participant.answer.complete(Decision.UNKNOWN);
    }

    /**
     * 为被动等待的主动查关任务安排独立到期，工作已启动时保留租约直至其裁决结束。
     * @param participant 主动查关本轮的上下文
     * @param expire 仅撤销本次订阅的动作
     */
    private void scheduleExpiry(Participant participant, Runnable expire) {
        try {
            var timer = deadlines.schedule(expire, participant.deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
            participant.answer.whenComplete((result, failure) -> timer.cancel(false));
        } catch (RejectedExecutionException stopped) {
            expire.run();
        }
    }

    /**
     * 使用本次来路的执行器。恢复上下文后才允许延续逻辑执行数据库操作。
     * @param participant 延续任务的原来路
     * @param work 实际需要执行的操作
     * @param rejected 执行器关闭或饱和时的处理
     */
    private void launch(Participant participant, Runnable work, Runnable rejected) {
        try {
            participant.executor.execute(() -> {
                try (var ignored = participant.trace.makeCurrent()) {
                    String route = "notice".equals(participant.source)
                            ? ConsumerDataSource.CALLBACK
                            : ConsumerDataSource.PAYMENT;
                    ConsumerDataSource.deliver(route, () -> {
                        work.run();
                        return null;
                    });
                }
            });
        } catch (RejectedExecutionException saturated) {
            metric(participant.source, "rejected");
            rejected.run();
        }
    }

    /**
     * 执行唯一的平台裁决并区分可安全接管、提交不确定与应用错误。
     * @param key 正在裁决的完整资金事实
     * @param flight 本笔事实的当前执行实例
     * @param participant 本轮裁决的执行者
     * @param checkBudget 需要在排队结束后再次检查预算时为真
     */
    private void execute(Statement key, Flight flight, Participant participant, boolean checkBudget) {
        Decision decision = Decision.UNKNOWN;
        Throwable unexpected = null;
        boolean retry = checkBudget && participant.expired();
        if (!retry) {
            try {
                decision = participant.transaction.get();
            } catch (RuntimeException failure) {
                retry = PaymentDatabaseFailure.rolledBack(failure);
                if (retry || PaymentDatabaseFailure.uncertain(failure)) {
                    report(participant, key, failure, databasePath(failure));
                    if (!retry && !participant.expired()) {
                        try {
                            decision = new Decision(ledger.confirmed(key), null, false);
                        } catch (RuntimeException probeFailure) {
                            if (PaymentDatabaseFailure.rolledBack(probeFailure)
                                    || PaymentDatabaseFailure.uncertain(probeFailure)) {
                                report(participant, key, probeFailure, "commit_probe_failed");
                            } else {
                                unexpected = probeFailure;
                            }
                        } catch (Error probeFailure) {
                            unexpected = probeFailure;
                        }
                    }
                } else {
                    unexpected = failure;
                }
            } catch (Error failure) {
                unexpected = failure;
            }
        }
        finish(key, flight, participant, decision, unexpected, retry);
    }

    /**
     * 只有可证的安全失败能选一次接管者。当前执行结束后才发布结果并按实例清理。
     * @param key 正在裁决的完整资金事实
     * @param flight 本笔事实的当前执行实例
     * @param owner 当前执行者
     * @param decision 本次事务结束后的付款进度
     * @param failure 应透出的应用错误
     * @param retry 已知未执行或已回滚时为真
     */
    private void finish(Statement key, Flight flight, Participant owner, Decision decision, Throwable failure,
            boolean retry) {
        Participant successor = null;
        List<Participant> resolved = List.of();
        boolean ownerFollows = false;
        synchronized (flight) {
            if (retry && !flight.transferred) {
                successor = flight.followers.stream().filter(p -> !p.expired()).findFirst().orElse(null);
                if (successor != null) {
                    flight.transferred = true;
                    flight.followers.remove(successor);
                    if (!owner.expired()) {
                        // 将接管者原有的订阅位置交给仍有等待预算的首位执行者。
                        flight.followers.add(owner);
                        ownerFollows = true;
                    } else {
                        waiters.release();
                    }
                }
            }
            if (successor == null) {
                flight.finished = true;
                flight.paid = decision.progress();
                flight.failure = failure;
                resolved = new ArrayList<>(flight.followers);
                flight.followers.clear();
                waiters.release(resolved.size());
                flights.remove(key, flight);
            }
        }
        if (ownerFollows) {
            owner.onEnd.accept(() -> withdraw(flight, owner));
        } else if (failure == null) {
            owner.answer.complete(decision);
        } else {
            owner.answer.completeExceptionally(failure);
        }
        for (Participant follower : resolved) {
            share(follower, decision.progress(), failure);
        }
        if (successor != null) {
            Participant next = successor;
            metric(next.source, "takeover");
            launch(next, () -> execute(key, flight, next, true),
                    () -> finish(key, flight, next, Decision.UNKNOWN, null, false));
        }
    }

    /**
     * 将已提交的付款事实交给一位仍有效的跟随者。
     * @param participant 接收结果的原来路
     * @param progress 成功裁决的完整付款进度
     * @param failure 需要保留诊断的应用异常
     */
    private void share(Participant participant, Progress progress, Throwable failure) {
        if (participant.expired()) {
            metric(participant.source, "wait_timeout");
            participant.answer.complete(Decision.UNKNOWN);
        } else if (failure != null) {
            participant.answer.completeExceptionally(failure);
        } else if (progress == null) {
            participant.answer.complete(Decision.UNKNOWN);
        } else {
            metric(participant.source, "merged");
            participant.answer.complete(new Decision(progress, null, false));
        }
    }

    /**
     * 只合并完整成功且无退款事实的报告，十进制按数值统一精度。
     * @param s 渠道同步或通知提供的报告
     * @return 完整可比较的实收事实，其他状态没有共享键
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
     * 回调未可靠收悉时由渠道按同一通知号重试。
     * @return 回调的临时服务不可用响应
     */
    private ResponseStatusException unavailable() {
        return new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE);
    }

    /**
     * 为裁决的数据库故障选择可归档的原因。
     * @param failure 事务入口报告的异常
     * @return 连接借用、已回滚或提交不确定的指标标签
     */
    private String databasePath(RuntimeException failure) {
        if (PaymentDatabaseFailure.cannotBorrow(failure)) {
            return "confirmation_connection";
        }
        return PaymentDatabaseFailure.rolledBack(failure) ? "rolled_back" : "commit_unknown";
    }

    /**
     * 保留原支付及异常信息，避免已知资源故障与其他应用错误混计。
     * @param participant 本次裁决来路
     * @param key 精确实收事实，非匹配路径为空
     * @param failure 原始异常
     * @param path 确认阶段
     */
    private void report(Participant participant, Statement key, RuntimeException failure, String path) {
        metric(participant.source, path);
        LOG.warn("Payment confirmation source={} payment={} path={}", participant.source,
                key == null ? null : key.paymentId(), path, failure);
    }

    /**
     * 记录来源和本次实际采取的裁决路径。
     * @param source 回执、通知或整单核实
     * @param path 处理路径
     */
    private void metric(String source, String path) {
        meters.counter("bethere.payment.confirmation.flight", "source", source, "path", path).increment();
    }

    /** 停止接收新回调，已排队的本机裁决仍可卸载各自订阅。 */
    @PreDestroy
    void stop() {
        callbacks.shutdown();
        deadlines.shutdown();
    }

    /**
     * 收款协调得到的付款进度和当前来路已独立完成的义务。
     * @param progress 原尝试进度，未知或仅可靠收悉异常时为空
     * @param notice 当前回调自己已完成的通知审计结果，其余来路为空
     * @param settledByCaller 主动核实是否已经结清本轮查单待办
     */
    private record Decision(Progress progress, Result notice, boolean settledByCaller) {
        /** 没有已提交的可靠结论。 */
        private static final Decision UNKNOWN = new Decision(null, null, false);
    }

    /** 同一组资金事实当前唯一的裁决实例，以实例自身为互斥锁。 */
    private static final class Flight {
        /** 插入顺序选出仍有效的首位跟随者接管。 */
        private final Set<Participant> followers = new LinkedHashSet<>();
        /** 当前这一轮已经选过接管者。 */
        private boolean transferred;
        /** 允许在映射移除前取得引用的跟随者读到最后结果。 */
        private boolean finished;
        /** 已提交的成功付款进度，未知时为空。 */
        private Progress paid;
        /** 当前裁决的未映射应用错误。 */
        private Throwable failure;
    }

    /** 撤销和接管都按本次来路独立保存状态。 */
    private static final class Participant {
        /** 区分同步回执、回调和整单核实。 */
        private final String source;
        /** 从该来路开始计算的截止时刻。 */
        private final long deadline;
        /** 来路独立持久化或核实事务。 */
        private final Supplier<Decision> transaction;
        /** 在异步接管或核实之前取得原来路的执行名额。 */
        private final Executor executor;
        /** 延续任务启动前恢复原入口追踪。 */
        private final Context trace = Context.current();
        /** 在原 HTTP 或恢复任务等待结束时撤销本次订阅。 */
        private Consumer<Runnable> onEnd;
        /** 仅属于当前请求的结果或订阅。 */
        private final CompletableFuture<Decision> answer = new CompletableFuture<>();

        /**
         * 保存当前来路的预算与处理上下文。
         * @param source 同步回执、回调或整单核实
         * @param deadline 原请求的单调截止
         * @param transaction 用当前来路执行的订单裁决或通知事务
         * @param executor 异步接管和核实的执行器
         */
        private Participant(String source, long deadline, Supplier<Decision> transaction, Executor executor) {
            this.source = source;
            this.deadline = deadline;
            this.transaction = transaction;
            this.executor = executor;
        }

        /** @return 当前来路已耗尽自己的剩余预算时为真 */
        private boolean expired() {
            return deadline - System.nanoTime() <= 0;
        }
    }
}
