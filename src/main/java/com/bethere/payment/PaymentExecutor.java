package com.bethere.payment;

import com.bethere.messaging.ConsumerDataSource;
import io.micrometer.core.instrument.MeterRegistry;
import io.opentelemetry.context.Context;
import jakarta.annotation.PreDestroy;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Component;
import org.springframework.web.context.request.async.DeferredResult;

/** 用户付款共用的有界执行预算和独立 HTTP 等待生命周期。 */
@Component
public final class PaymentExecutor {
    /** 同一次状态转换裁决发送、等待终止和响应。 */
    private enum Phase {
        WAITING, PREPARING, SENDING, FINISHED
    }

    /** 单实例付款预算。 */
    private final PaymentExecutionSettings settings;
    /** 队列等待、拒绝与响应到期计量。 */
    private final MeterRegistry meters;
    /** 固定数量的付款工作名额。 */
    private final ThreadPoolExecutor workers;
    /** 排队与 HTTP 计时独立于付款工作名额。 */
    private final ScheduledThreadPoolExecutor deadlines;
    /** 停机时仍需结束的原 HTTP 请求，含已异步订阅的请求。 */
    private final Set<Task> pending = ConcurrentHashMap.newKeySet();
    /** 使停止接受请求与授予发送权按同一顺序裁决。 */
    private final Object sendGate = new Object();
    /** 已停止接受新付款，发送权只可在标记前取得。 */
    private boolean stopping;

    /**
     * 建立付款执行器，零容量时仅允许直接交接空闲工作线程。
     * @param settings 已校验的线程、排队和等待预算
     * @param meters 本实例指标表
     */
    public PaymentExecutor(PaymentExecutionSettings settings, MeterRegistry meters) {
        this.settings = settings;
        this.meters = meters;
        BlockingQueue<Runnable> queue = settings.queueCapacity() == 0 ? new SynchronousQueue<>()
                : new ArrayBlockingQueue<>(settings.queueCapacity());
        workers = new ThreadPoolExecutor(settings.concurrency(), settings.concurrency(), 0, TimeUnit.SECONDS,
                queue, Thread.ofVirtual().name("payment-worker-", 0).inheritInheritableThreadLocals(false).factory(),
                new ThreadPoolExecutor.AbortPolicy());
        deadlines = new ScheduledThreadPoolExecutor(1, Thread.ofPlatform().daemon().name("payment-deadline").factory());
        deadlines.setRemoveOnCancelPolicy(true);
        deadlines.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
        meters.gauge("bethere.payment.executor.active", workers, ThreadPoolExecutor::getActiveCount);
        meters.gauge("bethere.payment.executor.queued", queue, BlockingQueue::size);
    }

    /** @return 用户付款响应的总等待上限，开路只读路径沿用这个预算 */
    long responseTimeoutMillis() {
        return settings.responseTimeout().toMillis();
    }

    /** 一次用户付款的发送权、时限及异步交接。 */
    interface Request {
        /** @return 本次调用成功取得唯一发送权时为真 */
        boolean beginSend();

        /** @return 从原请求提交时刻起算的单调截止时间 */
        long deadline();

        /**
         * 在原请求结束时撤销本次订阅。若请求已结束，则立即执行撤销。
         * @param detach 只释放等待状态的操作
         */
        void onEnd(Runnable detach);

        /**
         * 为仅重做平台确认的延续工作申请付款执行名额。
         * @param confirmation 已登记的确认任务
         * @throws RejectedExecutionException 队列已满或执行器已关闭
         */
        void resume(Runnable confirmation);
    }

    /**
     * 使用原 HTTP 请求等待付款进度。关闭执行器时在调用线程开始处理，后续仍可异步订阅确认。
     * @param payment 在扣款前申请发送权的付款操作
     * @return 交给 Spring MVC 恢复分派的结果
     */
    DeferredResult<ResponseEntity<?>> execute(
            Function<Request, CompletableFuture<ResponseEntity<?>>> payment) {
        Task task = new Task(payment);
        synchronized (sendGate) {
            if (stopping) {
                task.reject("shutdown");
                return task.response;
            }
            pending.add(task);
        }
        try {
            task.responseTimer = deadlines.schedule(task::timeout, task.deadline() - System.nanoTime(),
                    TimeUnit.NANOSECONDS);
            if (settings.enabled()) {
                task.queueTimer = deadlines.schedule(task::expireQueue,
                        settings.queueTimeout().toNanos() - (System.nanoTime() - task.submitted), TimeUnit.NANOSECONDS);
                workers.execute(task);
                if (task.phase.get() == Phase.FINISHED) {
                    workers.remove(task);
                }
            } else {
                task.run();
            }
        } catch (RejectedExecutionException rejected) {
            task.reject(workers.isShutdown() ? "shutdown" : "full");
        } finally {
            if (task.phase.get() == Phase.FINISHED) {
                task.cancelTimers();
            }
        }
        return task.response;
    }

    /**
     * 将可证本次未发送的拒绝交还给观众。
     * @return 带稳定错误码的 503 响应
     */
    static ResponseEntity<?> busy() {
        return ResponseEntity.status(503).body(Map.of("code", "PAYMENT_BUSY"));
    }

    /**
     * 保留可能有实收的原尝试，客户端可按原号读取此后的提交结果。
     * @return 带稳定错误码的 504 响应
     */
    static ResponseEntity<?> unknown() {
        return ResponseEntity.status(504).body(Map.of("code", "PAYMENT_RESULT_UNKNOWN"));
    }

    /** 一次付款从排队至异步响应结束的状态。 */
    private final class Task implements Runnable, Request {
        /** 取得执行名额后运行的业务逻辑，可返回尚未完成的结果。 */
        private final Function<Request, CompletableFuture<ResponseEntity<?>>> payment;
        /** 恢复入口请求的追踪上下文。 */
        private final Context trace = Context.current();
        /** 排队、发送和等待共用的单调起点。 */
        private final long submitted = System.nanoTime();
        /** 付款与 HTTP 生命周期的裁决状态。 */
        private final AtomicReference<Phase> phase = new AtomicReference<>(Phase.WAITING);
        /** 仅用于撤销该请求挂接的异步订阅。 */
        private final CompletableFuture<Void> ended = new CompletableFuture<>();
        /** 由任务、拒绝或计时器最先完成的结果。 */
        private final DeferredResult<ResponseEntity<?>> response = new DeferredResult<>(
                settings.responseTimeout().toMillis());
        /** 排队时限，开始执行后取消。 */
        private volatile ScheduledFuture<?> queueTimer;
        /** 与原 HTTP 请求绑定的总时限，工作线程归还后仍然生效。 */
        private volatile ScheduledFuture<?> responseTimer;

        /**
         * 登记容器超时与连接关闭通知。
         * @param payment 待执行付款
         */
        Task(Function<Request, CompletableFuture<ResponseEntity<?>>> payment) {
            this.payment = payment;
            response.onTimeout(this::timeout);
            response.onError(error -> end());
            response.onCompletion(this::end);
        }

        /** @return 原提交起点加总等待时限 */
        @Override
        public long deadline() {
            return submitted + settings.responseTimeout().toNanos();
        }

        /**
         * 在响应结束时移除订阅，不修改已开始的收款事务。
         * @param detach 当前付款的订阅撤销动作
         */
        @Override
        public void onEnd(Runnable detach) {
            ended.thenRun(detach);
        }

        /**
         * 占用一个付款工作名额执行接管。裁决工作自身恢复正确路由与追踪。
         * @param confirmation 随其他付款一同排队的确认任务
         * @throws RejectedExecutionException 执行器已满或已停止
         */
        @Override
        public void resume(Runnable confirmation) {
            workers.execute(confirmation);
        }

        /** 清理本次请求的队列位置、计时任务和独立订阅。 */
        private void cleanup() {
            workers.remove(this);
            pending.remove(this);
            cancelTimers();
            ended.complete(null);
        }

        /** 释放尚存的计时任务。 */
        private void cancelTimers() {
            cancel(queueTimer);
            cancel(responseTimer);
        }

        /**
         * 已安装的计时任务才需要取消。
         * @param timer 对应排队或原响应的计时任务
         */
        private void cancel(ScheduledFuture<?> timer) {
            if (timer != null) {
                timer.cancel(false);
            }
        }

        /** @return 本次调用结束前的阶段，据此避免第二次完成响应 */
        private Phase end() {
            Phase old = phase.getAndSet(Phase.FINISHED);
            if (old != Phase.FINISHED) {
                cleanup();
            }
            return old;
        }

        /** 排队超时只影响仍未开始的任务。 */
        private void expireQueue() {
            reject("queue_timeout");
        }

        /**
         * 以本地忙拒绝尚未开始的请求。
         * @param reason 本次未执行的原因
         */
        private void reject(String reason) {
            if (phase.compareAndSet(Phase.WAITING, Phase.FINISHED)) {
                cleanup();
                rejectResponse(reason);
            }
        }

        /**
         * 输出执行器的明确拒绝，供运行侧区分队满、排队超时及停机。
         * @param reason 可证本次未获得发送权的执行器拒绝原因
         */
        private void rejectResponse(String reason) {
            meters.counter("bethere.payment.executor.rejected", "reason", reason).increment();
            response.setResult(busy());
        }

        /** HTTP 到期结束等待，已获得发送权时原资金义务继续履行。 */
        private void timeout() {
            Phase old = end();
            if (old == Phase.WAITING) {
                rejectResponse("queue_timeout");
            } else if (old != Phase.FINISHED) {
                meters.counter("bethere.payment.executor.response.timeout", "phase", old.name()).increment();
                response.setResult(unknown());
            }
        }

        /** @return 尚未超时、断开或进入停机时授予本次唯一发送权 */
        @Override
        public boolean beginSend() {
            synchronized (sendGate) {
                if (deadline() - System.nanoTime() <= 0) {
                    timeout();
                }
                if (stopping && phase.compareAndSet(Phase.PREPARING, Phase.FINISHED)) {
                    cleanup();
                    rejectResponse("shutdown");
                }
                return phase.compareAndSet(Phase.PREPARING, Phase.SENDING);
            }
        }

        /** 确认排队时限后开始付款，挂接异步结果即归还工作名额。 */
        @Override
        public void run() {
            cancel(queueTimer);
            long waited = System.nanoTime() - submitted;
            if (settings.enabled() && waited >= settings.queueTimeout().toNanos()) {
                expireQueue();
                return;
            }
            synchronized (sendGate) {
                if (stopping) {
                    reject("shutdown");
                    return;
                }
                if (!phase.compareAndSet(Phase.WAITING, Phase.PREPARING)) {
                    return;
                }
            }
            if (settings.enabled()) {
                meters.timer("bethere.payment.executor.wait").record(waited, TimeUnit.NANOSECONDS);
            }
            try (var ignored = trace.makeCurrent()) {
                ConsumerDataSource.deliver(ConsumerDataSource.PAYMENT, () -> payment.apply(this))
                        .whenComplete(this::finish);
            } catch (RuntimeException | Error failure) {
                finish(null, failure);
            }
        }

        /**
         * 将已提交付款结果或应用异常交还原 HTTP 请求。
         * @param answer 本次付款的可见结果
         * @param failure 未映射的应用或业务异常
         */
        private void finish(ResponseEntity<?> answer, Throwable failure) {
            if (deadline() - System.nanoTime() <= 0) {
                timeout();
            }
            if (end() != Phase.FINISHED) {
                if (failure == null) {
                    response.setResult(answer);
                } else {
                    response.setErrorResult(failure instanceof CompletionException && failure.getCause() != null
                            ? failure.getCause()
                            : failure);
                }
            }
        }
    }

    /** 停止授予新发送权，清退排队任务并限时等候已开始的资金裁决。 */
    @PreDestroy
    public void shutdown() {
        synchronized (sendGate) {
            stopping = true;
            workers.shutdown();
        }
        pending.forEach(task -> task.reject("shutdown"));
        try {
            if (!workers.awaitTermination(settings.shutdownTimeout().toMillis(), TimeUnit.MILLISECONDS)) {
                workers.shutdownNow();
            }
        } catch (InterruptedException interrupted) {
            workers.shutdownNow();
            Thread.currentThread().interrupt();
        } finally {
            pending.forEach(Task::timeout);
            deadlines.shutdownNow();
        }
    }
}
