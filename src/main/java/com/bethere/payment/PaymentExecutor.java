package com.bethere.payment;

import com.bethere.messaging.ConsumerDataSource;
import io.micrometer.core.instrument.MeterRegistry;
import io.opentelemetry.context.Context;
import jakarta.annotation.PreDestroy;
import java.util.Map;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Component;
import org.springframework.web.context.request.async.DeferredResult;

/** 只接收用户付款。使用固定数量的虚拟工作线程和有界 FIFO 队列，排队阶段不持有数据库连接或渠道许可。 */
@Component
public final class PaymentExecutor {
    /** 调用渠道前的最后一次放行与超时共用同一状态，超时不能撤销已经发出的请求。 */
    private enum Phase {
        WAITING, PREPARING, SENDING, FINISHED
    }

    /** 单实例付款预算。 */
    private final PaymentExecutionSettings settings;
    /** 队列深度、等待时间和本地拒绝原因。 */
    private final MeterRegistry meters;
    /** 只在工作名额内启动付款，队满时抛出异常交给入口收悉。 */
    private final ThreadPoolExecutor workers;
    /** 独立触发排队到期和 HTTP 超时，避免依赖已被占满的付款线程。 */
    private final ScheduledThreadPoolExecutor deadlines;

    /**
     * 建立付款专用执行器，零容量时仅允许直接交接空闲工作线程。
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

    /**
     * 使用同一条 HTTP 请求返回本次付款结果，关闭异步时直接在调用线程执行业务。
     * @param payment 在扣款前检查发送许可的付款逻辑
     * @return 同步响应或交给 Spring MVC 恢复分派的异步响应
     */
    public Object execute(Function<BooleanSupplier, ResponseEntity<PaymentLedger.Progress>> payment) {
        if (!settings.enabled()) {
            return ConsumerDataSource.deliver(ConsumerDataSource.PAYMENT, () -> payment.apply(() -> true));
        }
        Task task = new Task(payment);
        try {
            task.queueTimer = deadlines.schedule(task::expireQueue, settings.queueTimeout().toNanos(),
                    TimeUnit.NANOSECONDS);
            workers.execute(task);
        } catch (RejectedExecutionException rejected) {
            task.reject(workers.isShutdown() ? "shutdown" : "full");
        }
        return task.response;
    }

    /** 一次付款的等待凭据。执行许可只可从排队转为准备一次，超时和渠道发起竞争同一次状态转换。 */
    private final class Task implements Runnable {
        /** 业务代码只在取得执行名额后调用。 */
        private final Function<BooleanSupplier, ResponseEntity<PaymentLedger.Progress>> payment;
        /** 先捕获入口追踪上下文，切回工作线程时恢复。 */
        private final Context trace = Context.current();
        /** 排队和整个 HTTP 等待共用的单调起点。 */
        private final long submitted = System.nanoTime();
        /** 负责仲裁排队取消、渠道调用和最后一次响应。 */
        private final AtomicReference<Phase> phase = new AtomicReference<>(Phase.WAITING);
        /** 由工作任务、超时或拒绝最先完成的 HTTP 结果。 */
        private final DeferredResult<ResponseEntity<?>> response = new DeferredResult<>(
                settings.responseTimeout().toMillis());
        /** 撤销排队时从计时队列移除过期操作。 */
        private ScheduledFuture<?> queueTimer;

        /**
         * 注册容器超时和断开通知，避免 HTTP 生命周期结束后才开始扣款。
         * @param payment 当前观众的付款操作
         */
        Task(Function<BooleanSupplier, ResponseEntity<PaymentLedger.Progress>> payment) {
            this.payment = payment;
            response.onTimeout(this::timeout);
            response.onError(error -> abandon());
            response.onCompletion(this::abandon);
        }

        /** 连接关闭时移除等待任务，已经取得发送许可的工作仍需按原单完成裁决。 */
        private void abandon() {
            if (phase.getAndSet(Phase.FINISHED) == Phase.WAITING) {
                workers.remove(this);
                queueTimer.cancel(false);
            }
        }

        /** 仅撤销仍在队列中的任务。 */
        private void expireQueue() {
            reject("queue_timeout");
        }

        /**
         * 原子拒绝未启动的请求。不改动历史支付事实，不把本次本地拒绝计入渠道熔断。
         * @param reason 队满、排队超时或执行器关闭
         */
        private void reject(String reason) {
            if (phase.compareAndSet(Phase.WAITING, Phase.FINISHED)) {
                workers.remove(this);
                if (queueTimer != null) {
                    queueTimer.cancel(false);
                }
                meters.counter("bethere.payment.executor.rejected", "reason", reason).increment();
                response.setResult(ResponseEntity.status(503).body(Map.of("code", "PAYMENT_BUSY")));
            }
        }

        /** 响应等待耗尽时只结束 HTTP 等待，先前已获发送许可的调用仍可持久确认和交接出票。 */
        private void timeout() {
            Phase old = phase.getAndSet(Phase.FINISHED);
            if (old == Phase.FINISHED) {
                return;
            }
            if (old == Phase.WAITING) {
                workers.remove(this);
                queueTimer.cancel(false);
            }
            meters.counter("bethere.payment.executor.response.timeout", "phase", old.name()).increment();
            response.setResult(ResponseEntity.status(504).body(Map.of("code", "PAYMENT_RESULT_UNKNOWN")));
        }

        /**
         * 在实际访问渠道前，要求本次请求仍在有效期内。
         * @return 此任务先于超时获得唯一发送权时为真
         */
        private boolean beginSend() {
            if (System.nanoTime() - submitted >= settings.responseTimeout().toNanos()) {
                timeout();
            }
            return phase.compareAndSet(Phase.PREPARING, Phase.SENDING);
        }

        /** 双重检查排队时限，恢复付款路由并在工作结束时归还追踪上下文。 */
        @Override
        public void run() {
            queueTimer.cancel(false);
            long waited = System.nanoTime() - submitted;
            if (workers.isShutdown()) {
                reject("shutdown");
                return;
            }
            if (waited >= settings.queueTimeout().toNanos()) {
                expireQueue();
                return;
            }
            if (!phase.compareAndSet(Phase.WAITING, Phase.PREPARING)) {
                return;
            }
            meters.timer("bethere.payment.executor.wait").record(waited, TimeUnit.NANOSECONDS);
            // 容器超时从异步分派开始计时。这里使用提交时刻，包含排队和进入异步模式之前的时间。
            ScheduledFuture<?> responseTimer = deadlines.schedule(this::timeout,
                    settings.responseTimeout().toNanos() - waited, TimeUnit.NANOSECONDS);
            try (var ignored = trace.makeCurrent()) {
                var answer = ConsumerDataSource.deliver(ConsumerDataSource.PAYMENT,
                        () -> payment.apply(this::beginSend));
                if (phase.getAndSet(Phase.FINISHED) != Phase.FINISHED) {
                    response.setResult(answer);
                }
            } catch (RuntimeException failure) {
                if (phase.getAndSet(Phase.FINISHED) != Phase.FINISHED) {
                    response.setErrorResult(failure);
                }
            } finally {
                responseTimer.cancel(false);
            }
        }
    }

    /** 拒绝新请求和排队任务，限时等待正在执行的付款。中断后通过平台已持久化的原号恢复。 */
    @PreDestroy
    public void shutdown() {
        workers.shutdown();
        for (Runnable queued : workers.getQueue().toArray(Runnable[]::new)) {
            ((Task) queued).reject("shutdown");
        }
        try {
            if (!workers.awaitTermination(settings.shutdownTimeout().toMillis(), TimeUnit.MILLISECONDS)) {
                workers.shutdownNow();
            }
        } catch (InterruptedException interrupted) {
            workers.shutdownNow();
            Thread.currentThread().interrupt();
        } finally {
            deadlines.shutdownNow();
        }
    }
}
