package com.bethere.purchase;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Function;
import com.bethere.purchase.PurchaseRegistrationService.Acceptance;
import com.bethere.purchase.PurchaseRegistrationService.Problem;
import com.bethere.reservation.PurchaseReservation;
import io.opentelemetry.api.GlobalOpenTelemetry;

/** 有界的受理队列。调度和出队共用一把短锁，执行事务和等待结果时均不持锁。 */
final class RegistrationQueue implements AutoCloseable {
    /**
     * 保存原始登记凭据，排队不会刷新售票资格或预占时间。
     * @param command 已认证的购票命令
     * @param reservation 可信原预占
     * @param redisServerId 预占时的实例基线
     * @param queuedNs 提交给队列前的单调时刻
     */
    record Item(SubmitPurchaseCommand command, PurchaseReservation reservation, String redisServerId, long queuedNs) {
    }

    /**
     * 每次调用单独等待，即使原号相同也要分别返回首建或重放。
     * @param item 本次申请
     * @param reply 事务退出后填写的本次结果
     */
    private record Pending(Item item, CompletableFuture<Acceptance> reply) {
    }

    /** 并行度、批大小和排队上限。 */
    private final RegistrationSettings settings;
    /** 按入参次序返回逐笔提交结果的主库操作。 */
    private final Function<List<Item>, List<Acceptance>> writer;
    /** 只保存未被写线程取走的请求。 */
    private final ArrayDeque<Pending> queue = new ArrayDeque<>();
    /** 最多只安排 workers 个排空任务，业务申请统一在有界队列等待。 */
    private final ExecutorService executor;
    /** 受本对象监视器保护的排空任务数，包含已调度尚未开始的任务。 */
    private int running;

    /**
     * 使用独立写线程，避免请求线程在等候前一批时占用数据库连接。
     * @param settings 启动时绑定的预算
     * @param writer 实际登记一批申请的事务服务
     */
    RegistrationQueue(RegistrationSettings settings, Function<List<Item>, List<Acceptance>> writer) {
        this.settings = settings;
        this.writer = writer;
        executor = Executors.newFixedThreadPool(settings.workers(),
                Thread.ofPlatform().daemon().name("purchase-registration-", 1).factory());
    }

    /**
     * 队满或停机后不接收新工作。领取任务时不用等待凑满一批。
     * @param item 本次预占的原始凭据
     * @return 只在主库结果明确或发生异常后完成的回执，未入队时立即返回不可用
     */
    synchronized CompletableFuture<Acceptance> submit(Item item) {
        if (executor.isShutdown() || queue.size() >= settings.queueCapacity()) {
            return CompletableFuture.completedFuture(Problem.UNAVAILABLE);
        }
        var reply = new CompletableFuture<Acceptance>();
        queue.addLast(new Pending(item, reply));
        if (running < settings.workers()) {
            running++;
            executor.execute(this::drain);
        }
        return reply;
    }

    /** 一批失败只影响该批等待者，后续积压仍有写线程接手。 */
    private void drain() {
        while (true) {
            List<Pending> batch;
            synchronized (this) {
                if (queue.isEmpty()) {
                    running--;
                    return;
                }
                int size = Math.min(queue.size(), settings.maxBatchSize());
                batch = new ArrayList<>(size);
                for (int i = 0; i < size; i++) {
                    batch.add(queue.removeFirst());
                }
            }
            try {
                var replies = writeBatch(batch.stream().map(Pending::item).toList());
                if (replies.size() != batch.size()) {
                    throw new IllegalStateException("登记结果数量与申请数量不同");
                }
                for (int i = 0; i < batch.size(); i++) {
                    batch.get(i).reply().complete(replies.get(i));
                }
            } catch (RuntimeException failure) {
                batch.forEach(entry -> entry.reply().completeExceptionally(failure));
            }
        }
    }

    /**
     * 单个排空任务可能连续处理不同用户的多批申请。每批建立独立追踪，避免所有 SQL 挂在唤醒线程的首笔 HTTP 下。
     * @param items 本次出队的申请
     * @return 写入结束后按原次序给出的结果
     */
    private List<Acceptance> writeBatch(List<Item> items) {
        var span = GlobalOpenTelemetry.getTracer("bethere.purchase").spanBuilder("purchase.register.batch")
                .setNoParent().setAttribute("batch.size", items.size()).startSpan();
        try (var ignored = span.makeCurrent()) {
            return writer.apply(items);
        } finally {
            span.end();
        }
    }

    /** 先停止入队，再在监视器外等候已接收的全部申请退出事务。 */
    @Override
    public void close() {
        synchronized (this) {
            executor.shutdown();
        }
        executor.close();
    }
}
