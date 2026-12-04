package com.voucherx.common;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedTransferQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/** 按入队顺序在单个后台线程统计连接事件，读回执和设置时间原点也经过同一个队列。 */
final class PoolLeaseRecorder implements AutoCloseable {
    /** 同时容纳的业务事件数。达到上限时等待空位，以免丢失事件或持续占用内存。 */
    private final Semaphore slots = new Semaphore(4096);
    /** 一个线程依次处理事件。多个 JDBC 调用方可以同时向队列末尾写入。 */
    private final ExecutorService worker = new ThreadPoolExecutor(1, 1, 0, TimeUnit.SECONDS,
            new LinkedTransferQueue<>(), Thread.ofPlatform().daemon().name("pool-lease-recorder").factory());
    /** 后台汇总中遇到的首个异常，在读取回执时向评测端报告。 */
    private RuntimeException failure;
    /** 业务线程提交事件时发现队列已满的次数，只由汇总线程累加。 */
    private long capacityWaits;

    /** 创建当前评测实例的事件队列，首次写入或读取时启动汇总线程。 */
    PoolLeaseRecorder() {
    }

    /**
     * 将带有调用现场读数的事件交给后台处理。容器销毁后停止接收新事件。
     * @param event 只在汇总线程中执行的统计更新
     */
    void record(Runnable event) {
        boolean full = !slots.tryAcquire();
        if (full) {
            slots.acquireUninterruptibly();
        }
        try {
            worker.execute(() -> {
                try {
                    if (full) {
                        capacityWaits++;
                    }
                    event.run();
                } catch (RuntimeException problem) {
                    if (failure == null) {
                        failure = problem;
                    }
                } finally {
                    slots.release();
                }
            });
        } catch (RejectedExecutionException stopped) {
            slots.release();
            if (!worker.isShutdown()) {
                throw stopped;
            }
        }
    }

    /**
     * 排在此前已登记的事件之后读取或设置统计状态，等待结果并传回原始异常。
     * @param <T> 操作的返回类型
     * @param action 在统计线程读取或设置状态的操作
     * @return 操作产生的结果
     * @throws IllegalStateException 此前的事件汇总失败
     */
    <T> T afterEvents(Supplier<T> action) {
        try {
            return CompletableFuture.supplyAsync(() -> {
                if (failure != null) {
                    throw new IllegalStateException("连接统计事件汇总失败", failure);
                }
                return action.get();
            }, worker).join();
        } catch (CompletionException failed) {
            if (failed.getCause() instanceof RuntimeException problem) {
                throw problem;
            }
            throw failed;
        }
    }

    /**
     * 由汇总线程读取已结算的队列满次数，用于检查观测本身引入的等待。
     * @return 业务线程遇到容量上限的次数
     */
    long capacityWaits() {
        return capacityWaits;
    }

    /** 停止接收新事件，等待已经接收的统计和快照全部处理完毕。 */
    @Override
    public void close() {
        worker.close();
    }
}
