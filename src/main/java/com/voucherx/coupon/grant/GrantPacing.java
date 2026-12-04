package com.voucherx.coupon.grant;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import org.springframework.boot.actuate.endpoint.annotation.Endpoint;
import org.springframework.boot.actuate.endpoint.annotation.ReadOperation;
import org.springframework.boot.actuate.endpoint.annotation.WriteOperation;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import jakarta.annotation.PreDestroy;

/** 在隔离评测的指定时间窗内，为当前 JVM 的全部发券消费者统一分配事务前的通行时间。 */
@Component
@Profile("test")
@Endpoint(id = "grantpacing")
@ConditionalOnProperty(name = "voucherx.eval.grant-pacing", havingValue = "true")
final class GrantPacing {
    /** 独立于业务线程和采样任务的启停定时器，一轮 JVM 只接收一份计划。 */
    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor(
            Thread.ofPlatform().daemon().name("eval-grant-pacing").factory());
    /** 计划中每秒允许开始的交付数，零表示尚未安排。 */
    private int rate;
    /** 与发生器对齐的计划开始时刻，单位为 Unix 毫秒。 */
    private long startMs;
    /** 与发生器对齐的计划结束时刻，单位为 Unix 毫秒。 */
    private long endMs;
    /** JVM 实际启用时间，零表示尚未开始。 */
    private long enabledMs;
    /** JVM 实际解除时间，零表示尚未解除。 */
    private long releasedMs;
    /** 一个名额与下一个名额之间的纳秒数，零表示自由通行。 */
    private long spacing;
    /** 单调时钟上尚未分配的最近一个通行时刻。 */
    private long nextPermit;
    /** 实际在减速期间取得名额的消息交付次数，含重投。 */
    private long permits;

    /**
     * 绑定本轮发流时钟并预先安排两个切换点。重复提交相同计划只返回已有回执。
     * @param rate 全部消费线程合计每秒的交付名额
     * @param startMs 计划启用的 Unix 毫秒时间
     * @param endMs 计划解除的 Unix 毫秒时间
     * @return 当前计划及其执行状态
     * @throws IllegalArgumentException 速率非正、起点已过或终点没有晚于起点
     * @throws IllegalStateException 本轮已经安排了另一份计划
     */
    @WriteOperation
    public synchronized Receipt schedule(int rate, long startMs, long endMs) {
        if (this.rate != 0) {
            if (rate == this.rate && startMs == this.startMs && endMs == this.endMs) {
                return receipt();
            }
            throw new IllegalStateException("本轮已经安排发券减速");
        }
        long now = System.currentTimeMillis();
        if (rate <= 0 || startMs <= now || endMs <= startMs) {
            throw new IllegalArgumentException("发券减速需要正速率和未来的有效区间");
        }
        this.rate = rate;
        this.startMs = startMs;
        this.endMs = endMs;
        timer.schedule(this::enable, startMs - now, TimeUnit.MILLISECONDS);
        timer.schedule(this::release, endMs - now, TimeUnit.MILLISECONDS);
        return receipt();
    }

    /** 从一个立即可用的名额开始计时，预热阶段不累积可供突发使用的名额。 */
    private synchronized void enable() {
        if (timer.isShutdown()) {
            return;
        }
        enabledMs = System.currentTimeMillis();
        nextPermit = System.nanoTime();
        spacing = Math.ceilDiv(1_000_000_000L, rate);
    }

    /** 解除节流，唤醒所有已排队的消费者，允许它们立即按原有业务并发继续。 */
    private synchronized void release() {
        releasedMs = System.currentTimeMillis();
        spacing = 0;
        notifyAll();
    }

    /**
     * 在申请业务并发名额和 MySQL 连接之前等待属于本次交付的时刻。未用完的过去名额不结转。
     * @throws InterruptedException 消费线程在取得名额前被中断，调用方将消息留给 Broker 重投
     */
    synchronized void awaitPermit() throws InterruptedException {
        if (spacing == 0) {
            return;
        }
        long now = System.nanoTime();
        long wait = Math.max(0, nextPermit - now);
        long due = now + wait;
        nextPermit = due + spacing;
        while (spacing != 0 && wait > 0) {
            TimeUnit.NANOSECONDS.timedWait(this, wait);
            wait = due - System.nanoTime();
        }
        if (spacing != 0) {
            permits++;
        }
    }

    /**
     * 读取应用实际切换时间和已使用的名额，供归档和离线复算。
     * @return 计划、实际启停时刻和名额计数的同一份快照
     */
    @ReadOperation
    public synchronized Receipt receipt() {
        return new Receipt(rate, startMs, endMs, enabledMs, releasedMs, permits);
    }

    /** 销毁评测上下文时撤销定时任务并放行仍在等待的线程。 */
    @PreDestroy
    synchronized void close() {
        timer.shutdownNow();
        spacing = 0;
        notifyAll();
    }

    /**
     * 单轮发券减速的应用回执。
     * @param rate 计划每秒交付名额
     * @param startMs 计划起点
     * @param endMs 计划终点
     * @param enabledMs 真实启用时刻
     * @param releasedMs 真实解除时刻
     * @param permits 限速期间取得的交付名额数
     */
    record Receipt(int rate, long startMs, long endMs, long enabledMs, long releasedMs, long permits) {
    }
}
