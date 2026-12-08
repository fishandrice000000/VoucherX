package com.bethere.payment;

import java.util.function.LongSupplier;

/** 在同一实例上限制主动查单与关单的总速率和同时在途数，按单调时钟补充令牌。 */
final class ReconcileBudget {
    /** 两种调用共同使用的配置。 */
    private final PaymentSettings.Reconcile settings;
    /** 计算真实经过时间的纳秒时钟。 */
    private final LongSupplier clock;
    /** 上次补充时刻。 */
    private long last;
    /** 留存的突发额度。 */
    private double tokens;
    /** 当前已发起的调用数。 */
    private int active;

    /** 启动时令牌桶为满。
     * @param settings 总速率与并发
     * @param clock 单调时钟
     */
    ReconcileBudget(PaymentSettings.Reconcile settings, LongSupplier clock) {
        this.settings = settings;
        this.clock = clock;
        last = clock.getAsLong();
        tokens = settings.burstCapacity();
    }

    /** 获得一笔调用许可。
     * @return 两个额度同时满足时为真
     */
    synchronized boolean acquire() {
        long now = clock.getAsLong();
        tokens = Math.min(settings.burstCapacity(), tokens + (now - last) / 1_000_000_000d * settings.ratePerSecond());
        last = now;
        if (active >= settings.concurrency() || tokens < 1) {
            return false;
        }
        ++active;
        --tokens;
        return true;
    }

    /**
     * 在领取速率和并发许可的同一临界区冻结时刻、在途数和本次拒绝原因。
     * @return 本次领取实际观察值，未获许可时也保留当前并发数
     */
    synchronized Decision measuredAcquire() {
        boolean granted = acquire();
        String reason = granted ? "granted" : active >= settings.concurrency() ? "concurrency" : "token";
        return new Decision(granted, last, active, reason);
    }

    /**
     * 查关共享预算的一次真实裁决。
     * @param granted 是否成功预留额度
     * @param monoNs 执行令牌补充和裁决的单调时刻
     * @param active 裁决后仍占用的在途名额
     * @param reason 成功、并发耗尽或令牌耗尽
     */
    record Decision(boolean granted, long monoNs, int active, String reason) {
    }

    /** 结束一笔调用，若实际未发出则退回令牌。
     * @param sent 是否已发出一次 HTTP
     */
    synchronized void release(boolean sent) {
        --active;
        if (!sent) {
            tokens = Math.min(tokens + 1, settings.burstCapacity());
        }
    }
}
