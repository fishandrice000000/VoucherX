package com.voucherx.admission;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Optional;
import java.util.function.LongSupplier;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 按最近调用结果开放或暂停一种依赖。以单调时钟计算窗口和冷却时间。
 */
public final class DependencyCircuitBreaker implements CircuitBreaker {
    /** 记录每个依赖实例在锁内发生的阶段切换。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(DependencyCircuitBreaker.class);

    /**
     * 一次完成的调用及结果。
     * @param time 完成时的单调时刻
     * @param success 实际调用是否成功
     */
    private record Sample(long time, boolean success) {
    }

    /** 正常阶段窗口内实际完成的调用。 */
    private final Deque<Sample> samples = new ArrayDeque<>();
    /** 样本窗口的纳秒数。 */
    private final long window;
    /** 暂停等待的纳秒数。 */
    private final long cooldown;
    /** 开始判断故障比例的最小样本数。 */
    private final int minimum;
    /** 触发暂停的失败百分比。 */
    private final int failurePercent;
    /** 一轮半开试探数，全部成功后恢复。 */
    private final int probes;
    /** 当前窗口内的失败样本数。 */
    private long failures;
    /** 当前放行阶段。 */
    private State state = State.CLOSED;
    /** 供窗口和冷却计算使用的单调时钟。 */
    private final LongSupplier clock;
    /** 当前阶段轮次。 */
    private long round;
    /** 转为暂停时的单调时间。 */
    private long openedAt;
    /** 本轮已经分配且仍在用或已完成的试探数。 */
    private int issued;
    /** 本轮已成功试探数。 */
    private int succeeded;

    /**
     * 创建一个独立依赖熔断器。
     * @param window 滚动采样时长
     * @param cooldown 常规调用暂停时长
     * @param minimum 最少调用样本
     * @param failurePercent 触发熔断的失败百分比
     * @param probes 半开试探数
     * @throws IllegalArgumentException 窗口、冷却或计数取值无效
     */
    public DependencyCircuitBreaker(Duration window, Duration cooldown, int minimum, int failurePercent, int probes) {
        this(window, cooldown, minimum, failurePercent, probes, System::nanoTime);
    }

    /**
     * 使用指定的单调时钟执行相同的采样和试探规则。
     * @param window 滚动采样时长
     * @param cooldown 常规调用暂停时长
     * @param minimum 最少调用样本
     * @param failurePercent 触发暂停的失败百分比
     * @param probes 半开试探数
     * @param clock 提供单调纳秒数
     * @throws IllegalArgumentException 窗口、冷却或计数取值无效
     */
    DependencyCircuitBreaker(Duration window, Duration cooldown, int minimum, int failurePercent, int probes,
            LongSupplier clock) {
        if (!window.isPositive() || !cooldown.isPositive() || minimum < 1
                || failurePercent < 1 || failurePercent > 100 || probes < 1) {
            throw new IllegalArgumentException("无效的依赖熔断配置");
        }
        this.window = window.toNanos();
        this.cooldown = cooldown.toNanos();
        this.minimum = minimum;
        this.failurePercent = failurePercent;
        this.probes = probes;
        this.clock = clock;
    }

    /**
     * 取得当前轮次的一次调用许可；冷却未结束或试探已发完时返回空。
     * @return 可用于实际调用的许可
     */
    @Override
    public synchronized Optional<Permit> tryAcquire() {
        long now = clock.getAsLong();
        if (state == State.OPEN && now - openedAt >= cooldown) {
            transition(State.HALF_OPEN, now);
        }
        if (state == State.OPEN || (state == State.HALF_OPEN && issued == probes)) {
            return Optional.empty();
        }
        if (state == State.HALF_OPEN) {
            issued++;
        }
        return Optional.of(new CallPermit(state, round));
    }

    /**
     * 读取当前阶段，冷却后的首次调用负责开始试探轮次。
     * @return 当前熔断状态
     */
    @Override
    public synchronized State state() {
        return state;
    }

    /**
     * 记录本轮实际调用并判断是否转换阶段。
     * @param successful 当前依赖结果
     */
    private void record(boolean successful) {
        long now = clock.getAsLong();
        if (state == State.HALF_OPEN) {
            if (!successful) {
                transition(State.OPEN, now);
            } else if (++succeeded == probes) {
                transition(State.CLOSED, now);
            }
            return;
        }
        while (!samples.isEmpty() && now - samples.getFirst().time() >= window) {
            if (!samples.removeFirst().success()) {
                failures--;
            }
        }
        samples.addLast(new Sample(now, successful));
        if (!successful) {
            failures++;
        }
        if (samples.size() >= minimum && failures * 100 >= (long) samples.size() * failurePercent) {
            transition(State.OPEN, now);
        }
    }

    /**
     * 结束当前轮次，初始化目标阶段的统计。
     * @param next 目标阶段
     * @param now 当前单调时刻
     */
    private void transition(State next, long now) {
        LOGGER.atDebug().addKeyValue("event", "dependency_transition")
                .addKeyValue("breaker_id", System.identityHashCode(this)).addKeyValue("from", state)
                .addKeyValue("to", next).addKeyValue("round", round + 1)
                .addKeyValue("samples", samples.size()).addKeyValue("failures", failures)
                .addKeyValue("mono_ns", now).log("依赖熔断阶段切换");
        state = next;
        round++;
        issued = 0;
        succeeded = 0;
        samples.clear();
        failures = 0;
        if (next == State.OPEN) {
            openedAt = now;
        }
    }

    /** 绑定依赖操作阶段和轮次的单次许可。 */
    private final class CallPermit implements Permit {
        /** 发放时的阶段。 */
        private final State phase;
        /** 发放时的轮次。 */
        private final long acquiredRound;
        /** 是否已报告结果或归还。 */
        private boolean finished;

        /**
         * 保存发放时的信息。
         * @param phase 依赖阶段
         * @param acquiredRound 放行轮次
         */
        private CallPermit(State phase, long acquiredRound) {
            this.phase = phase;
            this.acquiredRound = acquiredRound;
        }

        /**
         * 读取发放时的真实阶段。
         * @return 放行阶段
         */
        @Override
        public State phaseAtAcquisition() {
            return phase;
        }

        /**
         * 结束许可，仅同轮结果影响本轮恢复。
         * @param dependencyResponded 依赖是否正常答复
         */
        @Override
        public void complete(boolean dependencyResponded) {
            synchronized (DependencyCircuitBreaker.this) {
                if (!finished && acquiredRound == round) {
                    record(dependencyResponded);
                }
                finished = true;
            }
        }

        /** 归还本轮未消费的试探许可。 */
        @Override
        public void close() {
            synchronized (DependencyCircuitBreaker.this) {
                if (!finished && acquiredRound == round && phase == State.HALF_OPEN) {
                    issued--;
                }
                finished = true;
            }
        }
    }
}
