package com.voucherx.observation;

import java.time.Duration;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.LongAdder;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import com.voucherx.admission.CircuitBreaker;
import com.voucherx.observation.VoucherMetrics.CallOutcome;
import com.voucherx.observation.VoucherMetrics.ClaimEvent;
import com.voucherx.observation.VoucherMetrics.Operation;

/** 按有限的操作、阶段和结果统计第三批调用，单独记录熔断切换。 */
@Component
public final class ClaimPipelineMetrics {
    /** 记录状态切换的诊断日志。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(ClaimPipelineMetrics.class);
    /** 各操作上一次记录的阶段。 */
    private final ConcurrentMap<Operation, CircuitBreaker.State> states = new ConcurrentHashMap<>();
    /** 各依赖实际调用的次数。 */
    private final ConcurrentMap<Call, LongAdder> calls = new ConcurrentHashMap<>();
    /** 各依赖实际调用的累计时长。 */
    private final ConcurrentMap<Call, LongAdder> elapsedNanos = new ConcurrentHashMap<>();
    /** 在 Java 本地因熔断停止的依赖调用数。 */
    private final ConcurrentMap<Operation, LongAdder> rejected = new ConcurrentHashMap<>();
    /** HTTP 编排的入口事件数。 */
    private final ConcurrentMap<ClaimEvent, LongAdder> events = new ConcurrentHashMap<>();

    /** 初始化进程内指标。 */
    public ClaimPipelineMetrics() {
    }

    /**
     * 记录一次真实调用的次数和耗时。
     * @param operation 本次依赖
     * @param phase 取得许可时的阶段
     * @param outcome 已知调用结果
     * @param elapsed 调用耗时
     */
    public void recordCall(Operation operation, CircuitBreaker.State phase, CallOutcome outcome, Duration elapsed) {
        Call key = new Call(operation, phase, outcome);
        calls.computeIfAbsent(key, ignored -> new LongAdder()).increment();
        elapsedNanos.computeIfAbsent(key, ignored -> new LongAdder()).add(elapsed.toNanos());
    }

    /**
     * 单独计数 Java 本地没有取得许可的调用。
     * @param operation 本次被拒的操作
     */
    public void recordBreakerRejection(Operation operation) {
        rejected.computeIfAbsent(operation, ignored -> new LongAdder()).increment();
    }

    /**
     * 记录实际阶段变化。
     * @param operation 变更的操作
     * @param state 当前阶段
     */
    public void recordBreakerState(Operation operation, CircuitBreaker.State state) {
        if (states.put(operation, state) != state) {
            LOGGER.atInfo().addKeyValue("operation", operation).addKeyValue("breaker_state", state)
                    .log("依赖熔断状态变化");
        }
    }

    /**
     * 记录一个入口事件。
     * @param event 入口观察到的结果类型
     */
    public void recordClaim(ClaimEvent event) {
        events.computeIfAbsent(event, ignored -> new LongAdder()).increment();
    }

    /**
     * 一组实际调用的统计维度。
     * @param operation 依赖操作
     * @param phase 放行阶段
     * @param outcome 依赖答复
     */
    private record Call(Operation operation, CircuitBreaker.State phase, CallOutcome outcome) {
    }
}
