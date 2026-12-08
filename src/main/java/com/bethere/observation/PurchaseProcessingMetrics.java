package com.bethere.observation;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.UUID;
import java.util.concurrent.atomic.LongAdder;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import com.bethere.purchase.PurchaseRegistrationService.Registered;
import com.bethere.order.lock.OrderLockResult.Failed;
import com.bethere.order.lock.OrderLockResult.Locked;
import com.bethere.order.lock.OrderLockResult.Terminal;

/**
 * 记录当前应用进程确认的受理与锁票事实，并以申请号关联原号查回与提交确认事件。
 */
@Component
public final class PurchaseProcessingMetrics {

    /** 记录该进程观察到的已提交结果。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(PurchaseProcessingMetrics.class);

    /** 当前进程确认首次受理的次数。 */
    private final LongAdder firstAcceptances = new LongAdder();

    /** 当前进程查回受理或永久关闭记录的次数。 */
    private final LongAdder acceptanceReplays = new LongAdder();

    /** 当前进程确认首次写入锁票终态的次数。 */
    private final LongAdder firstCompletions = new LongAdder();

    /** 首次完成中实际产生一笔待支付订单的次数。 */
    private final LongAdder firstLocks = new LongAdder();

    /** 当前进程查回已经提交的锁票终态的次数。 */
    private final LongAdder lockReplays = new LongAdder();

    /** 本进程按原号关联的最大待配对数。 */
    private static final int PAIR_LIMIT = 10_000;
    /** 同一进程的首次受理确认时刻，跨重启由日志核实。 */
    private final LinkedHashMap<UUID, Instant> pendingConfirmations = new LinkedHashMap<>();
    /** 提供已经确认提交时的 UTC 时刻。 */
    private final Clock clock;
    /** 对外采集的业务计数和计时。 */
    private final PurchasePipelineMetrics metrics;

    /**
     * 创建进程内的受理与锁票观察计数。
     * @param clock 记录两端确认时所用的时钟
     * @param metrics 采集用指标注册入口
     */
    public PurchaseProcessingMetrics(Clock clock, PurchasePipelineMetrics metrics) {
        this.clock = clock;
        this.metrics = metrics;
    }

    /**
     * 在事务结束后记录首次受理确认或原号查回。
     *
     * @param accepted 已确认提交或查回的申请事实
     * @param arrivedAt 本次调用的入口到达时刻
     */
    public void recordAcceptance(Registered accepted, Instant arrivedAt) {
        Instant confirmedAt = clock.instant();
        UUID requestId = accepted.purchase().requestId();
        var event = LOGGER.atInfo().addKeyValue("event", "purchase_acceptance_confirmed")
                .addKeyValue("purchase_request_id", requestId).addKeyValue("confirmed_at", confirmedAt)
                .addKeyValue("first_acceptance", accepted.firstAcceptance())
                .addKeyValue("status", accepted.purchase().status());
        if (accepted.firstAcceptance()) {
            firstAcceptances.increment();
            rememberConfirmation(requestId, confirmedAt);
            metrics.recordPurchase(TicketMetrics.PurchaseEvent.FIRST_ACCEPTANCE);
            Duration elapsed = Duration.between(arrivedAt, confirmedAt);
            if (!elapsed.isNegative()) {
                event.addKeyValue("acceptance_elapsed_nanos", elapsed.toNanos());
                metrics.recordAcceptance(elapsed);
            }
        } else {
            acceptanceReplays.increment();
        }
        event.log("已核实购票受理");
    }

    /**
     * 保存首次受理确认给本进程的锁票终态配对。
     * @param requestId 客户端原号
     * @param confirmedAt 首次提交确认时刻
     */
    private void rememberConfirmation(UUID requestId, Instant confirmedAt) {
        synchronized (pendingConfirmations) {
            pendingConfirmations.put(requestId, confirmedAt);
            if (pendingConfirmations.size() > PAIR_LIMIT) {
                pendingConfirmations.pollFirstEntry();
            }
        }
    }

    /**
     * 取走已结束申请的受理时刻，并用两端确认计算耗时。
     * @param requestId 客户端原号
     * @param confirmedAt 锁票终态确认时刻
     * @return 两端齐全且时间可比较时的时长，否则为空
     */
    private Duration consumeConfirmation(UUID requestId, Instant confirmedAt) {
        Instant accepted;
        synchronized (pendingConfirmations) {
            accepted = pendingConfirmations.remove(requestId);
        }
        return accepted == null || accepted.isAfter(confirmedAt) ? null : Duration.between(accepted, confirmedAt);
    }

    /**
     * 记录一次已确认的锁票终态，将首次写入、实际锁票和重放分开计量。
     *
     * @param terminal 本次已提交或读回的锁票终态
     */
    public void recordLock(Terminal terminal) {
        Instant confirmedAt = clock.instant();
        UUID requestId = terminal.reservation().requestId();
        boolean locked = terminal instanceof Locked;
        if (terminal.firstCompletion()) {
            Duration elapsed = consumeConfirmation(requestId, confirmedAt);
            firstCompletions.increment();
            metrics.recordLock(locked, elapsed);
            if (locked) {
                firstLocks.increment();
            }
        } else {
            lockReplays.increment();
        }
        var event = LOGGER.atInfo().addKeyValue("event", "purchase_terminal_confirmed")
                .addKeyValue("purchase_request_id", requestId).addKeyValue("confirmed_at", confirmedAt)
                .addKeyValue("first_completion", terminal.firstCompletion()).addKeyValue("locked", locked);
        switch (terminal) {
            case Locked success -> event.addKeyValue("order_id", success.orderId());
            case Failed failure -> event.addKeyValue("failure_reason", failure.reason());
        }
        event.log("已核实锁票终态");
    }

    /**
     * 读取当前进程累计的受理及锁票计数，运行中的并发调用可继续更新这些计数。
     *
     * @return 当前进程的受理、锁票和两类重放计数
     */
    public Totals totals() {
        return new Totals(firstAcceptances.sum(), acceptanceReplays.sum(), firstCompletions.sum(), firstLocks.sum(),
                lockReplays.sum());
    }

    /**
     * 当前应用进程已记录的受理和锁票次数。
     *
     * @param firstAcceptances 首次受理确认次数
     * @param acceptanceReplays 按原号查回受理事实次数
     * @param firstCompletions 首次确认写入锁票终态次数
     * @param firstLocks 首次确认成功建成待支付订单的次数
     * @param lockReplays 查回已有锁票终态次数
     */
    public record Totals(long firstAcceptances, long acceptanceReplays, long firstCompletions, long firstLocks,
            long lockReplays) {
    }
}
