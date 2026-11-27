package com.voucherx.observation;

import java.util.concurrent.atomic.LongAdder;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import com.voucherx.claim.ClaimRegistrationService.Registered;

/**
 * 记录当前应用进程确认的受理事实，并以申请号关联原号查回与提交确认事件。
 */
@Component
public final class ClaimProcessingMetrics {

    /** 记录该进程观察到的已提交结果。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(ClaimProcessingMetrics.class);

    /** 当前进程确认首次受理的次数。 */
    private final LongAdder firstAcceptances = new LongAdder();

    /** 当前进程查回受理或永久关闭记录的次数。 */
    private final LongAdder acceptanceReplays = new LongAdder();

    /**
     * 创建进程内的受理观察计数。
     */
    public ClaimProcessingMetrics() {
    }

    /**
     * 在事务结束后记录首次受理确认或原号查回。
     *
     * @param accepted 已确认提交或查回的申请事实
     */
    public void recordAcceptance(Registered accepted) {
        if (accepted.firstAcceptance()) {
            firstAcceptances.increment();
        } else {
            acceptanceReplays.increment();
        }
        LOGGER.atInfo().addKeyValue("claim_request_id", accepted.claim().requestId())
                .addKeyValue("first_acceptance", accepted.firstAcceptance())
                .addKeyValue("status", accepted.claim().status()).log("已核实抢券受理");
    }

    /**
     * 读取当前进程累计的受理计数，运行中的并发调用可继续更新这些计数。
     *
     * @return 当前进程确认的首次受理和原号查回次数
     */
    public Totals totals() {
        return new Totals(firstAcceptances.sum(), acceptanceReplays.sum());
    }

    /**
     * 当前应用进程已记录的受理次数。
     *
     * @param firstAcceptances 首次受理确认次数
     * @param acceptanceReplays 按原号查回受理事实次数
     */
    public record Totals(long firstAcceptances, long acceptanceReplays) {
    }
}
