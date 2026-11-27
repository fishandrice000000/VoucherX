package com.voucherx.observation;

import java.util.concurrent.atomic.LongAdder;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import com.voucherx.claim.ClaimRegistrationService.Registered;
import com.voucherx.coupon.grant.CouponGrantResult.Failed;
import com.voucherx.coupon.grant.CouponGrantResult.Granted;
import com.voucherx.coupon.grant.CouponGrantResult.Terminal;

/**
 * 记录当前应用进程确认的受理与发券事实，并以申请号关联原号查回与提交确认事件。
 */
@Component
public final class ClaimProcessingMetrics {

    /** 记录该进程观察到的已提交结果。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(ClaimProcessingMetrics.class);

    /** 当前进程确认首次受理的次数。 */
    private final LongAdder firstAcceptances = new LongAdder();

    /** 当前进程查回受理或永久关闭记录的次数。 */
    private final LongAdder acceptanceReplays = new LongAdder();

    /** 当前进程确认首次写入发券终态的次数。 */
    private final LongAdder firstCompletions = new LongAdder();

    /** 首次完成中实际产生一张新用户券的次数。 */
    private final LongAdder firstGrants = new LongAdder();

    /** 当前进程查回已经提交的发券终态的次数。 */
    private final LongAdder grantReplays = new LongAdder();

    /**
     * 创建进程内的受理与发券观察计数。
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
     * 记录一次已确认的发券终态，将首次写入、实际发券和重放分开计量。
     *
     * @param terminal 本次已提交或读回的发券终态
     */
    public void recordGrant(Terminal terminal) {
        boolean granted = terminal instanceof Granted;
        if (terminal.firstCompletion()) {
            firstCompletions.increment();
            if (granted) {
                firstGrants.increment();
            }
        } else {
            grantReplays.increment();
        }
        var event = LOGGER.atInfo().addKeyValue("claim_request_id", terminal.reservation().requestId())
                .addKeyValue("first_completion", terminal.firstCompletion()).addKeyValue("granted", granted);
        switch (terminal) {
            case Granted success -> event.addKeyValue("coupon_id", success.couponId());
            case Failed failure -> event.addKeyValue("failure_reason", failure.reason());
        }
        event.log("已核实发券终态");
    }

    /**
     * 读取当前进程累计的受理及发券计数，运行中的并发调用可继续更新这些计数。
     *
     * @return 当前进程的受理、发券和两类重放计数
     */
    public Totals totals() {
        return new Totals(firstAcceptances.sum(), acceptanceReplays.sum(), firstCompletions.sum(), firstGrants.sum(),
                grantReplays.sum());
    }

    /**
     * 当前应用进程已记录的受理和发券次数。
     *
     * @param firstAcceptances 首次受理确认次数
     * @param acceptanceReplays 按原号查回受理事实次数
     * @param firstCompletions 首次确认写入发券终态次数
     * @param firstGrants 首次确认成功发出新用户券的次数
     * @param grantReplays 查回已有发券终态次数
     */
    public record Totals(long firstAcceptances, long acceptanceReplays, long firstCompletions, long firstGrants,
            long grantReplays) {
    }
}
