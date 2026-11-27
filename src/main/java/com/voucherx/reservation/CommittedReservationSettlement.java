package com.voucherx.reservation;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import com.voucherx.activity.ActivityEntryService;
import com.voucherx.activity.ActivityVersion;
import com.voucherx.claim.ClaimFailureReason;
import com.voucherx.claim.ClaimRequest;
import com.voucherx.common.ResultUnavailableException;
import com.voucherx.coupon.grant.CouponGrantResult;
import com.voucherx.reservation.RedisReservationStore.Settlement;

/** 根据原号已提交的业务事实处理 Redis 原版占用或交给活动入口暂停。 */
@Service
final class CommittedReservationSettlement implements ReservationSettlementService {
    /** 记录归属与主库不符的差异。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(CommittedReservationSettlement.class);
    /** 执行各类幂等结清。 */
    private final RedisReservationStore reservations;
    /** 负责按主库售罄证据停止同版放号。 */
    private final ActivityEntryService entries;

    /**
     * 装配原归属结清及活动暂停入口。
     * @param reservations Redis 占用维护
     * @param entries 活动入口状态管理
     */
    CommittedReservationSettlement(RedisReservationStore reservations, ActivityEntryService entries) {
        this.reservations = reservations;
        this.entries = entries;
    }

    /**
     * 消费者在确认发券终态后结清其原占用。
     * @param terminal 主库已确认的原号终态
     * @throws ResultUnavailableException 尚未能核实结清或暂停
     */
    @Override
    public void settle(CouponGrantResult.Terminal terminal) throws ResultUnavailableException {
        Settlement action = terminal instanceof CouponGrantResult.Failed failed
                ? action(failed.reason())
                : Settlement.GRANTED;
        apply(terminal.reservation(), action);
    }

    /**
     * 按已读主库结果处理从 Redis 找到的原占用。
     * @param inspected 巡检原占用
     * @param confirmed 主库当前已确认记录
     * @throws ResultUnavailableException 归属不一致或结清没有确认
     */
    @Override
    public void settle(ClaimReservation inspected, ClaimRequest confirmed) throws ResultUnavailableException {
        if (!inspected.equals(confirmed.reservation())) {
            LOGGER.atWarn().addKeyValue("reservation", inspected).log("已保留与主库结果不符的 Redis 原占用");
            throw new ResultUnavailableException(new IllegalStateException("结清归属不匹配"));
        }
        switch (confirmed.status()) {
            case SUCCEEDED -> apply(inspected, Settlement.GRANTED);
            case FAILED -> apply(inspected, action(confirmed.failureReason()));
            case CLOSED -> apply(inspected, Settlement.CLOSED);
            case PENDING -> {
                // 待处理继续保留原名额，并由主库补发任务负责发券。
            }
        }
    }

    /**
     * 把主库失败原因转换为 Redis 原版动作。
     * @param reason 已确认失败原因
     * @return 结清动作
     */
    private Settlement action(ClaimFailureReason reason) {
        return switch (reason) {
            case ALREADY_CLAIMED -> Settlement.ALREADY_CLAIMED;
            case USE_WINDOW_ENDED -> Settlement.USE_WINDOW_ENDED;
            case SOLD_OUT -> Settlement.SOLD_OUT;
        };
    }

    /**
     * 售罄时暂停原版并保留差异，其余终态幂等更新原占用。
     * @param reservation 已核实的完整归属
     * @param action 对应终态的动作
     * @throws ResultUnavailableException 无法确认下游维护
     */
    private void apply(ClaimReservation reservation, Settlement action) throws ResultUnavailableException {
        if (action == Settlement.SOLD_OUT) {
            entries.pauseForInspection(new ActivityVersion(reservation.activityId(), reservation.reservationVersion()));
        } else {
            reservations.settleIfHeld(reservation, action);
        }
    }
}
