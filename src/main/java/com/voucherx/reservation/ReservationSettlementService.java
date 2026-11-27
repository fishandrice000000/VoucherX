package com.voucherx.reservation;

import com.voucherx.claim.ClaimRequest;
import com.voucherx.common.ResultUnavailableException;
import com.voucherx.coupon.grant.CouponGrantResult;

/**
 * 把主库事实转换成对原占用的幂等操作。消费者和巡检共用相同的归属校验与结清规则。
 */
public interface ReservationSettlementService {

    /**
     * 消费者传入已确认的发券终态，按原因清理原版、返还或暂停核查。未知结果可由原版巡检再做。
     *
     * @param terminal 已提交或按原号查回的发券成功或业务失败
     * @throws ResultUnavailableException Redis 处理或活动核查交接未能确认，主库终态仍已生效
     */
    void settle(CouponGrantResult.Terminal terminal) throws ResultUnavailableException;

    /**
     * 巡检核对原占用与主库记录的全部归属。关闭则返还，发券终态按原因处理，待处理则保留，归属不符保留差异并交活动核查。
     *
     * @param inspected 从 Redis 到期目录取得的原占用
     * @param confirmed 从主库重新读到的同号事实
     * @throws ResultUnavailableException 未能确认本次结清或核查交接结果
     */
    void settle(ClaimReservation inspected, ClaimRequest confirmed) throws ResultUnavailableException;
}
