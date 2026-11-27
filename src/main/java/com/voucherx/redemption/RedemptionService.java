package com.voucherx.redemption;

import com.voucherx.common.ResultUnavailableException;
import java.util.Optional;

/**
 * 商家提交核销和按原号查回的业务入口，两种操作均使用核销专用池连接同一主库。
 */
public interface RedemptionService {

    /**
     * 先查商家与原号，再核对券的发券商家、已用事实和用券窗口。插入成功记录并确认提交后才可抵扣。并发唯一键冲突须结束原事务再按相同顺序查回。
     *
     * @param command 已认证商家、券、商家原号及本次到达时刻
     * @return 本笔已提交的回执，或本次业务拒绝、依赖不可用及提交待确认
     * @throws IllegalStateException 已确认本次未提交且发生内部错误
     */
    RedemptionResult redeem(RedeemCouponCommand command);

    /**
     * 在主库只读该商家的成功记录，跨用券截止仍返回原时间。暂未查到时，先前一次提交可能仍在进行。
     *
     * @param merchantId 认证商家编号
     * @param requestNo 该商家的原核销号
     * @return 原成功凭据，查询完成且未命中时为空
     * @throws ResultUnavailableException 专用池或主库无法完成查询
     * @throws IllegalStateException 查询发生内部错误
     */
    Optional<RedemptionReceipt> findForMerchant(long merchantId, String requestNo) throws ResultUnavailableException;
}
