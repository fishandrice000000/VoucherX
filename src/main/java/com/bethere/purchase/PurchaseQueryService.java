package com.bethere.purchase;

import com.bethere.common.ResultUnavailableException;
import java.util.Optional;
import java.util.UUID;

/**
 * 只读普通池所连的 MySQL 主库。用户查询按身份隔离，提交重放按全局号判定是否允许继续新建。
 */
public interface PurchaseQueryService {

    /**
     * 按认证用户查询原申请。找不到本人记录时仅答复暂未查到，仍可能有受理事务正在提交。
     *
     * @param userId 认证用户编号
     * @param requestId 客户端保存的申请号
     * @return 本人的申请详情，查无本人记录时为空
     * @throws ResultUnavailableException 未能完成主库读取，或成功行的来源订单无法核实
     */
    Optional<PurchaseDetails> findForUser(long userId, UUID requestId) throws ResultUnavailableException;

    /**
     * 提交前按全局号点查，命中时核对用户与场次，匹配才返回详情。此方法在调用 Redis 之前完成。
     *
     * @param userId 本次认证用户
     * @param sessionId 本次申请场次
     * @param requestId 全局唯一申请号
     * @return 归属相符的原记录，主库确实查无该号时为空
     * @throws PurchaseRequestConflictException 该号已绑定另一用户或场次
     * @throws ResultUnavailableException 主库事实未能读出或无法核实
     */
    Optional<PurchaseDetails> findForSubmission(long userId, long sessionId, UUID requestId)
            throws PurchaseRequestConflictException, ResultUnavailableException;
}
