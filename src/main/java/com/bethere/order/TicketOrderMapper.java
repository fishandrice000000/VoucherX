package com.bethere.order;

import java.math.BigDecimal;
import com.bethere.reservation.PurchaseReservation;
import java.util.Optional;
import java.util.UUID;

import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

/**
 * 普通池访问购票订单的契约。来源申请号和场次与用户组合两条唯一约束共同保护幂等锁票及限领。
 */
@Mapper
public interface TicketOrderMapper {

    /**
     * 按成功申请的来源号取原单，用于结果查回与重复消费。
     *
     * @param requestId 申请的全局原号
     * @return 该号对应的唯一购票订单，查无时为空
     */
    Optional<TicketOrder> findByPurchaseRequest(@Param("requestId") UUID requestId);

    /**
     * 核对该账号是否仍在本场持有资格，查询包含已入场订单。
     *
     * @param sessionId 本次锁票的场次
     * @param userId 申请所属账号
     * @return 该账号在本场次仍占资格的原单，查无时为空
     */
    Optional<TicketOrder> findForUser(@Param("sessionId") long sessionId, @Param("userId") long userId);

    /**
     * 原建单尝试遇到真实限购唯一键冲突时，以新的已提交快照读取该键对应订单的建单原号。
     * @param sessionId 冲突键中的场次
     * @param accountId 冲突键中的账号
     * @return 占用该唯一键的建单原号
     */
    Optional<UUID> winnerAtConflict(@Param("sessionId") long sessionId, @Param("accountId") long accountId);

    /**
     * 在已取得目标桶行锁后用同一条 SQL 固化成交价、主库锁票时刻与截止。剩余时间不足时不建单。
     * @param orderId 新分配的订单号
     * @param source 申请号、场次和账号
     * @param arrivedAt 预占时的原始到达时间
     * @param bucketNo 已经扣减的桶
     * @param window 支付时长，单位秒
     * @return 成功建单为一，距离最晚入场不足完整付款时长为零
     */
    int insertIfPayable(@Param("orderId") long orderId, @Param("source") PurchaseReservation source,
            @Param("arrivedAt") java.time.Instant arrivedAt, @Param("bucketNo") int bucketNo,
            @Param("window") BigDecimal window);

    /**
     * 记录一笔未取得资格或库存的最终裁决，禁止生成付款或归还义务。
     * @param id 唯一内部编号
     * @param source 原占用
     * @param arrivedAt 首次到达时间
     * @param reason 业务失败原因
     * @param winner 限购竞争时原胜方，否则为空
     * @return 本次新增的失败记录数
     */
    int insertFailure(@Param("id") long id, @Param("source") PurchaseReservation source,
            @Param("arrivedAt") java.time.Instant arrivedAt,
            @Param("reason") com.bethere.purchase.PurchaseFailureReason reason,
            @Param("winner") UUID winner);

    /**
     * 在扣桶前按数据库时钟初查剩余付款时间，同时用于申请锁等待结束后的资格复核。
     * @param sessionId 购票场次
     * @param window 适用付款时长，单位秒
     * @return 距最晚入场足够完成整个付款窗口时为真
     */
    boolean hasPaymentWindow(@Param("sessionId") long sessionId, @Param("window") BigDecimal window);
}
