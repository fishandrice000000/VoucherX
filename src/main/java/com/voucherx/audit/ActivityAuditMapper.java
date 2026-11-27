package com.voucherx.audit;

import java.util.List;
import java.util.UUID;

/**
 * 普通池只读核账查询。调用方在同一事务、同一个主库一致性快照中执行逐笔核对和活动库存核对。
 */
public interface ActivityAuditMapper {

    /**
     * 双向核对成功申请和来源券，检查缺失、多余及账号或活动归属不一致。从申请和券两端均按本活动覆盖差异。
     *
     * @param activityId 本轮检查的一场活动
     * @return 带定位号及期望和实际值的差异，核对完成且一致时为空列表
     */
    List<Discrepancy> compareClaimsAndCoupons(long activityId);

    /**
     * 在同一快照核对总发行量、各桶剩余量之和以及累计已发数量。已核销券计入累计发券。
     *
     * @param activityId 本轮检查的一场活动
     * @return 用于核对总发行量是否等于剩余量加累计发券数的三个数
     */
    StockBalance readStockBalance(long activityId);

    /**
     * 供人工核实的一处申请或用户券差异。
     *
     * @param activityId 本轮核查的活动
     * @param requestId 涉及的申请或券上的来源号
     * @param couponId 能定位到券时的券号，缺券时为空
     * @param expected 按关联事实应出现的状态或归属
     * @param actual 同一快照实际读出的状态、归属或缺失情况
     */
    public record Discrepancy(long activityId, UUID requestId, Long couponId, String expected, String actual) {
    }

    /**
     * 活动库存核账的同一快照。
     *
     * @param totalQuantity 发布配置中的总发行量
     * @param remainingQuantity 该活动所有桶的剩余量之和
     * @param grantedQuantity 包括已核销券在内的累计发券数
     */
    public record StockBalance(long totalQuantity, long remainingQuantity, long grantedQuantity) {
    }
}
