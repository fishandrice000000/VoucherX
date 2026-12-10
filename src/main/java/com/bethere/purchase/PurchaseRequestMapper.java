package com.bethere.purchase;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

/**
 * 从统一订单表读取原号裁决，含失败和已关单的原号。主库异常不作查无处理。
 */
@Mapper
public interface PurchaseRequestMapper {

    /**
     * 按二进制主键顺序分页读取所有状态的原号。
     * @param after 上一页最后的 UUID 文本，首页为空
     * @param limit 每页读取的原号上限
     * @return 用于重建过滤器的规范 UUID 文本
     */
    List<String> scanFilterIds(@Param("after") String after, @Param("limit") int limit);

    /**
     * 按全局原号读取申请归属、状态和原预占版本。
     *
     * @param requestId 客户端申请号
     * @return 主库中的同号事实，读取完成且未命中时为空
     */
    Optional<PurchaseRequest> findById(@Param("requestId") UUID requestId);

    /**
     * 查回同场账号竞争失败时已保存的原胜方。
     * @param requestId 已失败的申请号
     * @return 当时的胜方申请号
     */
    UUID winningRequest(@Param("requestId") UUID requestId);
}
