package com.voucherx.activity;

/**
 * 商家发布活动的事务入口。负责校验和分桶，同一笔普通池事务写入活动及全部桶。入口名额的准备从主库提交后开始。
 */
public interface ActivityPublicationService {

    /**
     * 按商家与发布号识别重放。同号并发写入遇唯一键冲突时，先退出原事务，再查已提交的活动并比对完整配置。新活动须在领取截止前到达，已提交的活动跨截止重放仍返回原活动或配置冲突。
     *
     * @param command 认证商家、发布号、活动配置及服务端记录的到达时刻
     * @return 已提交的活动、参数冲突、配置无效或依赖调用结果
     * @throws IllegalStateException 活动或库存桶的写入遇到内部错误，事务已回滚
     */
    PublishActivityResult publish(PublishActivityCommand command);
}
