package com.voucherx.activity;

/**
 * 商家发布活动的事务入口。负责校验和分桶，同一笔普通池事务写入活动及全部桶。入口名额的准备从主库提交后开始。
 */
public interface ActivityPublicationService {

    /**
     * 按商家与发布号识别重放。同号并发写入遇唯一键冲突时，先退出原事务，再查已提交的活动并比对完整配置。
     *
     * @param command 认证商家、发布号及本次活动配置
     * @return 已提交的活动、参数冲突、配置无效或依赖调用结果
     */
    PublishActivityResult publish(PublishActivityCommand command);
}
