package com.bethere.session;

/**
 * 主办方发布场次的事务入口。负责校验和分桶，同一笔普通池事务写入场次及全部桶。入口名额的准备从主库提交后开始。
 */
public interface SessionPublicationService {

    /**
     * 按主办方与发布号识别重放。同号并发写入遇唯一键冲突时，先退出原事务，再查已提交的场次并比对完整配置。新场次须在售票截止前到达，已提交的场次跨截止重放仍返回原场次或配置冲突。
     *
     * @param command 认证主办方、发布号、场次配置及服务端记录的到达时刻
     * @return 已提交的场次、参数冲突、配置无效或依赖调用结果
     * @throws IllegalStateException 场次或库存桶的写入遇到内部错误，事务已回滚
     */
    PublishSessionResult publish(PublishSessionCommand command);
}
