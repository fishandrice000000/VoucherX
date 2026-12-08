package com.bethere.session;

import java.time.Instant;

/**
 * 主办方发起一次发布的完整输入。主办方编号取自已认证主体，服务按主办方和原号比较规范化后的配置。
 *
 * @param organizerId 认证上下文中的主办方编号
 * @param publishRequestNo 主办方在首次提交前保存的非空白请求号，最多 128 个 UTF-8 字节，重试沿用，区分大小写
 * @param configuration 包含本次请求有效桶数的配置
 * @param defaultedBuckets 请求正文是否省略桶数
 * @param arrivedAt 服务端记录的本次发布请求到达时刻，仅用于首次创建的截止判断，重放时只比较场次配置
 */
public record PublishSessionCommand(long organizerId, String publishRequestNo, SessionConfiguration configuration,
        Instant arrivedAt, boolean defaultedBuckets) {
    /**
     * 用调用方明确给出的分桶配置建立发布命令。
     * @param organizerId 认证主体的主办方编号
     * @param publishRequestNo 主办方生成的原发布号
     * @param configuration 显式给出桶数的配置
     * @param arrivedAt 平台首次收到本次请求的时刻
     */
    public PublishSessionCommand(long organizerId, String publishRequestNo, SessionConfiguration configuration,
            Instant arrivedAt) {
        this(organizerId, publishRequestNo, configuration, arrivedAt, false);
    }

}
