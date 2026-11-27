package com.voucherx.activity;

/**
 * 商家发起一次发布的完整输入。商家编号取自已认证主体，服务按商家和原号比较规范化后的配置。
 *
 * @param merchantId 认证上下文中的商家编号
 * @param publishRequestNo 商家在首次提交前保存的非空白请求号，重试沿用，区分大小写
 * @param configuration 已将省略的桶数补为一的完整配置
 */
public record PublishActivityCommand(long merchantId, String publishRequestNo, ActivityConfiguration configuration) {
}
