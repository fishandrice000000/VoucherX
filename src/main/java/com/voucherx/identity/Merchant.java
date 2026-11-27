package com.voucherx.identity;

/**
 * 发券商家的主库资料。发布活动和核销时，以认证主体的商家编号核对活动归属。
 *
 * @param id 平台分配的商家编号
 * @param name 展示用商家名称，同名商家仍按编号区分
 */
public record Merchant(long id, String name) {
}
