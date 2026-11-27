package com.voucherx.identity;

/**
 * 平台账号的主库资料。限领约束按账号编号和活动生效，修改昵称不改变已领事实。
 *
 * @param id 平台分配的用户编号
 * @param nickname 允许重名的展示昵称
 */
public record User(long id, String nickname) {
}
