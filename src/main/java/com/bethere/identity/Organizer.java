package com.bethere.identity;

/**
 * 锁票主办方的主库资料。发布场次和验票时，以认证主体的主办方编号核对场次归属。
 *
 * @param id 平台分配的主办方编号
 * @param name 展示用主办方名称，同名主办方仍按编号区分
 */
public record Organizer(long id, String name) {
}
