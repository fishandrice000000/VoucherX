package com.bethere.session;

/**
 * 一次整场入口操作所针对的场次与版本。恢复任务携带这一对编号，延迟执行时仍只作用于原定版本。
 *
 * @param sessionId 要核查、准备或启用名额的场次
 * @param reservationVersion 主库场次行上的目标预占版本
 */
public record SessionVersion(long sessionId, long reservationVersion) {
}
