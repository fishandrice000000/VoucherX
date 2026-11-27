package com.voucherx.activity;

/**
 * 一次整场入口操作所针对的活动与版本。恢复任务携带这一对编号，延迟执行时仍只作用于原定版本。
 *
 * @param activityId 要核查、准备或启用名额的活动
 * @param reservationVersion 主库活动行上的目标预占版本
 */
public record ActivityVersion(long activityId, long reservationVersion) {
}
