package com.voucherx.reservation;

import java.util.UUID;

/**
 * 一份 Redis 名额的原始归属。受理、巡检和结清必须同时核对活动、版本、用户与申请号，迟到的操作仍作用于原版本。
 *
 * @param activityId 预占所属的活动
 * @param reservationVersion 取得名额时脚本返回的活动版本
 * @param userId 占用名额的用户
 * @param requestId 客户端为此次逻辑申领生成并保留的 UUIDv4
 */
public record ClaimReservation(long activityId, long reservationVersion, long userId, UUID requestId) {
}
