package com.bethere.reservation;

import java.util.UUID;

/**
 * 一份 Redis 名额的原始归属。受理、巡检和结清必须同时核对场次、版本、用户与申请号，迟到的操作仍作用于原版本。
 *
 * @param sessionId 预占所属的场次
 * @param reservationVersion 取得名额时脚本返回的场次版本
 * @param userId 占用名额的用户
 * @param requestId 客户端为此次逻辑申领生成并保留的 UUIDv4
 */
public record PurchaseReservation(long sessionId, long reservationVersion, long userId, UUID requestId) {
}
