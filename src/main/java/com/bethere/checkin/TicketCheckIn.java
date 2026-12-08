package com.bethere.checkin;

import java.time.Instant;

/**
 * 验票专用池写入的主库成功记录。票号唯一，主办方与验票请求号组合唯一，失败的尝试没有验票记录。
 *
 * @param ticketId 已被本次入场使用的票号
 * @param organizerId 与原场次归属相符的认证主办方
 * @param requestNo 主办方在首次提交前保存的验票号，在该主办方内唯一
 * @param checkedInAt 成功调用在服务入口记录的到达时间
 */
public record TicketCheckIn(long ticketId, long organizerId, String requestNo, Instant checkedInAt) {
}
