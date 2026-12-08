package com.bethere.checkin;

import java.time.Instant;

/**
 * 验票终端确认本笔入场的凭据。只有已提交的成功记录才产生回执，同号同票重放返回原验票时间。
 *
 * @param requestNo 本主办方的原验票请求号
 * @param ticketId 被该请求验票的票号
 * @param checkedInAt 成功记录中保存的原到达时刻
 */
public record CheckInReceipt(String requestNo, long ticketId, Instant checkedInAt) {
}
