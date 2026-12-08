package com.bethere.checkin;

import java.time.Instant;

/**
 * 一次验票终端验票提交。网络重提沿用原主办方、票与验票号，同时记录新调用自己的到达时间。
 *
 * @param organizerId 来自认证上下文的主办方编号
 * @param ticketId 本次入场使用的票号
 * @param requestNo 主办方生成的非空白验票号，区分大小写
 * @param arrivedAt 本次请求到达服务的时刻，用于校验入场窗口
 */
public record CheckInCommand(long organizerId, long ticketId, String requestNo, Instant arrivedAt) {
}
