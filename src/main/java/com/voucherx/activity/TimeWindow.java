package com.voucherx.activity;

import java.time.Instant;

/**
 * 活动发布时约定的时间段。开始时刻必须早于结束时刻，开始时刻属于窗口，结束时刻已经在窗口之外。
 *
 * @param start 第一个有效时刻
 * @param end 第一个失效时刻
 */
public record TimeWindow(Instant start, Instant end) {
}
