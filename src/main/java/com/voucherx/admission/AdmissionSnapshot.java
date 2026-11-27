package com.voucherx.admission;

import java.time.Instant;

/**
 * 调速任务发布给入口线程的最近一次完整样本。入口用自身当前时钟检查有效期，采样超时沿用原观察时间。尚无样本时暂停新预占。
 *
 * @param observedAt 最近一次完整采样的观察时刻
 * @param validUntil 该样本最早失效的时刻，达到此值即停止凭该样本新占
 * @param paused 因积压保护暂停新预占时为真，查询及原预占核实仍可进行
 */
public record AdmissionSnapshot(Instant observedAt, Instant validUntil, boolean paused) {
}
