package com.voucherx.activity;

/**
 * 一场活动发布后固定的领用规则。发布服务按所有字段比较同一发布请求号的两次配置。领取与使用时段可重叠，也可先领后用。
 *
 * @param name 非空白的活动名称，最多 128 个 Unicode 码点
 * @param faceValueCents 单张券的正整数面额，单位为分
 * @param totalQuantity 活动总发行量，至少一张
 * @param bucketCount 实际采用的桶数，至少为一，最多 256 且不超过总发行量，调用方省略时折算为一
 * @param claimWindow 新申请的领取窗口，以服务端入口到达时刻判定
 * @param useWindow 已发券的使用窗口，其结束时刻须等于或晚于领取截止
 */
public record ActivityConfiguration(String name, long faceValueCents, long totalQuantity, int bucketCount,
        TimeWindow claimWindow, TimeWindow useWindow) {
}
