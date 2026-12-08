package com.bethere.session;

/**
 * 一个场次发布后固定的售票规则。发布服务按所有字段比较同一发布请求号的两次配置。售票与入场时段可以重叠。
 *
 * @param name 非空白的场次名称，最多 128 个 Unicode 码点
 * @param priceCents 单张票的正整数票价，单位为分
 * @param totalQuantity 场次总发行量，至少一张
 * @param bucketCount 实际采用的桶数，至少为一且不超过总票额及发布时的配置上限
 * @param saleWindow 新申请的售票窗口，以服务端入口到达时刻判定
 * @param admissionWindow 该场次的入场窗口，其结束时刻须等于或晚于售票截止
 */
public record SessionConfiguration(String name, long priceCents, long totalQuantity, int bucketCount,
        TimeWindow saleWindow, TimeWindow admissionWindow) {
    /**
     * 用已经发布的桶数重建本次配置，用于默认桶数改变后的原发布号重放。
     * @param count 首次发布时实际写入的桶数
     * @return 除实际桶数之外保持本次请求所有字段的配置
     */
    SessionConfiguration withBucketCount(int count) {
        return new SessionConfiguration(name, priceCents, totalQuantity, count, saleWindow, admissionWindow);
    }

}
