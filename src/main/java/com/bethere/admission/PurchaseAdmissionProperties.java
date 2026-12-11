package com.bethere.admission;

import java.time.Duration;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * 固定速率与 AIMD 共用的积压保护及调速配置。
 * @param mode 新购票令牌的调速模式
 * @param sampleDelay 相邻两次采样之间的调度间隔
 * @param sampleValidity 完整样本从观察起点算起的有效时间
 * @param protectionLimit 暂停新预占的积压上限
 * @param warningLimit 考虑乘性降速的积压线
 * @param resumeLimit 恢复线，包含该值
 * @param resumeSamples 恢复及加速所需的连续完整窗口数
 * @param growthSamples 每次乘性降速所需的连续增长窗口数，已用于上次降速的窗口不能重复使用
 * @param minimumRate AIMD 最低速率
 * @param maximumRate AIMD 最高速率
 * @param resumeRate 从暂停重开时采用的保守速率
 * @param increaseStep 每轮加速的固定步长
 * @param decreaseFactor 每轮降速的乘数
 */
@ConfigurationProperties("bethere.admission")
record PurchaseAdmissionProperties(Mode mode, Duration sampleDelay, Duration sampleValidity,
        long protectionLimit, long warningLimit, long resumeLimit, int resumeSamples, int growthSamples,
        long minimumRate, long maximumRate, long resumeRate, long increaseStep, double decreaseFactor) {

    /** 部署可选的两种购票入口速率控制。 */
    enum Mode {
        /** 按待锁票的积压窗口调速。 */
        AIMD,
        /** 按配置的恒定速率补充。 */
        FIXED
    }

    /**
     * 决定是否根据积压动态调节速率。
     * @return 当前部署启用 AIMD 时为真
     */
    boolean adaptive() {
        return mode == Mode.AIMD;
    }

    /**
     * 检查采样配置、三条积压线和速率边界。
     * @param mode 新购票令牌的调速模式
     * @param sampleDelay 采样调度间隔
     * @param sampleValidity 样本有效期
     * @param protectionLimit 暂停积压线
     * @param warningLimit 降速积压线
     * @param resumeLimit 恢复积压线
     * @param resumeSamples 连续稳定窗口数
     * @param growthSamples 每次乘性降速所需的连续增长窗口数
     * @param minimumRate 最低每秒补充量
     * @param maximumRate 最高每秒补充量
     * @param resumeRate 暂停后的恢复速率
     * @param increaseStep 单轮加速步长
     * @param decreaseFactor 单轮降速乘数
     * @throws IllegalArgumentException 采样、积压线或速率配置超出允许范围
     */
    PurchaseAdmissionProperties {
        if (sampleDelay.toMillis() < 1 || sampleValidity.compareTo(sampleDelay) <= 0
                || resumeLimit < 0 || warningLimit <= resumeLimit || protectionLimit <= warningLimit
                || resumeSamples < 1 || growthSamples < 1 || minimumRate < 1 || maximumRate < minimumRate
                || maximumRate > Integer.MAX_VALUE || resumeRate < minimumRate || resumeRate > maximumRate
                || increaseStep < 1 || increaseStep > maximumRate || !(decreaseFactor > 0 && decreaseFactor < 1)) {
            throw new IllegalArgumentException(
                    "bethere.admission.sample-validity 须大于 sample-delay，resume-limit < warning-limit < protection-limit，速率和样本数须在范围内");
        }
    }
}
