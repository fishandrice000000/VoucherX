package com.voucherx.admission;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataAccessException;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import com.voucherx.claim.ClaimRequestMapper;
import com.voucherx.reservation.RedisClaimProperties;

/** 定期读主库，给固定速率的新预占提供有时限的积压保护。 */
@Component
final class FixedClaimRateControl implements ClaimRateControlJob {
    /** 样本失败及保护判断日志。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(FixedClaimRateControl.class);
    /** 从普通池读取同一主库视图。 */
    private final ClaimRequestMapper requests;
    /** 提供样本观测时刻。 */
    private final Clock clock;
    /** 抢券 Redis 是否启用。 */
    private final RedisClaimProperties redis;
    /** 单份完整样本的有效期。 */
    private final Duration validity;
    /** 触发新预占暂停的积压阈值。 */
    private final long protectionLimit;
    /** 恢复期间积压允许的最高值。 */
    private final long resumeLimit;
    /** 恢复必须连续完成的有效样本数。 */
    private final int resumeSamples;
    /** 入口线程可直接读取的完整样本。 */
    private volatile AdmissionSnapshot current;
    /** 已连续取得的恢复样本数。 */
    private int recovered;

    /**
     * 初始化固定分配速率下的积压保护规则。
     * @param requests 同一视图的主库计数
     * @param clock Java 当前时钟
     * @param redis 第三批 Redis 配置
     * @param validity 样本有效期
     * @param protectionLimit 触发暂停的积压上限
     * @param resumeLimit 恢复区间的最高积压
     * @param resumeSamples 连续恢复样本数
     * @throws IllegalArgumentException 样本或滞回阈值无效
     */
    FixedClaimRateControl(ClaimRequestMapper requests, Clock clock, RedisClaimProperties redis,
            @Value("${voucherx.claim.admission.sample-validity}") Duration validity,
            @Value("${voucherx.claim.admission.protection-limit}") long protectionLimit,
            @Value("${voucherx.claim.admission.resume-limit}") long resumeLimit,
            @Value("${voucherx.claim.admission.resume-samples}") int resumeSamples) {
        if (!validity.isPositive() || resumeLimit < 0 || resumeLimit >= protectionLimit || resumeSamples < 1) {
            throw new IllegalArgumentException("无效的积压保护配置");
        }
        this.requests = requests;
        this.clock = clock;
        this.redis = redis;
        this.validity = validity;
        this.protectionLimit = protectionLimit;
        this.resumeLimit = resumeLimit;
        this.resumeSamples = resumeSamples;
    }

    /** 采集完整样本，失败时继续保留上一份样本的原观测时间。 */
    @Scheduled(fixedDelayString = "${voucherx.claim.admission.sample-delay}")
    @Override
    public synchronized void sampleAndAdjust() {
        if (!redis.enabled()) {
            return;
        }
        Instant observed = clock.instant();
        try {
            ClaimRequestMapper.Totals totals = requests.readTotals();
            long pending = totals.accepted() - totals.completed();
            boolean paused = pending >= protectionLimit || (current != null && current.paused());
            if (paused && pending <= resumeLimit) {
                paused = ++recovered < resumeSamples;
            } else {
                recovered = 0;
            }
            current = new AdmissionSnapshot(observed, observed.plus(validity), paused);
        } catch (DataAccessException failure) {
            recovered = 0;
            LOGGER.atWarn().setCause(failure).log("积压采样失败，保留已有样本的有效期");
        }
    }

    /**
     * 读取最近完成的样本。
     * @return 尚未完成首轮时返回空
     */
    @Override
    public Optional<AdmissionSnapshot> latestSnapshot() {
        return Optional.ofNullable(current);
    }
}
