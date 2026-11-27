package com.voucherx.activity;

import java.time.Clock;
import java.time.Instant;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import com.voucherx.common.ResultUnavailableException;
import com.voucherx.reservation.RedisClaimProperties;
import com.voucherx.reservation.RedisReservationVersionStore;
import com.voucherx.reservation.RedisReservationVersionStore.State;

/** 从主库活动与同版售罄事实出发，接续首版准备、开放、启用与暂停。 */
@Service
final class InitialActivityEntry implements ActivityEntryService, ActivityEntryRecoveryJob {
    /** 记录入口恢复依据和失败位置。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(InitialActivityEntry.class);
    /** 每次调度读取的活动数上限。 */
    private static final int PAGE_SIZE = 64;
    /** 主库活动和售罄查询。 */
    private final CouponActivityMapper activities;
    /** 主库名额来源。 */
    private final StockBucketMapper stock;
    /** Redis 原版入口操作。 */
    private final RedisReservationVersionStore versions;
    /** 用于开放窗口判断的服务时钟。 */
    private final Clock clock;
    /** 是否已经配置真正的 Redis。 */
    private final RedisClaimProperties properties;
    /** 单任务顺序扫描的上次活动编号。 */
    private long cursor;

    /**
     * 装配活动入口的持久数据和 Redis 适配器。
     * @param activities 主库活动 Mapper
     * @param stock 主库桶 Mapper
     * @param versions Redis 版本操作
     * @param clock 判断领取窗口的时钟
     * @param properties Redis 启用配置
     */
    InitialActivityEntry(CouponActivityMapper activities, StockBucketMapper stock,
            RedisReservationVersionStore versions,
            Clock clock, RedisClaimProperties properties) {
        this.activities = activities;
        this.stock = stock;
        this.versions = versions;
        this.clock = clock;
        this.properties = properties;
    }

    /** 上次调度结束后，再扫描一页已发布的活动。 */
    @Scheduled(fixedDelayString = "${voucherx.claim.entry-scan-delay}")
    void scanPublished() {
        if (!properties.enabled()) {
            return;
        }
        var page = activities.scanForRecovery(cursor, PAGE_SIZE);
        for (CouponActivity activity : page) {
            recover(new ActivityVersion(activity.id(), activity.reservationVersion()));
            cursor = activity.id();
        }
        if (page.size() < PAGE_SIZE) {
            cursor = 0;
        }
    }

    /**
     * 补做售罄后缺失的暂停，或接续同版首轮开放。
     * @param version 主库扫描得到的活动与版本
     */
    @Override
    public void recover(ActivityVersion version) {
        try {
            CouponActivity activity = activities.findById(version.activityId()).orElse(null);
            if (activity == null || activity.reservationVersion() != version.reservationVersion()) {
                return;
            }
            if (activity.entryState() == ActivityEntryState.PAUSED_FOR_INSPECTION) {
                State state = versions.readState(version);
                if (state == State.UNTRUSTED || state == State.ABSENT) {
                    invalidateContinuity(version);
                } else if (state == State.ENABLED || state == State.READY) {
                    versions.pauseIfCurrent(version);
                }
            } else if (activities.hasSoldOut(version)) {
                pauseForInspection(version);
            } else {
                prepareAndOpen(version);
            }
        } catch (ResultUnavailableException | org.springframework.dao.DataAccessException failure) {
            LOGGER.atWarn().addKeyValue("activity_id", version.activityId())
                    .addKeyValue("reservation_version", version.reservationVersion())
                    .setCause(failure).log("活动入口等待下一轮核对");
        }
    }

    /**
     * 暂停 Redis 仍匹配的原版，并把主库同版持久地置为待核查。
     * @param version 原预占或待接续的活动版本
     * @throws ResultUnavailableException Redis 暂停或主库更新无法确认
     */
    @Override
    public void pauseForInspection(ActivityVersion version) throws ResultUnavailableException {
        try {
            versions.pauseIfCurrent(version);
            if (activities.pauseVersion(version) == 1) {
                LOGGER.atWarn().addKeyValue("activity_id", version.activityId())
                        .addKeyValue("reservation_version", version.reservationVersion()).log("活动已暂停新预占");
            }
        } catch (org.springframework.dao.DataAccessException failure) {
            throw new ResultUnavailableException(failure);
        }
    }

    /**
     * 为第一个活动版本建立 Redis 实例基线，确认主库开放后才允许同版放号。
     * @param version 等待准备或启用的活动版本
     * @throws ResultUnavailableException 无法确认 Redis 或数据库的操作结果
     */
    @Override
    public void prepareAndOpen(ActivityVersion version) throws ResultUnavailableException {
        CouponActivity activity = activities.findById(version.activityId()).orElse(null);
        if (activity == null || activity.reservationVersion() != version.reservationVersion()
                || activity.entryState() == ActivityEntryState.PAUSED_FOR_INSPECTION) {
            return;
        }
        TimeWindow window = activity.configuration().claimWindow();
        Instant now = clock.instant();
        if (!now.isBefore(window.end())) {
            return;
        }
        String server = versions.serverId();
        String baseline = activities.findRedisServer(version).orElse(null);
        if (baseline == null && activity.entryState() == ActivityEntryState.REBUILDING
                && version.reservationVersion() == 1) {
            activities.bindRedisServer(version, server);
            baseline = activities.findRedisServer(version).orElse(null);
        }
        if (!server.equals(baseline)) {
            invalidateContinuity(version);
            return;
        }
        State state = versions.readState(version);
        if (activity.entryState() == ActivityEntryState.REBUILDING && state == State.ABSENT
                && version.reservationVersion() == 1) {
            if (!versions.prepareIfAbsent(version, server, stock.sumRemaining(activity.id()), window)) {
                invalidateContinuity(version);
                return;
            }
            state = versions.readState(version);
        }
        if (state == State.PAUSED) {
            pauseForInspection(version);
            return;
        }
        if (state != State.READY && state != State.ENABLED) {
            invalidateContinuity(version);
            return;
        }
        if (activity.entryState() == ActivityEntryState.OPEN && state == State.ENABLED) {
            return;
        }
        now = clock.instant();
        if (now.isBefore(window.start()) || !now.isBefore(window.end())) {
            return;
        }
        if (activity.entryState() == ActivityEntryState.REBUILDING) {
            activities.changeEntryState(version, ActivityEntryState.REBUILDING, ActivityEntryState.OPEN,
                    version.reservationVersion());
        }
        CouponActivity confirmed = activities.findById(activity.id()).orElse(null);
        if (confirmed != null && confirmed.reservationVersion() == version.reservationVersion()
                && confirmed.entryState() == ActivityEntryState.OPEN && clock.instant().isBefore(window.end())
                && !versions.enableIfReady(version, server)) {
            // 先区分可信的暂停状态和在开启期间丢失的实例或原版数据。
            if (versions.readState(version) == State.PAUSED && server.equals(versions.serverId())) {
                pauseForInspection(version);
            } else {
                invalidateContinuity(version);
            }
        }
    }

    /**
     * 在主库同一次更新中暂停受理并撤销基线，再尽力停住 Redis 原版入口。
     * @param version 缺失可信基础的活动版本
     * @throws ResultUnavailableException 无法确认 Redis 侧暂停是否完成
     */
    private void invalidateContinuity(ActivityVersion version) throws ResultUnavailableException {
        if (activities.invalidateRedisContinuity(version) == 1) {
            LOGGER.atWarn().addKeyValue("activity_id", version.activityId())
                    .addKeyValue("reservation_version", version.reservationVersion()).log("活动连续性证据已撤销");
            versions.pauseIfCurrent(version);
        }
    }

    /**
     * 对账和换版在完整恢复批次启用。
     * @param version 待核查的活动版本
     * @throws UnsupportedOperationException 当前批次只持久化暂停和恢复证据
     */
    @Override
    public void review(ActivityVersion version) {
        throw new UnsupportedOperationException("整场核查由完整恢复批次接入");
    }
}
