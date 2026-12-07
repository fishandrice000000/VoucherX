package com.voucherx.activity;

import java.time.Clock;
import java.time.Instant;
import java.util.concurrent.ConcurrentHashMap;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import com.voucherx.activity.CouponActivityMapper.ClaimEntry;
import com.voucherx.claim.ClaimRequestMapper;
import com.voucherx.common.ResultUnavailableException;
import com.voucherx.reservation.RedisClaimProperties;
import com.voucherx.reservation.RedisReservationVersionStore;
import com.voucherx.reservation.RedisReservationVersionStore.PausedHolds;
import com.voucherx.reservation.RedisReservationVersionStore.State;

/** 从活动行恢复入口进度，条件写封住旧版，在旧申请排清后接续 Redis 准备和开放。 */
@Service
final class InitialActivityEntry implements ActivityEntryService, ActivityEntryRecoveryJob {
    /** 记录同版连续性与恢复步骤的证据。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(InitialActivityEntry.class);
    /** 活动行和恢复时的库存查询。 */
    private final CouponActivityMapper activities;
    /** 原号补发仍由自己的任务负责；这里仅检查旧版是否排清。 */
    private final ClaimRequestMapper requests;
    /** Redis 入口的准备、封版及启用。 */
    private final RedisReservationVersionStore versions;
    /** 判断是否仍可准备或启用的应用时钟。 */
    private final Clock clock;
    /** Redis 开关。 */
    private final RedisClaimProperties properties;
    /** 核对持续零名额时的主库余额和在途占用。 */
    private final ZeroQuotaReview zeroQuota;
    /** 排清和余额使用同一主库只读视图。 */
    private final TransactionTemplate reads;
    /** 每个活动在当前版本上的旧数据扫描进度。 */
    private final ConcurrentHashMap<Long, CleanupProgress> cleanup = new ConcurrentHashMap<>();
    /** 停止新占后，已确认前序页均有主库裁决的原版扫描位置。 */
    private final ConcurrentHashMap<ActivityVersion, PausedHolds> pausedPages = new ConcurrentHashMap<>();
    /** 已授权目标在上轮读到的数据缺失，供下一轮复查。 */
    private final ConcurrentHashMap<Long, ActivityVersion> absent = new ConcurrentHashMap<>();
    /** 每轮最多访问的活动行数，用于查询及判定游标何时归零。 */
    private final int pageSize;
    /** 活动主键轮转位置。 */
    private long cursor;

    /**
     * 装配活动状态、普通池快照和 Redis 入口。
     * @param activities 活动 Mapper
     * @param requests 抢券申请 Mapper
     * @param versions Redis 版本维护
     * @param clock 服务时钟
     * @param properties Redis 连接与开关
     * @param zeroQuota 活动零名额核查
     * @param manager 普通池事务管理器
     * @param pageSize 活动扫描页长
     * @throws IllegalArgumentException 页长小于一
     */
    InitialActivityEntry(CouponActivityMapper activities, ClaimRequestMapper requests,
            RedisReservationVersionStore versions, Clock clock, RedisClaimProperties properties,
            ZeroQuotaReview zeroQuota, PlatformTransactionManager manager,
            @Value("${voucherx.claim.entry-scan-page-size}") int pageSize) {
        if (pageSize < 1) {
            throw new IllegalArgumentException("活动扫描页长须为正数");
        }
        this.pageSize = pageSize;
        this.activities = activities;
        this.requests = requests;
        this.versions = versions;
        this.clock = clock;
        this.properties = properties;
        this.zeroQuota = zeroQuota;
        this.reads = new TransactionTemplate(manager);
        reads.setReadOnly(true);
        reads.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        reads.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);
    }

    /** 按配置页长轮转，短页或空页将游标归零。Redis 重连后由同一任务核实实例并接续。 */
    @Scheduled(fixedDelayString = "${voucherx.claim.entry-scan-delay}")
    void scanPublished() {
        if (!properties.enabled()) {
            return;
        }
        var page = activities.scanForRecovery(cursor, pageSize);
        for (CouponActivity activity : page) {
            recover(new ActivityVersion(activity.id(), activity.reservationVersion()));
            cursor = activity.id();
        }
        if (page.size() < pageSize) {
            cursor = 0;
        }
    }

    /**
     * 按持久状态执行当前版本可推进的一步。失败时保留活动行和原号事实，由下一轮重新读取。
     * @param version 本轮发现的活动和版本
     */
    @Override
    public void recover(ActivityVersion version) {
        try {
            ClaimEntry entry = currentEntry(version);
            if (entry == null) {
                return;
            }
            if (entry.pauseRequested()) {
                completePause(version, entry);
                return;
            }
            switch (entry.entryState()) {
                case PAUSED_FOR_INSPECTION -> review(version);
                case REBUILDING -> prepareAndOpen(version);
                case OPEN -> {
                    if (activities.hasSoldOut(version)) {
                        pauseForInspection(version);
                    } else {
                        prepareAndOpen(version);
                        if (zeroQuota.hasUnexplainedQuota(version, entry)) {
                            pauseForInspection(version);
                        }
                    }
                }
            }
        } catch (ResultUnavailableException | DataAccessException failure) {
            absent.remove(version.activityId(), version);
            LOGGER.atWarn().addKeyValue("version", version).setCause(failure).log("活动入口等待下一轮核对");
        }
    }

    /**
     * 记录一次可信 Redis 零额度拒绝，供同活动版本的后台核查合并。
     * @param version 返回零额度的活动版本
     */
    @Override
    public void observeZeroQuota(ActivityVersion version) {
        zeroQuota.observe(version);
    }

    /**
     * 尝试暂停 Redis 原版并持久暂停主库同版。Redis 正常完成暂停时保留可信基线。
     * @param version 发现差异时的原版本
     * @throws ResultUnavailableException Redis 或 MySQL 暂停结果未知
     */
    @Override
    public void pauseForInspection(ActivityVersion version) throws ResultUnavailableException {
        try {
            activities.requestPause(version);
            ClaimEntry entry = currentEntry(version);
            if (entry != null && entry.pauseRequested()) {
                completePause(version, entry);
            }
        } catch (DataAccessException failure) {
            throw new ResultUnavailableException(failure);
        }
    }

    /**
     * 向唯一服务端点原子停占。更换进程时撤销旧登记资格并封住新进程上的旧版本，主库保留空基线。
     * @param version 待确认的活动版本
     * @param entry 带暂停意图的主库记录
     * @throws ResultUnavailableException Redis 无法确认当前实例或停占结果
     */
    private void completePause(ActivityVersion version, ClaimEntry entry) throws ResultUnavailableException {
        String server = versions.serverId();
        if (entry.redisServerId() != null && !server.equals(entry.redisServerId())) {
            activities.invalidateRedisContinuity(version);
        }
        if (!versions.stopNewReservations(version, server)) {
            throw new ResultUnavailableException(new IllegalStateException("Redis 未确认该进程已封住原版本"));
        }
        activities.pauseVersion(version, entry.pauseTargetServer());
        zeroQuota.forget(version);
    }

    /**
     * 撤销可疑版本的基线和开放状态，再尽力停住 Redis 原版入口。
     * @param version 缺失可信基础的活动版本
     * @throws ResultUnavailableException 无法确认 Redis 侧暂停是否完成
     */
    @Override
    public void invalidateContinuity(ActivityVersion version) throws ResultUnavailableException {
        if (activities.invalidateRedisContinuity(version) == 1) {
            zeroQuota.forget(version);
            LOGGER.atWarn().addKeyValue("version", version).log("活动连续性证据已撤销");
        }
        ClaimEntry entry = currentEntry(version);
        if (entry != null && entry.pauseRequested()) {
            completePause(version, entry);
        }
    }

    /**
     * 为已经持久暂停的活动只推进一次版本。普通连接不会跨 Redis 调用或等待旧申请。
     * @param version 待核查的活动版本
     * @throws ResultUnavailableException 无法确认 Redis 目前可访问，或无法确认换版条件写
     */
    @Override
    public void review(ActivityVersion version) throws ResultUnavailableException {
        String server = versions.serverId();
        try {
            ClaimEntry entry = currentEntry(version);
            if (entry == null || entry.pauseRequested()
                    || entry.entryState() != ActivityEntryState.PAUSED_FOR_INSPECTION) {
                return;
            }
            if (server.equals(entry.redisServerId())) {
                if (!versions.pauseIfCurrent(version)) {
                    invalidateContinuity(version);
                    return;
                }
                if (!pausedHoldsRegistered(version, server)) {
                    return;
                }
            }
            pausedPages.remove(version);
            if (activities.changeEntryState(version, ActivityEntryState.PAUSED_FOR_INSPECTION,
                    ActivityEntryState.REBUILDING, Math.incrementExact(version.reservationVersion())) == 1) {
                zeroQuota.forget(version);
                absent.remove(version.activityId(), version);
                cleanup.computeIfPresent(version.activityId(),
                        (id, progress) -> progress.version().equals(version) ? null : progress);
                LOGGER.atInfo().addKeyValue("version", version).log("旧版已封住，等待排清后重建");
            }
        } catch (DataAccessException failure) {
            throw new ResultUnavailableException(failure);
        }
    }

    /**
     * 停止新占后逐页确认原号已有主库行。紧凑哈希可能整页返回，分轮点读以限制数据库开销。
     * @param version 已暂停的原活动版本
     * @param server 该版本匹配的 Redis 实例
     * @return 所有仍持有的申请号都已有不可改属的主库记录时为真
     * @throws ResultUnavailableException 当前实例或原占用无法核实
     */
    private boolean pausedHoldsRegistered(ActivityVersion version, String server) throws ResultUnavailableException {
        PausedHolds page = pausedPages.get(version);
        if (page == null || page.requests().isEmpty()) {
            page = versions.readPausedHolds(version, server, page == null ? "0" : page.next());
        }
        int limit = Math.min(page.requests().size(), properties.inspectionPerVersionLimit());
        for (int i = 0; i < limit; i++) {
            if (requests.findById(page.requests().get(i)).isEmpty()) {
                // 原号尚无主库行，等巡检受理。下一轮复核这一页仍持有的原号。
                return false;
            }
        }
        if (limit == page.requests().size() && "0".equals(page.next())) {
            return true;
        }
        pausedPages.put(version, new PausedHolds(page.next(), page.requests().subList(limit, page.requests().size())));
        return false;
    }

    /**
     * 核查已提交的版本和基线，排清并回收旧版后准备。窗口截止后仍核查旧占用，停止新版本启用。
     * @param version 当前主库发现的版本
     * @throws ResultUnavailableException 各步骤的主库或 Redis 结果无法确认
     */
    @Override
    public void prepareAndOpen(ActivityVersion version) throws ResultUnavailableException {
        ClaimEntry entry = currentEntry(version);
        if (entry == null || entry.pauseRequested() || entry.entryState() == ActivityEntryState.PAUSED_FOR_INSPECTION) {
            return;
        }
        boolean needsFirstBinding = entry.redisServerId() == null
                && entry.entryState() == ActivityEntryState.REBUILDING && !entry.prepareAuthorized();
        if (entry.redisServerId() == null && !needsFirstBinding) {
            invalidateContinuity(version);
            return;
        }
        boolean expired = !clock.instant().isBefore(entry.claimWindow().end());
        if (expired) {
            zeroQuota.forget(version);
            // 从未绑定的首版没有 Redis 旧数据。其余活动截止后仍需核查并回收旧占用。
            if (needsFirstBinding && version.reservationVersion() == 1) {
                return;
            }
        }
        String server = versions.serverId();
        if (needsFirstBinding) {
            activities.bindRedisServer(version, server);
            entry = currentEntry(version);
            if (entry == null || entry.pauseRequested()
                    || entry.entryState() == ActivityEntryState.PAUSED_FOR_INSPECTION) {
                return;
            }
        }
        if (!server.equals(entry.redisServerId())) {
            invalidateContinuity(version);
            return;
        }
        State state = versions.readState(version);
        if (entry.entryState() == ActivityEntryState.OPEN) {
            finishOpening(version, entry, server, state);
        } else if (entry.prepareAuthorized()) {
            resumePreparation(version, entry, server, state, expired);
        } else if (state == State.ABSENT) {
            prepareNewVersion(version, entry, server, expired);
        } else {
            // 另一恢复线程可能已提交授权和 Redis 准备，先核实持久状态。
            ClaimEntry confirmed = currentEntry(version);
            if (confirmed != null && !confirmed.prepareAuthorized()) {
                invalidateContinuity(version);
            }
        }
    }

    /**
     * 核对已授权版本。一次可信查无给在途准备或回执丢失留出复查机会。
     * @param version 已授权准备的版本
     * @param entry 主库同版入口
     * @param server 该版的实例基线
     * @param state 当前 Redis 状态
     * @param expired 领取已经截止时为真
     * @throws ResultUnavailableException 无法确认开放、启用或暂停
     */
    private void resumePreparation(ActivityVersion version, ClaimEntry entry, String server, State state,
            boolean expired) throws ResultUnavailableException {
        if (state == State.ABSENT) {
            if (version.equals(absent.put(version.activityId(), version))) {
                invalidateContinuity(version);
            }
            return;
        }
        absent.remove(version.activityId(), version);
        if (state == State.READY) {
            if (!expired) {
                openReady(version, entry, server, entry.prepareQuota());
            }
        } else if (state == State.ENABLED) {
            ClaimEntry confirmed = currentEntry(version);
            if (confirmed != null && confirmed.entryState() == ActivityEntryState.REBUILDING) {
                invalidateContinuity(version);
            }
        } else if (state == State.PAUSED) {
            pauseForInspection(version);
        } else {
            invalidateContinuity(version);
        }
    }

    /**
     * 排清后从同一快照核实库存，分步清理旧版，再由条件更新授予唯一一次 Redis 准备权限。
     * @param version 尚未授权准备的目标版
     * @param entry 主库目标窗口与基线
     * @param server 目标实例
     * @param expired 领取已经截止时为真
     * @throws ResultUnavailableException 无法确认旧版回收或新版本准备
     */
    private void prepareNewVersion(ActivityVersion version, ClaimEntry entry, String server, boolean expired)
            throws ResultUnavailableException {
        Long remaining = remainingAfterDrain(version, server);
        if (remaining == null) {
            return;
        }
        if (version.reservationVersion() > 1 && !cleanRetired(version, server)) {
            return;
        }
        if (expired || activities.authorizeRedisPrepare(version, server, remaining) == 0) {
            return;
        }
        if (versions.prepareIfAbsent(version, server, remaining, entry.claimWindow())) {
            openReady(version, entry, server, remaining);
        } else {
            invalidateContinuity(version);
        }
    }

    /**
     * 用主库同一快照核对活动版本、较早待处理记录、桶数及库存守恒。
     * @param version 当前正在重建的目标版
     * @param server 目标版实例基线
     * @return 排清并核实后的总余量，前提仍待核实时为 null
     */
    private Long remainingAfterDrain(ActivityVersion version, String server) {
        return reads.execute(status -> {
            ClaimEntry current = currentEntry(version);
            if (current == null || current.entryState() != ActivityEntryState.REBUILDING || current.prepareAuthorized()
                    || !server.equals(current.redisServerId())
                    || requests.countPendingBeforeVersion(version.activityId(), version.reservationVersion()) != 0) {
                return null;
            }
            var configuration = activities.findById(version.activityId()).orElseThrow().configuration();
            var stock = activities.readRecoveryStock(version.activityId());
            if (stock.buckets() != configuration.bucketCount() || stock.available() > configuration.totalQuantity()
                    || stock.granted() != configuration.totalQuantity() - stock.available()) {
                LOGGER.atError().addKeyValue("version", version).addKeyValue("stock", stock)
                        .addKeyValue("issued", configuration.totalQuantity()).log("主库库存核对不一致，暂缓恢复活动");
                return null;
            }
            return stock.available();
        });
    }

    /**
     * Redis 先阻止旧写入，再清理一页已有旧数据。命令结果未知时保留上一游标重做。
     * @param version 主库已排清的目标版
     * @param server 目标实例
     * @return 所有较早版本的数据均已清理时为真
     * @throws ResultUnavailableException Redis 封版或清理结果没有确认
     */
    private boolean cleanRetired(ActivityVersion version, String server) throws ResultUnavailableException {
        if (!versions.fenceBefore(version, server)) {
            return false;
        }
        CleanupProgress previous = cleanup.get(version.activityId());
        String from = previous != null && previous.version().equals(version) && server.equals(previous.server())
                ? previous.cursor()
                : "H:0";
        String next = versions.cleanBefore(version, server, from);
        if ("DONE".equals(next)) {
            cleanup.remove(version.activityId());
            return true;
        }
        cleanup.put(version.activityId(), new CleanupProgress(version, server, next));
        return false;
    }

    /**
     * 校验窗口后尝试主库开放。更新失败或回执未知由后续新读确认，Redis 只接收已证实开放的授权。
     * @param version Redis 已就绪的版本
     * @param entry 活动固定领取窗口
     * @param server 可信实例基线
     * @param quota 主库已经授权写入的初始名额
     * @throws ResultUnavailableException 未确认 Redis 启用结果
     */
    private void openReady(ActivityVersion version, ClaimEntry entry, String server, long quota)
            throws ResultUnavailableException {
        Instant now = clock.instant();
        if (now.isBefore(entry.claimWindow().start()) || !now.isBefore(entry.claimWindow().end())) {
            return;
        }
        if (!versions.matchesPreparation(version, server, quota, entry.claimWindow())) {
            invalidateContinuity(version);
            return;
        }
        activities.openPreparedVersion(version, server);
        ClaimEntry confirmed = currentEntry(version);
        if (confirmed != null && confirmed.entryState() == ActivityEntryState.OPEN
                && server.equals(confirmed.redisServerId())) {
            finishOpening(version, confirmed, server, versions.readState(version));
        }
    }

    /**
     * 按同版开放事实补启用。Redis 启用时原子复核准备授权，领取截止后仍处理连续性异常。
     * @param version 主库已开放的活动版本
     * @param entry 最近一次确认的主库开放记录
     * @param server 此版本的可信实例
     * @param state 同版 Redis 当前状态
     * @throws ResultUnavailableException 无法确认启用或暂停
     */
    private void finishOpening(ActivityVersion version, ClaimEntry entry, String server, State state)
            throws ResultUnavailableException {
        if (state == State.ENABLED) {
            return;
        }
        if (state == State.READY && entry.prepareAuthorized()) {
            if (!clock.instant().isBefore(entry.claimWindow().end())
                    || versions.enableIfReady(version, server, entry.prepareQuota(), entry.claimWindow())) {
                return;
            }
        }
        if (state == State.PAUSED || versions.readState(version) == State.PAUSED) {
            pauseForInspection(version);
        } else {
            invalidateContinuity(version);
        }
    }

    /**
     * 以主库当前版本判断迟到的恢复线程是否还有推进资格。
     * @param version 尝试推进的版本
     * @return 原版本仍是当前时的主库入口信息，否则为 null
     */
    private ClaimEntry currentEntry(ActivityVersion version) {
        return activities.findClaimEntry(version.activityId())
                .filter(entry -> entry.reservationVersion() == version.reservationVersion()).orElse(null);
    }

    /**
     * 一个进程已经确认的旧数据分页位置。重启后从头扫描，删除操作按原归属幂等。
     * @param version 目标活动版本
     * @param server 扫描的实际 Redis 实例
     * @param cursor 下一次扫描的位置
     */
    private record CleanupProgress(ActivityVersion version, String server, String cursor) {
    }
}
