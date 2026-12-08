package com.bethere.session;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import com.bethere.session.TicketSessionMapper.PurchaseEntry;
import com.bethere.purchase.PurchaseRequest;
import com.bethere.purchase.PurchaseRequestMapper;
import com.bethere.common.ResultUnavailableException;
import com.bethere.reservation.PurchaseReservation;
import com.bethere.reservation.RedisReservationStore;

/** 将连续零名额信号合并为后台核查，分段解释占用。仅重复出现的未解释差异会触发场次暂停。 */
@Component
final class ZeroQuotaReview {
    /** 记录连续观察的余额和占用分类。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(ZeroQuotaReview.class);
    /** 本进程观察到的真实零名额拒绝，以场次编号合并。 */
    private final ConcurrentHashMap<Long, Signal> signals = new ConcurrentHashMap<>();
    /** 单场次当前的分段核查和上次完成的差异。 */
    private final ConcurrentHashMap<SessionVersion, Review> progress = new ConcurrentHashMap<>();
    /** 可信零名额页的取证入口。 */
    private final RedisReservationStore reservations;
    /** 核实主库各库存桶余额。 */
    private final StockBucketMapper stock;
    /** 区分待扣、已发与未归属条目。 */
    private final PurchaseRequestMapper requests;
    /** 判断连续拒绝持续时间的时钟。 */
    private final Clock clock;
    /** 相邻首末拒绝达到该时间才核查。 */
    private final Duration sustained;
    /** 最近没有新的拒绝达到该时间时，旧信号结束。 */
    private final Duration quietPeriod;
    /** 每次核查最多从 Redis 读取的占用数。 */
    private final int pageSize;
    /** 普通池每页占用分类所用的短快照。 */
    private final TransactionTemplate reads;

    /**
     * 配置活跃信号和后台抽查，Redis 读取与 SQL 事务分开执行。
     * @param reservations Redis 证据读取
     * @param stock 分桶库存 Mapper
     * @param requests 申请事实 Mapper
     * @param clock 服务时钟
     * @param manager 普通池事务管理器
     * @param sustained 首末零名额拒绝的最短间隔
     * @param quietPeriod 零名额信号的有效期限
     * @param pageSize 一次 Redis 读取的占用页长
     * @throws IllegalArgumentException 页长小于一或信号间隔配置无效
     */
    ZeroQuotaReview(RedisReservationStore reservations, StockBucketMapper stock, PurchaseRequestMapper requests,
            Clock clock, PlatformTransactionManager manager,
            @Value("${bethere.purchase.zero-quota-sustained}") Duration sustained,
            @Value("${bethere.purchase.zero-quota-quiet-period}") Duration quietPeriod,
            @Value("${bethere.purchase.zero-quota-page-size}") int pageSize) {
        if (pageSize < 1) {
            throw new IllegalArgumentException("零名额核查页长须为正数");
        }
        if (sustained.isNegative() || sustained.isZero() || quietPeriod.compareTo(sustained) <= 0) {
            throw new IllegalArgumentException("持续零名额信号间隔配置无效");
        }
        this.reservations = reservations;
        this.stock = stock;
        this.requests = requests;
        this.clock = clock;
        this.sustained = sustained;
        this.quietPeriod = quietPeriod;
        this.pageSize = pageSize;
        this.reads = new TransactionTemplate(manager);
        reads.setReadOnly(true);
        reads.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        reads.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);
    }

    /**
     * 记录一次真实零名额答复；超过静默时间或已经换版时重新开始计时。
     * @param version 本次明确答复的场次版本
     */
    void observe(SessionVersion version) {
        Instant now = clock.instant();
        signals.compute(version.sessionId(), (id, before) -> {
            if (before != null && before.version().reservationVersion() > version.reservationVersion()) {
                return before;
            }
            if (before != null && before.version().equals(version) && now.isBefore(before.last().plus(quietPeriod))) {
                return new Signal(version, before.first(), now);
            }
            return new Signal(version, now, now);
        });
    }

    /**
     * 场次暂停、换版或截止时丢弃该原版的未完成观察。
     * @param version 退出核查的原版
     */
    void forget(SessionVersion version) {
        signals.computeIfPresent(version.sessionId(),
                (id, signal) -> signal.version().equals(version) ? null : signal);
        progress.remove(version);
    }

    /**
     * 先给到期巡检机会，再以配置页长确认同一修订号的持有关系。两次完整观察仍有同一未解释差额才建议暂停。
     * @param version 仍开放的目标版
     * @param entry 主库入口状态和实例基线
     * @return 同版差额确认重复出现时为真
     * @throws ResultUnavailableException Redis 无法确认零名额持有情况
     */
    boolean hasUnexplainedQuota(SessionVersion version, PurchaseEntry entry) throws ResultUnavailableException {
        Signal signal = signals.get(version.sessionId());
        if (signal == null || !signal.version().equals(version)) {
            progress.remove(version);
            return false;
        }
        Instant now = clock.instant();
        if (!now.isBefore(signal.last().plus(quietPeriod)) || !now.isBefore(entry.saleWindow().end())) {
            forget(version);
            return false;
        }
        if (signal.last().isBefore(signal.first().plus(sustained)) || entry.redisServerId() == null) {
            return false;
        }
        Review before = progress.getOrDefault(version, new Review("", 0, Counts.EMPTY, null));
        var page = reservations.readZeroQuota(version, entry.redisServerId(), before.offset(), pageSize,
                before.revision()).orElse(null);
        if (page == null) {
            progress.remove(version);
            return false;
        }
        Observation observed = reads.execute(status -> new Observation(stock.sumRemaining(version.sessionId()),
                classify(page.held())));
        if (observed.remaining() == 0) {
            forget(version);
            return false;
        }
        Counts counts = before.counts().plus(observed.counts());
        if (counts.valid() >= observed.remaining()) {
            progress.remove(version);
            return false;
        }
        int next = Math.addExact(before.offset(), page.held().size());
        if (next < page.total()) {
            progress.put(version, new Review(page.revision(), next, counts, before.mismatch()));
            return false;
        }
        var mismatch = new Mismatch(page.revision(), observed.remaining(), counts);
        progress.put(version, new Review("", 0, Counts.EMPTY, mismatch));
        LOGGER.atInfo().addKeyValue("version", version).addKeyValue("observation", mismatch)
                .addKeyValue("observed_at", now).log("零名额仍有余额无法由有效占用解释");
        return mismatch.equals(before.mismatch());
    }

    /**
     * 在当前 MySQL 视图中核对 Redis 页的原号归属及状态。
     * @param held 已由 Redis 验证的持有关系
     * @return 各类持有关系的计数
     */
    private Counts classify(List<PurchaseReservation> held) {
        long valid = 0;
        long locked = 0;
        long terminal = 0;
        long mismatch = 0;
        for (PurchaseReservation reservation : held) {
            PurchaseRequest request = requests.findById(reservation.requestId()).orElse(null);
            if (request == null) {
                valid++;
            } else if (!request.reservation().equals(reservation)) {
                mismatch++;
            } else {
                switch (request.status()) {
                    case PENDING -> valid++;
                    case SUCCEEDED -> locked++;
                    case CLOSED, FAILED -> terminal++;
                }
            }
        }
        return new Counts(valid, locked, terminal, mismatch);
    }

    /**
     * 保留连续观察的时间范围。
     * @param version 报告信号的原版本
     * @param first 本次连续信号首次拒绝的时刻
     * @param last 最近拒绝的时刻
     */
    private record Signal(SessionVersion version, Instant first, Instant last) {
    }

    /**
     * 本轮 Redis 分页和上轮完全核实的差异。
     * @param revision 本轮要求保持的 Redis 修订号
     * @param offset 下一页起点
     * @param counts 已核对各页的分类计数
     * @param mismatch 上一次完整观察的差异，首轮为空
     */
    private record Review(String revision, int offset, Counts counts, Mismatch mismatch) {
    }

    /**
     * 本页主库快照取得的余额及分类。
     * @param remaining 各桶总余额
     * @param counts 本页各类占用
     */
    private record Observation(long remaining, Counts counts) {
    }

    /**
     * 本轮在稳定 Redis 修订号下解释不了的观察结果。
     * @param revision Redis 占用目录的修订号
     * @param remaining 最后读取的库存桶总余额
     * @param counts 占用分类计数
     */
    private record Mismatch(String revision, long remaining, Counts counts) {
    }

    /**
     * 区分有效预占、已发待清、其他终态待清和主库归属不一致。
     * @param valid 主库查无或匹配待处理的有效占用数
     * @param locked 已锁票但 Redis 尚未清理的占用数
     * @param terminal 已关闭或业务失败的待清条目数
     * @param mismatch 主库已知归属不同的条目数
     */
    private record Counts(long valid, long locked, long terminal, long mismatch) {
        /** 分段核查的初始计数。 */
        private static final Counts EMPTY = new Counts(0, 0, 0, 0);

        /**
         * 合并同一 Redis 修订号下读取的两组条目。
         * @param page 本次新增检查的页
         * @return 累计分类数量
         */
        Counts plus(Counts page) {
            return new Counts(valid + page.valid, locked + page.locked, terminal + page.terminal,
                    mismatch + page.mismatch);
        }
    }
}
