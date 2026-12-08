package com.bethere.session;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.UnexpectedRollbackException;
import org.springframework.transaction.support.TransactionTemplate;

import com.baomidou.mybatisplus.core.incrementer.DefaultIdentifierGenerator;
import com.bethere.session.PublishSessionResult.Problem;
import com.bethere.session.PublishSessionResult.Published;
import com.bethere.common.MySqlFailures;

/**
 * 在普通连接池中原子发布场次与库存桶。写事务结束后才确认首发或读取已提交的同号场次。
 */
@Service
final class MySqlSessionPublicationService implements SessionPublicationService {

    /** 记录发布写入、提交或复查失败的阶段。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(MySqlSessionPublicationService.class);

    /** MySQL 场次表中按主办方和原号唯一的索引名。 */
    private static final String PUBLISH_KEY = "uk_ticket_session_organizer_publish";

    /** 场次名称允许的最大 Unicode 码点数。 */
    private static final int MAX_NAME_CODE_POINTS = 128;

    /** 只在首次发布时生效的分桶配置。 */
    private final PublicationInventorySettings inventory;

    /** 一条插入语句覆盖的最大连续桶数。所有分块共享写事务。 */
    private static final int BUCKET_BATCH_SIZE = 64;

    /** 负责创建场次和读取同号胜者的 Mapper。 */
    private final TicketSessionMapper sessions;

    /** 负责写入整场场次库存桶的 Mapper。 */
    private final StockBucketMapper buckets;

    /** 根据发布总量和桶号确定每桶初始额度。 */
    private final BucketPlan bucketPlan;

    /** 本进程使用的 MyBatis-Plus 场次 ID 生成器。 */
    private final DefaultIdentifierGenerator identifiers;

    /** 新建场次及全部桶的独立事务。 */
    private final TransactionTemplate writeTransaction;

    /** 在写事务退出后从同一主库读取新快照的只读事务。 */
    private final TransactionTemplate replayTransaction;

    /**
     * 将场次和库存 Mapper 放到普通池的事务边界内。
     *
     * @param inventory 当前发布使用的分桶配置
     * @param sessions 场次 Mapper
     * @param buckets 库存桶 Mapper
     * @param bucketPlan 分桶规则
     * @param transactionManager 管理普通连接池的事务管理器
     */
    MySqlSessionPublicationService(TicketSessionMapper sessions, StockBucketMapper buckets, BucketPlan bucketPlan,
            PlatformTransactionManager transactionManager, PublicationInventorySettings inventory) {
        this.inventory = inventory;
        this.sessions = sessions;
        this.buckets = buckets;
        this.bucketPlan = bucketPlan;
        this.identifiers = DefaultIdentifierGenerator.getInstance();
        this.writeTransaction = new TransactionTemplate(transactionManager);
        this.writeTransaction.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.replayTransaction = new TransactionTemplate(transactionManager);
        this.replayTransaction.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.replayTransaction.setReadOnly(true);
    }

    /**
     * 检查固定配置并尝试写入。发布号唯一键冲突时，在事务回滚后比对胜者配置。
     * 提交可能已生效时保留未知结果，确认未提交时按原始故障给出答复。
     *
     * @param command 已认证主办方、本次入口到达时刻及原号配置
     * @return 已提交的场次或当前可以确认的拒绝和失败原因
     */
    @Override
    public PublishSessionResult publish(PublishSessionCommand command) {
        if (!validConfiguration(command.configuration())) {
            return Problem.INVALID_CONFIGURATION;
        }

        AtomicBoolean readyToCommit = new AtomicBoolean();
        try {
            return writeTransaction.execute(status -> {
                PublishSessionResult result = insertSession(command, status);
                readyToCommit.set(result instanceof Published);
                return result;
            });
        } catch (RuntimeException failure) {
            if (readyToCommit.get() && !(failure instanceof UnexpectedRollbackException)) {
                LOGGER.atWarn().addKeyValue("organizer_id", command.organizerId())
                        .addKeyValue("publish_request_no", command.publishRequestNo()).setCause(failure)
                        .log("无法确认场次发布事务的提交结果");
                return Problem.OUTCOME_UNKNOWN;
            }
            if (failure instanceof DuplicateKeyException duplicate
                    && MySqlFailures.isDuplicateKey(duplicate, PUBLISH_KEY)) {
                return replay(command);
            }
            return handleFailure(command, "write", failure);
        }
    }

    /**
     * 校验名称、票价、总量、桶数和两个窗口。到达时刻只用于成功取得首发资格的请求。
     *
     * @param configuration 请求的固定场次配置
     * @return 配置完整且满足发布约束时为真
     */
    private boolean validConfiguration(SessionConfiguration configuration) {
        String name = configuration.name();
        return name != null && !name.isBlank() && name.codePointCount(0, name.length()) <= MAX_NAME_CODE_POINTS
                && StandardCharsets.UTF_8.newEncoder().canEncode(name)
                && configuration.priceCents() > 0 && configuration.totalQuantity() > 0
                && configuration.bucketCount() >= 1
                && configuration.bucketCount() <= configuration.totalQuantity()
                && validWindow(configuration.saleWindow()) && validWindow(configuration.admissionWindow())
                && !configuration.saleWindow().end().isAfter(configuration.admissionWindow().end());
    }

    /**
     * 判断窗口是否有严格递增的两个端点。
     *
     * @param window 请求给出的售票窗口或入场窗口
     * @return 窗口存在且开始早于结束时为真
     */
    private boolean validWindow(TimeWindow window) {
        return window != null && window.start() != null && window.end() != null
                && window.start().isBefore(window.end());
    }

    /**
     * 先竞争原号，再检查取得首发资格的请求是否已截止。在同一事务内写齐桶。
     *
     * @param command 本次发布请求
     * @param status 当前写事务，可在已截止时标记回滚
     * @return 可在提交后使用的首发结果，或回滚后返回的截止错误
     */
    private PublishSessionResult insertSession(PublishSessionCommand command, TransactionStatus status) {
        long sessionId = identifiers.nextId(command);
        SessionConfiguration configuration = command.configuration();
        sessions.insert(new TicketSession(sessionId, command.organizerId(), command.publishRequestNo(),
                configuration, 1, SessionEntryState.REBUILDING, command.defaultedBuckets()));

        // 由唯一键先裁决同号并发，截止后到达的重放仍能查回已提交事实。
        if (configuration.bucketCount() > inventory.maxBucketCount()
                || !command.arrivedAt().isBefore(configuration.saleWindow().end())) {
            status.setRollbackOnly();
            return Problem.INVALID_CONFIGURATION;
        }
        insertBuckets(sessionId, configuration);
        return new Published(sessionId, true);
    }

    /**
     * 按连续桶号分块插入初始余额，任一语句失败由外层事务整体回滚。
     *
     * @param sessionId 同一事务中已插入的场次号
     * @param configuration 发布总量和固定桶数
     */
    private void insertBuckets(long sessionId, SessionConfiguration configuration) {
        int bucketCount = configuration.bucketCount();
        for (int start = 0; start < bucketCount;) {
            int end = start + Math.min(BUCKET_BATCH_SIZE, bucketCount - start);
            List<StockBucket> batch = new ArrayList<>(end - start);
            for (int bucketNo = start; bucketNo < end; bucketNo++) {
                long initialQuantity = bucketPlan.initialQuantity(configuration.totalQuantity(), bucketCount, bucketNo);
                batch.add(new StockBucket(sessionId, bucketNo, initialQuantity));
            }
            buckets.insertAll(batch);
            start = end;
        }
    }

    /**
     * 在新事务中读出同一主办方原号的已提交场次并比较完整配置。
     *
     * @param command 触发原号冲突的发布请求
     * @return 原场次、配置冲突或暂时无法核实
     */
    private PublishSessionResult replay(PublishSessionCommand command) {
        Optional<TicketSession> existing;
        try {
            existing = replayTransaction.execute(status -> sessions.findByPublishRequest(command.organizerId(),
                    command.publishRequestNo()));
        } catch (RuntimeException failure) {
            return handleFailure(command, "replay", failure);
        }
        if (existing.isEmpty()) {
            LOGGER.atWarn().addKeyValue("organizer_id", command.organizerId())
                    .addKeyValue("publish_request_no", command.publishRequestNo()).log("发布号冲突后暂未查到胜者");
            return Problem.UNAVAILABLE;
        }
        TicketSession session = existing.orElseThrow();
        SessionConfiguration requested = command.configuration();
        if (command.defaultedBuckets() && session.defaultedBuckets()) {
            requested = requested.withBucketCount(session.configuration().bucketCount());
        }
        if (!session.configuration().equals(requested)) {
            return Problem.REQUEST_CONFLICT;
        }
        return new Published(session.id(), false);
    }

    /**
     * 处理提交前的失败或重放复查失败。按原始数据库异常分类，记录事务退出时报告的异常。
     *
     * @param command 用于核对主办方及原发布号的请求
     * @param stage 发生错误的发布阶段
     * @param failure 事务退出后报告的异常，可能同时保存写入和回滚两处原因
     * @return 暂时不可用时的服务结果
     * @throws IllegalStateException 已确认未提交，且失败属于内部错误
     */
    private PublishSessionResult handleFailure(PublishSessionCommand command, String stage,
            RuntimeException failure) {
        if (MySqlFailures.isTemporary(failure)) {
            LOGGER.atWarn().addKeyValue("organizer_id", command.organizerId())
                    .addKeyValue("publish_request_no", command.publishRequestNo()).addKeyValue("stage", stage)
                    .setCause(failure).log("场次发布暂时不可用");
            return Problem.UNAVAILABLE;
        }
        LOGGER.atError().addKeyValue("organizer_id", command.organizerId())
                .addKeyValue("publish_request_no", command.publishRequestNo()).addKeyValue("stage", stage)
                .setCause(failure).log("场次发布遇到内部错误");
        throw new IllegalStateException("场次发布遇到内部错误", failure);
    }
}
