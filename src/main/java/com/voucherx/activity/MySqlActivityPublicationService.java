package com.voucherx.activity;

import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.dao.RecoverableDataAccessException;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.TransactionSystemException;
import org.springframework.transaction.TransactionTimedOutException;
import org.springframework.transaction.UnexpectedRollbackException;
import org.springframework.transaction.support.TransactionTemplate;

import com.baomidou.mybatisplus.core.incrementer.DefaultIdentifierGenerator;
import com.voucherx.activity.PublishActivityResult.Problem;
import com.voucherx.activity.PublishActivityResult.Published;

/**
 * 在普通连接池中原子发布活动与库存桶。写事务结束后才确认首发或读取已提交的同号活动。
 */
@Service
final class MySqlActivityPublicationService implements ActivityPublicationService {

    /** 记录发布写入、提交或复查失败的阶段。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(MySqlActivityPublicationService.class);

    /** MySQL 活动表中按商家和原号唯一的索引名。 */
    private static final String PUBLISH_KEY = "uk_coupon_activity_merchant_publish";

    /** 活动名称允许的最大 Unicode 码点数。 */
    private static final int MAX_NAME_CODE_POINTS = 128;

    /** 单场活动允许的最大库存桶数。 */
    private static final int MAX_BUCKET_COUNT = 256;

    /** 一条插入语句覆盖的最大连续桶数。所有分块共享写事务。 */
    private static final int BUCKET_BATCH_SIZE = 64;

    /** 负责创建活动和读取同号胜者的 Mapper。 */
    private final CouponActivityMapper activities;

    /** 负责写入整场活动库存桶的 Mapper。 */
    private final StockBucketMapper buckets;

    /** 根据发布总量和桶号确定每桶初始额度。 */
    private final BucketPlan bucketPlan;

    /** 本进程使用的 MyBatis-Plus 活动 ID 生成器。 */
    private final DefaultIdentifierGenerator identifiers;

    /** 新建活动及全部桶的独立事务。 */
    private final TransactionTemplate writeTransaction;

    /** 在写事务退出后从同一主库读取新快照的只读事务。 */
    private final TransactionTemplate replayTransaction;

    /**
     * 将活动和库存 Mapper 放到普通池的事务边界内。
     *
     * @param activities 活动 Mapper
     * @param buckets 库存桶 Mapper
     * @param bucketPlan 分桶规则
     * @param transactionManager 管理普通连接池的事务管理器
     */
    MySqlActivityPublicationService(CouponActivityMapper activities, StockBucketMapper buckets, BucketPlan bucketPlan,
            PlatformTransactionManager transactionManager) {
        this.activities = activities;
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
     * @param command 已认证商家、本次入口到达时刻及原号配置
     * @return 已提交的活动或当前可以确认的拒绝和失败原因
     */
    @Override
    public PublishActivityResult publish(PublishActivityCommand command) {
        if (!validConfiguration(command.configuration())) {
            return Problem.INVALID_CONFIGURATION;
        }

        AtomicBoolean readyToCommit = new AtomicBoolean();
        try {
            return writeTransaction.execute(status -> {
                PublishActivityResult result = insertActivity(command, status);
                readyToCommit.set(result instanceof Published);
                return result;
            });
        } catch (RuntimeException failure) {
            if (readyToCommit.get() && !(failure instanceof UnexpectedRollbackException)) {
                LOGGER.atWarn().addKeyValue("merchant_id", command.merchantId())
                        .addKeyValue("publish_request_no", command.publishRequestNo()).setCause(failure)
                        .log("无法确认活动发布事务的提交结果");
                return Problem.OUTCOME_UNKNOWN;
            }
            if (failure instanceof DuplicateKeyException duplicate && isPublishKeyConflict(duplicate)) {
                return replay(command);
            }
            return handleFailure(command, "write", failure);
        }
    }

    /**
     * 校验名称、面额、总量、桶数和两个窗口。到达时刻只用于成功取得首发资格的请求。
     *
     * @param configuration 请求的固定活动配置
     * @return 配置完整且满足发布约束时为真
     */
    private boolean validConfiguration(ActivityConfiguration configuration) {
        String name = configuration.name();
        return name != null && !name.isBlank() && name.codePointCount(0, name.length()) <= MAX_NAME_CODE_POINTS
                && StandardCharsets.UTF_8.newEncoder().canEncode(name)
                && configuration.faceValueCents() > 0 && configuration.totalQuantity() > 0
                && configuration.bucketCount() >= 1 && configuration.bucketCount() <= MAX_BUCKET_COUNT
                && configuration.bucketCount() <= configuration.totalQuantity()
                && validWindow(configuration.claimWindow()) && validWindow(configuration.useWindow())
                && !configuration.claimWindow().end().isAfter(configuration.useWindow().end());
    }

    /**
     * 判断窗口是否有严格递增的两个端点。
     *
     * @param window 请求给出的领取窗口或使用窗口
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
    private PublishActivityResult insertActivity(PublishActivityCommand command, TransactionStatus status) {
        long activityId = identifiers.nextId(command);
        ActivityConfiguration configuration = command.configuration();
        activities.insert(new CouponActivity(activityId, command.merchantId(), command.publishRequestNo(),
                configuration, 1, ActivityEntryState.REBUILDING));

        // 由唯一键先裁决同号并发，截止后到达的重放仍能查回已提交事实。
        if (!command.arrivedAt().isBefore(configuration.claimWindow().end())) {
            status.setRollbackOnly();
            return Problem.INVALID_CONFIGURATION;
        }
        insertBuckets(activityId, configuration);
        return new Published(activityId, true);
    }

    /**
     * 按连续桶号分块插入初始余额，任一语句失败由外层事务整体回滚。
     *
     * @param activityId 同一事务中已插入的活动号
     * @param configuration 发布总量和固定桶数
     */
    private void insertBuckets(long activityId, ActivityConfiguration configuration) {
        int bucketCount = configuration.bucketCount();
        for (int start = 0; start < bucketCount; start += BUCKET_BATCH_SIZE) {
            int end = Math.min(start + BUCKET_BATCH_SIZE, bucketCount);
            List<StockBucket> batch = new ArrayList<>(end - start);
            for (int bucketNo = start; bucketNo < end; bucketNo++) {
                long initialQuantity = bucketPlan.initialQuantity(configuration.totalQuantity(), bucketCount, bucketNo);
                batch.add(new StockBucket(activityId, bucketNo, initialQuantity));
            }
            buckets.insertAll(batch);
        }
    }

    /**
     * 在新事务中读出同一商家原号的已提交活动并比较完整配置。
     *
     * @param command 触发原号冲突的发布请求
     * @return 原活动、配置冲突或暂时无法核实
     */
    private PublishActivityResult replay(PublishActivityCommand command) {
        Optional<CouponActivity> existing;
        try {
            existing = replayTransaction.execute(status -> activities.findByPublishRequest(command.merchantId(),
                    command.publishRequestNo()));
        } catch (RuntimeException failure) {
            return handleFailure(command, "replay", failure);
        }
        if (existing.isEmpty()) {
            LOGGER.atWarn().addKeyValue("merchant_id", command.merchantId())
                    .addKeyValue("publish_request_no", command.publishRequestNo()).log("发布号冲突后暂未查到胜者");
            return Problem.UNAVAILABLE;
        }
        CouponActivity activity = existing.orElseThrow();
        if (!activity.configuration().equals(command.configuration())) {
            return Problem.REQUEST_CONFLICT;
        }
        return new Published(activity.id(), false);
    }

    /**
     * 检查 MySQL 重复键异常报告的索引。活动主键和桶主键冲突由内部异常路径处理。
     *
     * @param duplicate 已回滚写事务报告的重复键错误
     * @return 错误来自商家与原发布号唯一键时为真
     */
    private boolean isPublishKeyConflict(DuplicateKeyException duplicate) {
        for (Throwable cause = duplicate; cause != null; cause = cause.getCause()) {
            if (cause instanceof SQLException sql && sql.getErrorCode() == 1062 && sql.getMessage() != null) {
                String message = sql.getMessage();
                return message.endsWith("'" + PUBLISH_KEY + "'") || message.endsWith("." + PUBLISH_KEY + "'");
            }
        }
        return false;
    }

    /**
     * 处理提交前的失败或重放复查失败。按原始数据库异常分类，记录事务退出时报告的异常。
     *
     * @param command 用于核对商家及原发布号的请求
     * @param stage 发生错误的发布阶段
     * @param failure 事务退出后报告的异常，可能同时保存写入和回滚两处原因
     * @return 暂时不可用时的服务结果
     * @throws IllegalStateException 已确认未提交，且失败属于内部错误
     */
    private PublishActivityResult handleFailure(PublishActivityCommand command, String stage,
            RuntimeException failure) {
        if (isTemporaryDatabaseFailure(failure)) {
            LOGGER.atWarn().addKeyValue("merchant_id", command.merchantId())
                    .addKeyValue("publish_request_no", command.publishRequestNo()).addKeyValue("stage", stage)
                    .setCause(failure).log("活动发布暂时不可用");
            return Problem.UNAVAILABLE;
        }
        LOGGER.atError().addKeyValue("merchant_id", command.merchantId())
                .addKeyValue("publish_request_no", command.publishRequestNo()).addKeyValue("stage", stage)
                .setCause(failure).log("活动发布遇到内部错误");
        throw new IllegalStateException("活动发布遇到内部错误", failure);
    }

    /**
     * 从 Spring 事务异常取回最先发生的错误，再识别临时数据访问故障和 JDBC 连接错误。
     * 回滚失败时，Spring 会单独记录原始业务异常并把它保存在事务异常中。
     *
     * @param failure 事务退出后报告的异常
     * @return 首因或其异常链表明数据库暂时不可用时为真
     */
    private boolean isTemporaryDatabaseFailure(RuntimeException failure) {
        Throwable original = failure instanceof TransactionSystemException transactionFailure
                ? transactionFailure.getOriginalException()
                : failure;
        for (Throwable cause = original; cause != null; cause = cause.getCause()) {
            if (cause instanceof TransientDataAccessException || cause instanceof RecoverableDataAccessException
                    || cause instanceof DataAccessResourceFailureException
                    || cause instanceof CannotCreateTransactionException
                    || cause instanceof TransactionTimedOutException) {
                return true;
            }
            if (cause instanceof SQLException sql) {
                String sqlState = sql.getSQLState();
                if (sqlState != null && sqlState.startsWith("08")) {
                    return true;
                }
            }
        }
        return false;
    }
}
