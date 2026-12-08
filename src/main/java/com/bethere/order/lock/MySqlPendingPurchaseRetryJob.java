package com.bethere.order.lock;

import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.support.TransactionTemplate;

import com.bethere.purchase.PurchaseRequestMapper;
import com.bethere.observation.PurchasePipelineMetrics;
import com.bethere.observation.PurchasePipelineMetrics.OperationalEvent;

/** 串行扫描已受理的到期申请，在确认推迟检查后才重发原号。 */
@Component
final class MySqlPendingPurchaseRetryJob implements PendingPurchaseRetryJob {
    /** 本场显式开启才注入的隔离实验探针。 */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.bethere.eval.ExperimentProbe experiment;

    /** 补发事务的结构化日志。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(MySqlPendingPurchaseRetryJob.class);
    /** 申请索引和到期更新。 */
    private final PurchaseRequestMapper requests;
    /** 与首投共用的原号发送方。 */
    private final OrderLockProducer producer;
    /** 补发的批量与等待配置。 */
    private final LockDeliveryProperties properties;
    /** 普通池中单独确认的延期事务。 */
    private final TransactionTemplate writes;
    /** 补发步骤及故障的计量入口。 */
    private final PurchasePipelineMetrics metrics;

    /**
     * 装配普通池和已有锁票发送方。
     * @param requests 申请查询和条件更新
     * @param producer 发送许可和投递
     * @param properties 恢复配置
     * @param manager 普通池事务管理器
     * @param metrics 补发指标
     */
    MySqlPendingPurchaseRetryJob(PurchaseRequestMapper requests, OrderLockProducer producer,
            LockDeliveryProperties properties, PlatformTransactionManager manager, PurchasePipelineMetrics metrics) {
        this.requests = requests;
        this.producer = producer;
        this.properties = properties;
        this.metrics = metrics;
        writes = new TransactionTemplate(manager);
        writes.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    }

    /** 按固定间隔安排一轮有界扫描。 */
    @Scheduled(fixedDelayString = "${bethere.purchase.delivery.scan-delay}")
    void scan() {
        if (properties.enabled()) {
            LOGGER.atDebug().addKeyValue("event", "purchase_retry_scan").log("开始查询到期待发申请");
            retryDue(properties.retryBatch());
            LOGGER.atDebug().addKeyValue("event", "purchase_retry_scan_end").log("本轮到期待发扫描结束");
        }
    }

    /**
     * 扫描一批到期号，确认更新时间后用取得的原许可发送。
     * @param limit 本轮正数批量上限
     */
    @Override
    public synchronized void retryDue(int limit) {
        for (UUID id : requests.findDue(limit)) {
            try {
                retry(id);
            } catch (DataAccessException | TransactionException failure) {
                metrics.recordEvent(OperationalEvent.RETRY_UPDATE_UNCONFIRMED);
                LOGGER.atWarn().addKeyValue("purchase_request_id", id).setCause(failure)
                        .log("补发延期未确认，本次保留原号待下一轮");
            }
        }
    }

    /**
     * 用绑定原号的许可完成一次补发，未取得已提交的延期结果时归还未用许可。
     * @param id 从主库扫描取得的申请号
     */
    private void retry(UUID id) {
        producer.tryAcquireSend(new OrderLockMessage(id)).ifPresent(permit -> {
            try (permit) {
                Integer changed = writes.execute(status -> requests.postponeIfDue(id, properties.retryInterval()));
                if (Integer.valueOf(1).equals(changed)) {
                    metrics.recordEvent(OperationalEvent.RETRY_SCHEDULED);
                    LOGGER.atInfo().addKeyValue("event", "purchase_retry_scheduled")
                            .addKeyValue("purchase_request_id", id)
                            .log("已确认推进下次检查时间，开始锁票补发");
                    if (experiment != null) {
                        experiment.event("retry_scheduled", "kind", "LOCK_ORDER", "businessId", id);
                    }
                    permit.send();
                }
            }
        });
    }
}
