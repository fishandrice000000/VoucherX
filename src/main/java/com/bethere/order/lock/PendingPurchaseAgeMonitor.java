package com.bethere.order.lock;

import java.time.Duration;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import com.bethere.purchase.PurchaseRequestMapper;
import com.bethere.observation.PurchasePipelineMetrics;
import com.bethere.observation.PurchasePipelineMetrics.OperationalEvent;

/** 独立于补发到期时间，按主库首次受理时刻观察最老待处理。 */
@Component
final class PendingPurchaseAgeMonitor {

    /** 记录超龄发现、恢复及采样失败。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(PendingPurchaseAgeMonitor.class);
    /** 主库查询入口。 */
    private final PurchaseRequestMapper requests;
    /** 告警年龄阈值。 */
    private final LockDeliveryProperties properties;
    /** 待处理年龄和告警发出次数。 */
    private final PurchasePipelineMetrics metrics;
    /** 已发现超龄待处理且主库尚未确认排清。 */
    private boolean overdue;

    /**
     * 接入主库及告警配置。
     * @param requests 最老待处理的主库查询
     * @param properties 锁票配置和告警时间
     * @param metrics 运行指标
     */
    PendingPurchaseAgeMonitor(PurchaseRequestMapper requests, LockDeliveryProperties properties,
            PurchasePipelineMetrics metrics) {
        this.requests = requests;
        this.properties = properties;
        this.metrics = metrics;
    }

    /** 读取最新年龄，并仅在超龄状态变化时告警或恢复。 */
    @Scheduled(fixedDelayString = "${bethere.purchase.delivery.age-sample-delay}")
    void sample() {
        if (!properties.enabled()) {
            return;
        }
        try {
            var oldest = requests.findOldestPending();
            Duration age = oldest.map(item -> Duration.ofMillis(item.ageMillis())).orElse(Duration.ZERO);
            metrics.recordOldestPending(age);
            boolean exceeded = oldest.isPresent() && age.compareTo(properties.pendingAlertAge()) >= 0;
            if (exceeded && !overdue) {
                metrics.recordEvent(OperationalEvent.PENDING_OVERDUE);
                LOGGER.atWarn().addKeyValue("event", "purchase_pending_overdue")
                        .addKeyValue("purchase_request_id", oldest.orElseThrow().requestId()).addKeyValue("age_ms",
                                age.toMillis())
                        .log("主库有待处理申请超过告警时限");
            } else if (!exceeded && overdue) {
                metrics.recordEvent(OperationalEvent.PENDING_AGE_RECOVERED);
                LOGGER.atInfo().addKeyValue("event", "purchase_pending_age_recovered").log("主库已排清超龄待处理申请");
            }
            overdue = exceeded;
        } catch (DataAccessException failure) {
            metrics.recordOldestPending(null);
            LOGGER.atWarn().setCause(failure).log("待处理年龄读取失败");
        }
    }
}
