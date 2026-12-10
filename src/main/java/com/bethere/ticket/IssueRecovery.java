package com.bethere.ticket;

import java.math.BigDecimal;
import java.time.Duration;
import com.bethere.eval.ExperimentProbe;
import com.bethere.messaging.ConsumerDataSource;
import com.bethere.messaging.ConsumerSettings;
import com.bethere.payment.PaymentConfirmed;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** 在出票资源直接恢复主库上超龄或临近截止的履约义务。 */
@Component
public class IssueRecovery {
    /** 按原号记录异常并继续本轮其他订单。 */
    private static final Logger LOG = LoggerFactory.getLogger(IssueRecovery.class);
    /** 从出票池读取待处理及认领原单。 */
    private final JdbcTemplate jdbc;
    /** 与 MQ 交付共用的出票裁决。 */
    private final TicketIssuance issuance;
    /** 共享模式使用普通池，隔离模式使用出票池。 */
    private final boolean isolated;
    /** 一轮最多尝试的原单数。 */
    private final int batch;
    /** 异常后再次获得资格的间隔。 */
    private final BigDecimal retrySeconds;
    /** 记录真实发生的独立履约恢复。 */
    @Autowired(required = false)
    private ExperimentProbe experiment;

    /**
     * 装配异常出票扫描并核验预算。
     * @param jdbc 平台主库
     * @param issuance 原订单事务裁决
     * @param consumers 进程订阅与数据库资源配置
     * @param batch 每轮最多处理单数
     * @param retry 同一订单异常后再次执行的间隔
     * @param scan 相邻两轮扫描间隔
     * @throws IllegalArgumentException 批量或时间间隔不为正
     */
    public IssueRecovery(JdbcTemplate jdbc, TicketIssuance issuance, ConsumerSettings consumers,
            @Value("${bethere.recovery.issue-ticket.batch-size}") int batch,
            @Value("${bethere.recovery.issue-ticket.retry-interval}") Duration retry,
            @Value("${bethere.recovery.issue-ticket.scan-delay}") Duration scan) {
        if (batch < 1 || !retry.isPositive() || !scan.isPositive()) {
            throw new IllegalArgumentException(
                    "bethere.recovery.issue-ticket.batch-size、retry-interval、scan-delay 须为正");
        }
        this.jdbc = jdbc;
        this.issuance = issuance;
        this.isolated = consumers.mode() == ConsumerSettings.Mode.ISOLATED;
        this.batch = batch;
        this.retrySeconds = BigDecimal.valueOf(retry.getSeconds()).add(BigDecimal.valueOf(retry.getNano(), 9));
    }

    /** 在与出票消费一致的数据库资源上选择待履约的超龄或临界订单。 */
    @Scheduled(fixedDelayString = "${bethere.recovery.issue-ticket.scan-delay}")
    public void retryDue() {
        if (isolated) {
            ConsumerDataSource.deliver(PaymentConfirmed.TAG, () -> {
                recover();
                return null;
            });
        } else {
            recover();
        }
    }

    /** 条件延期后逐单直接调用幂等出票，定时任务每个实例仅占一个工作线程。 */
    private void recover() {
        var orders = jdbc.queryForList("""
                SELECT id FROM ticket_order WHERE status='PAID_PENDING_ISSUE'
                    AND next_retry_at<=UNIX_TIMESTAMP(CURRENT_TIMESTAMP(6))
                ORDER BY next_retry_at,id LIMIT ?
                """, Long.class, batch);
        for (long order : orders) {
            try {
                if (jdbc.update("""
                        UPDATE ticket_order o JOIN ticket_session s ON s.id=o.session_id
                        SET o.next_retry_at=CASE WHEN s.admission_end>UNIX_TIMESTAMP(NOW(6))
                            THEN LEAST(UNIX_TIMESTAMP(NOW(6))+?,s.admission_end)
                            ELSE UNIX_TIMESTAMP(NOW(6))+? END
                        WHERE o.id=? AND o.status='PAID_PENDING_ISSUE' AND o.next_retry_at<=UNIX_TIMESTAMP(NOW(6))
                        """, retrySeconds, retrySeconds, order) == 1) {
                    boolean settled = issuance.recover(order);
                    if (experiment != null) {
                        experiment.event("issue_recovered", "orderId", order, "settled", settled);
                    }
                }
            } catch (RuntimeException failure) {
                LOG.warn("原订单履约恢复失败 orderId={}", order, failure);
            }
        }
    }
}
