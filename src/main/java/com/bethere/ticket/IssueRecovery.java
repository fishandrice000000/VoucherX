package com.bethere.ticket;

import java.math.BigDecimal;
import java.time.Duration;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import com.bethere.messaging.BusinessMessages;

/** 从已付待出票的订单补投原单号。正常首投与后台扫描共享发送许可。 */
@Component
public class IssueRecovery {
    /** 查询及条件延期使用平台普通池。 */
    private final JdbcTemplate jdbc;
    /** 消息首投和补投共用的熔断器。 */
    private final BusinessMessages messages;
    /** 每轮最多取得的到期订单数。 */
    private final int batch;
    /** 本轮补投后再次具备资格的间隔，单位秒。 */
    private final BigDecimal retrySeconds;

    /**
     * 装配待出票扫描器并核验部署预算。
     * @param jdbc 平台主库
     * @param messages 平台共用的发送入口
     * @param batch 每轮最多延期笔数
     * @param retry 同单两次延期的最短间隔
     * @param scan 相邻两轮扫描的间隔
     * @throws IllegalArgumentException 批量或时间间隔不为正
     */
    public IssueRecovery(JdbcTemplate jdbc, BusinessMessages messages,
            @Value("${bethere.recovery.issue-ticket.batch-size:64}") int batch,
            @Value("${bethere.recovery.issue-ticket.retry-interval:10s}") Duration retry,
            @Value("${bethere.recovery.issue-ticket.scan-delay:500ms}") Duration scan) {
        if (batch < 1 || !retry.isPositive() || !scan.isPositive()) {
            throw new IllegalArgumentException(
                    "bethere.recovery.issue-ticket.batch-size、retry-interval、scan-delay 须为正");
        }
        this.jdbc = jdbc;
        this.messages = messages;
        this.batch = batch;
        this.retrySeconds = BigDecimal.valueOf(retry.getSeconds()).add(BigDecimal.valueOf(retry.getNano(), 9));
    }

    /** 仅对到期仍未出票的订单提交延期，然后按同一订单号发送。 */
    @Scheduled(fixedDelayString = "${bethere.recovery.issue-ticket.scan-delay:500ms}")
    public void retryDue() {
        var orders = jdbc.queryForList("""
                SELECT id FROM ticket_order WHERE status='PAID_PENDING_ISSUE'
                    AND next_retry_at<=UNIX_TIMESTAMP(CURRENT_TIMESTAMP(6))
                ORDER BY next_retry_at,id LIMIT ?
                """, Long.class, batch);
        for (long order : orders) {
            messages.retry("ISSUE_TICKET", Long.toString(order), () -> jdbc.update("""
                    UPDATE ticket_order SET next_retry_at=UNIX_TIMESTAMP(CURRENT_TIMESTAMP(6))+?
                    WHERE id=? AND status='PAID_PENDING_ISSUE' AND next_retry_at<=UNIX_TIMESTAMP(CURRENT_TIMESTAMP(6))
                    """, retrySeconds, order) == 1);
        }
    }
}
