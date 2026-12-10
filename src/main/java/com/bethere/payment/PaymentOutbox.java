package com.bethere.payment;

import java.math.BigDecimal;
import java.util.Collections;
import java.util.List;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/** 保存与实收原子提交的不可变事件，以及独立于业务履约的发布进度。 */
@Component
public class PaymentOutbox {
    /** 平台主库。 */
    private final JdbcClient db;
    /** 发布由同一事务提交后触发的本地信号。 */
    private final ApplicationEventPublisher events;
    /** 第一次从持久表补发的延期。 */
    private final BigDecimal firstCheck;
    /** 两次跨实例认领的最小间隔。 */
    private final BigDecimal retry;

    /**
     * 装配平台事件表及持久发布预算。
     * @param db 平台主库
     * @param events 提交后监听器注册入口
     * @param settings 扫描与延期配置
     */
    public PaymentOutbox(JdbcClient db, ApplicationEventPublisher events, PaymentOutboxSettings settings) {
        this.db = db;
        this.events = events;
        this.firstCheck = PaymentLedger.seconds(settings.firstCheckDelay(), "bethere.payment.outbox.first-check-delay");
        this.retry = PaymentLedger.seconds(settings.retryInterval(), "bethere.payment.outbox.retry-interval");
    }

    /**
     * 首次实收使用的本地提交信号。
     * @param event 已在当前事务插入的事实
     * @param source 首次实收裁决的来路
     * @param noticeId 通知先确认时的原通知号，其余来源为空
     */
    record Registered(PaymentConfirmed event, String source, String noticeId) {
    }

    /**
     * 在现有收款事务插入唯一事件并登记提交后通知。插入失败由调用方回滚整笔实收。
     * @param statement 已核实的渠道实收
     * @param source 首次裁决来源
     * @param noticeId 首次确认通知号，非通知入口为空
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public void register(ChannelProtocol.Statement statement, String source, String noticeId) {
        var event = new PaymentConfirmed(PaymentConfirmed.id(statement.paymentId()), 1, statement.orderId(),
                statement.paymentId(), statement.attemptId(), statement.transactionId(), statement.receivedCents(),
                statement.paidAt());
        db.sql("""
                INSERT INTO ticket_payment_outbox(event_id,event_type,event_version,payment_id,order_id,attempt_id,
                    transaction_id,received_cents,paid_at,created_at,next_publish_at)
                VALUES(?,?,?,?,?,?,?,?,?,UNIX_TIMESTAMP(NOW(6)),UNIX_TIMESTAMP(NOW(6))+?)
                """).params(event.eventId(), PaymentConfirmed.TAG, event.eventVersion(), event.paymentId(),
                event.orderId(), event.attemptId(), event.transactionId(), event.receivedCents(), event.paidAt(),
                firstCheck).update();
        events.publishEvent(new Registered(event, source, noticeId));
    }

    /**
     * 读取最早到期的待发布事实，每次限制扫描数量。
     * @param limit 最大读取条数
     * @return 供发送线程尝试认领的原始事件
     */
    List<PaymentConfirmed> due(int limit) {
        return db.sql("""
                SELECT event_id,event_version,order_id,payment_id,CONVERT(attempt_id USING utf8mb4) AS attempt_id,
                       transaction_id,received_cents,paid_at
                FROM ticket_payment_outbox WHERE published_at IS NULL AND next_publish_at<=UNIX_TIMESTAMP(NOW(6))
                ORDER BY next_publish_at,event_id LIMIT ?
                """).param(limit).query(PaymentConfirmed.class).list();
    }

    /**
     * 用一次条件提交取得进程间的重发资格，发送请求在这次连接释放后才启动。
     * @param eventId 原事件标识
     * @return 在本次重试窗口中获得发布权时为真
     */
    boolean claim(String eventId) {
        return db.sql("""
                UPDATE ticket_payment_outbox SET next_publish_at=UNIX_TIMESTAMP(NOW(6))+?
                WHERE event_id=? AND published_at IS NULL AND next_publish_at<=UNIX_TIMESTAMP(NOW(6))
                """).params(retry, eventId).update() == 1;
    }

    /**
     * 已收到 Broker 确认的原事件在一条短原子更新中标记完成。
     * @param ids 本批原事件标识
     * @return 成功变更的未发布记录数
     */
    int markPublished(List<String> ids) {
        String markers = String.join(",", Collections.nCopies(ids.size(), "?"));
        return db.sql("""
                UPDATE ticket_payment_outbox SET published_at=UNIX_TIMESTAMP(NOW(6)),next_publish_at=NULL
                WHERE published_at IS NULL AND event_id IN (
                """ + markers + ")").params(ids.toArray()).update();
    }

    /**
     * 留存本次发布失败原因，之前取得的延期仍生效。
     * @param eventId 原事件标识
     * @param cause 本地拒绝或 Broker 回执失败类型
     */
    void failed(String eventId, String cause) {
        db.sql("""
                UPDATE ticket_payment_outbox SET publish_failures=publish_failures+1,last_failure=?
                WHERE event_id=? AND published_at IS NULL
                """).params(cause, eventId).update();
    }
}
