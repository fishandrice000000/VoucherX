package com.bethere.payment;

import static com.bethere.payment.ChannelProtocol.*;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.*;
import org.springframework.web.server.ResponseStatusException;
import tools.jackson.databind.ObjectMapper;

/** 先收悉未签名的渠道通知，再在消费事务按已登记的 P 核对资金。 */
@Service
public class NoticeLedger {
    /** 绑定收悉或消费事务的主库 SQL 入口。 */
    private final JdbcClient db;
    /** 原单锁及通用支付裁决。 */
    private final PaymentLedger ledger;
    /** 通知原文快照的编解码。 */
    private final ObjectMapper json;
    /** 是否允许已核实收款直接收悉匹配的成功通知。 */
    private final boolean fastAck;
    /** 首次通知补投延时。 */
    private final BigDecimal firstDelay;

    /** 连接支付确认与通知主表。
     * @param db 平台主库
     * @param ledger 支付账本
     * @param json 回调编解码
     * @param firstDelay 首次检查等待
     * @param settings 回调处理开关
     */
    public NoticeLedger(JdbcClient db, PaymentLedger ledger, ObjectMapper json,
            @Value("${bethere.recovery.payment-notice.first-check-delay}") Duration firstDelay,
            PaymentSettings settings) {
        this.db = db;
        this.ledger = ledger;
        this.json = json;
        this.fastAck = settings.callback().fastAck();
        this.firstDelay = PaymentLedger.seconds(firstDelay, "bethere.recovery.payment-notice.first-check-delay");
    }

    /** 保存一条通知或核对同号重放，冲突内容另存供主动查单。
     * @param n 渠道原通知
     * @return 可在事务提交后投递的原号，已核实原实收且无需首投时为空
     */
    @Transactional(isolation = Isolation.READ_COMMITTED)
    public String receive(Notice n) {
        if (n.statement() == null || !uuid(n.noticeId()) || !uuid(n.statement().paymentId())
                || n.statement().orderId() <= 0) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
        }
        if (fastAck && matchesConfirmed(n)) {
            return null;
        }
        String payload = json.writeValueAsString(n);
        db.sql("""
                INSERT INTO ticket_payment_notice(notice_id,payment_id,payload,status,received_at,next_retry_at)
                VALUES(?,?,?,'PENDING',UNIX_TIMESTAMP(NOW(6)),UNIX_TIMESTAMP(NOW(6))+?)
                ON DUPLICATE KEY UPDATE notice_id=ticket_payment_notice.notice_id
                """).params(n.noticeId(), n.statement().paymentId(), payload, firstDelay).update();
        String old = db.sql("SELECT CAST(payload AS CHAR) FROM ticket_payment_notice WHERE notice_id=?")
                .param(n.noticeId()).query(String.class).single();
        if (!json.readTree(old).equals(json.readTree(payload))) {
            db.sql("""
                    UPDATE ticket_payment_notice SET conflicting_payload=?,status='PENDING',next_retry_at=UNIX_TIMESTAMP(NOW(6))+?
                    WHERE notice_id=?
                    """)
                    .params(payload, firstDelay, n.noticeId()).update();
        }
        return n.noticeId();
    }

    /**
     * 在同一已提交快照内核对成功尝试、平台实收和订单归属。已存同号通知继续走原文冲突检查。
     * @param n 格式合法的原通知
     * @return 可安全跳过通知写入和投递时为真
     */
    private boolean matchesConfirmed(Notice n) {
        Statement s = n.statement();
        if (!"PAID".equals(s.status()) || !"PAID".equals(s.attemptResult()) || !s.timelyPayment()) {
            return false;
        }
        return db
                .sql("""
                        SELECT EXISTS(
                            SELECT 1 FROM ticket_payment p JOIN ticket_order o ON o.id=p.order_id
                            JOIN ticket_payment_attempt a ON a.payment_id=p.payment_id AND a.attempt_id=p.current_attempt
                            WHERE p.payment_id=? AND o.id=? AND p.current_attempt=? AND a.status='PAID'
                            AND p.confirmed_at IS NOT NULL AND p.possibly_sent AND p.next_verify_at IS NULL
                            AND p.amount_cents=? AND p.amount_cents=o.price_cents AND p.deadline=? AND p.deadline=o.payment_deadline
                            AND p.paid_at=? AND p.paid_at>=o.locked_at AND p.received_cents=?
                            AND BINARY p.transaction_id=BINARY ? AND BINARY a.reported_transaction=BINARY p.transaction_id
                            AND a.reported_paid_at=p.paid_at AND a.reported_received_cents=p.received_cents
                            AND NOT EXISTS (SELECT 1 FROM ticket_payment_notice WHERE notice_id=?)
                        )
                        """)
                .params(s.paymentId(), s.orderId(), s.attemptId(), s.amountCents(), s.deadline(), s.paidAt(),
                        s.receivedCents(), s.transactionId(), n.noticeId())
                .query(Boolean.class).single();
    }

    /** 检查渠道生成的支付号和通知号是否合法。
     * @param id 原号
     * @return 符合 UUID 规范形式时为真
     */
    private boolean uuid(String id) {
        try {
            return id != null && UUID.fromString(id).toString().equals(id);
        } catch (IllegalArgumentException ex) {
            return false;
        }
    }

    /**
     * 一条等待投递或已完成的通知。
     * @param payload 渠道原文
     * @param conflict 同号冲突标记
     * @param status 本地处理进度
     */
    public record Row(String payload, boolean conflict, String status) {
    }

    /** 锁住原通知并在同一事务内完成原单收款确认。
     * @param notice 通知号
     * @return 本事务刚确认实收的原订单，其他情况为空
     */
    @Transactional(isolation = Isolation.READ_COMMITTED)
    public Long consume(String notice) {
        var row = db.sql("""
                SELECT CAST(payload AS CHAR) AS payload,conflicting_payload IS NOT NULL AS conflict,status
                FROM ticket_payment_notice WHERE notice_id=? FOR UPDATE
                """).param(notice).query(Row.class).optional().orElse(null);
        if (row == null || !"PENDING".equals(row.status())) {
            return null;
        }
        var s = json.readValue(row.payload(), Notice.class).statement();
        Long id = ledger.orderFor(s.paymentId());
        if (id == null) {
            id = db.sql("SELECT order_id FROM ticket_payment WHERE order_id=?").param(s.orderId()).query(Long.class)
                    .optional().orElse(null);
        }
        if (id == null) {
            db.sql("UPDATE ticket_payment_notice SET status='UNMATCHED',next_retry_at=NULL WHERE notice_id=?")
                    .param(notice).update();
            return null;
        }
        var o = ledger.lock(id);
        if (row.conflict() || !ledger.apply(o, s, false)) {
            // 只查平台已登记的 P，回调里的错误金额与归属不会推进订单。
            db.sql("UPDATE ticket_payment_notice SET payment_id=?,status='VERIFY',next_retry_at=NULL WHERE notice_id=?")
                    .params(o.paymentId(), notice).update();
            db.sql("UPDATE ticket_payment SET next_verify_at=COALESCE(next_verify_at,UNIX_TIMESTAMP(NOW(6))) WHERE order_id=?")
                    .param(id).update();
            return null;
        }
        db.sql("UPDATE ticket_payment_notice SET status='DONE',next_retry_at=NULL WHERE notice_id=?").param(notice)
                .update();
        if (o.transactionId() == null && s.timelyPayment()) {
            db.sql("UPDATE ticket_payment SET confirmation_notice_id=? WHERE order_id=?").params(notice, id).update();
            return id;
        }
        return null;
    }
}
