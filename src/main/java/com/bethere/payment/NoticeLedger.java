package com.bethere.payment;

import static com.bethere.payment.ChannelProtocol.*;
import java.util.UUID;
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

    /**
     * 连接支付确认与通知审计表。
     * @param db 平台主库
     * @param ledger 支付账本
     * @param json 回调编解码
     */
    public NoticeLedger(JdbcClient db, PaymentLedger ledger, ObjectMapper json) {
        this.db = db;
        this.ledger = ledger;
        this.json = json;
    }

    /**
     * 校验无签名模拟渠道的基本请求形状。合法但资金冲突的通知仍须持久核实。
     * @param n 渠道原通知
     * @throws ResponseStatusException 通知号、支付号或订单号缺失或格式错误
     */
    void validate(Notice n) {
        if (n.statement() == null || !uuid(n.noticeId()) || !uuid(n.statement().paymentId())
                || n.statement().orderId() <= 0) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
        }
    }

    /**
     * 在同一已提交快照内核对成功尝试、平台实收和订单归属。已存同号通知继续走原文冲突检查。
     * @param n 格式合法的原通知
     * @return 可安全跳过通知写入时返回核实到的付款进度，其余情况为空
     */
    PaymentLedger.Progress matchesConfirmed(Notice n) {
        Statement s = n.statement();
        if (!"PAID".equals(s.status()) || !"PAID".equals(s.attemptResult()) || !s.timelyPayment()) {
            return null;
        }
        return db
                .sql("""
                        SELECT o.status FROM ticket_payment p JOIN ticket_order o ON o.id=p.order_id
                            JOIN ticket_payment_attempt a ON a.payment_id=p.payment_id AND a.attempt_id=p.current_attempt
                            WHERE p.payment_id=? AND o.id=? AND p.current_attempt=? AND a.status='PAID'
                            AND p.confirmed_at IS NOT NULL AND p.possibly_sent
                            AND p.amount_cents=? AND p.amount_cents=o.price_cents AND p.deadline=? AND p.deadline=o.payment_deadline
                            AND p.paid_at=? AND p.paid_at>=o.locked_at AND p.received_cents=?
                            AND BINARY p.transaction_id=BINARY ? AND BINARY a.reported_transaction=BINARY p.transaction_id
                            AND a.reported_paid_at=p.paid_at AND a.reported_received_cents=p.received_cents
                            AND NOT EXISTS (SELECT 1 FROM ticket_payment_notice WHERE notice_id=?)
                        """)
                .params(s.paymentId(), s.orderId(), s.attemptId(), s.amountCents(), s.deadline(), s.paidAt(),
                        s.receivedCents(), s.transactionId(), n.noticeId())
                .query(String.class).optional()
                .map(status -> new PaymentLedger.Progress(s.orderId(), s.paymentId(), s.attemptId(), "PAID", status,
                        s.transactionId()))
                .orElse(null);
    }

    /**
     * 共同裁决已核实资金事实时，核对本次通知号是否还须检查原文。
     * @param noticeId 渠道本次提交的通知号
     * @return 已有记录需要按通知原文核对时为真
     */
    boolean hasAuditEvidence(String noticeId) {
        return db.sql("SELECT EXISTS (SELECT 1 FROM ticket_payment_notice WHERE notice_id=?)")
                .param(noticeId).query(Boolean.class).single();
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
     * 通知是否能共享已提交的实收结论。
     */
    enum Result {
        FAST, CONFIRMED, DURABLE
    }

    /**
     * 本次通知的处理路径及由同一快照核实的已提交实收。
     * @param result 确认或收悉路径
     * @param paid 原尝试付款进度，仅在匹配实收时提供
     */
    record Account(Result result, PaymentLedger.Progress paid) {
        /** 已保存通知或核实义务，尚无可共享的实收。 */
        static final Account DURABLE = new Account(Result.DURABLE, null);
    }

    /**
     * 通知原文及当前审计处理进度。
     * @param paymentId 通知记录当前关联的支付号
     * @param payload 第一次见到该通知号时的原文
     * @param conflict 是否已记录同号冲突
     * @param status 当前处理进度
     */
    public record Row(String paymentId, String payload, boolean conflict, String status) {
    }

    /**
     * 原订单行锁内确认收款或保存异常通知。相同回调 ID 的资金冲突仍交给主动查单。
     * @param n 渠道通知
     * @param verifyOnly 首次裁决遇到数据库唯一冲突时只持久保存待核实记录
     * @return 当前事务已提交的确认或收悉路径
     */
    @Transactional(isolation = Isolation.READ_COMMITTED)
    public Account receive(Notice n, boolean verifyOnly) {
        var s = n.statement();
        String body = json.writeValueAsString(n);
        Long id = ledger.orderFor(s.paymentId());
        if (id == null) {
            id = db.sql("SELECT order_id FROM ticket_payment WHERE order_id=?").param(s.orderId()).query(Long.class)
                    .optional().orElse(null);
        }
        // 各资金路径先锁原订单，再写通知，避免稳定支付事实与冲突通知相互覆盖。
        var o = id == null ? null : ledger.lock(id);
        db.sql("""
                INSERT INTO ticket_payment_notice(notice_id,payment_id,payload,status,received_at)
                VALUES(?,?,?,'RECEIVED',UNIX_TIMESTAMP(NOW(6)))
                ON DUPLICATE KEY UPDATE notice_id=ticket_payment_notice.notice_id
                """).params(n.noticeId(), s.paymentId(), body).update();
        var row = db.sql("""
                SELECT payment_id,CAST(payload AS CHAR) AS payload,conflicting_payload IS NOT NULL AS conflict,status
                FROM ticket_payment_notice WHERE notice_id=?
                """).param(n.noticeId()).query(Row.class).single();
        boolean conflict = !json.readTree(row.payload()).equals(json.readTree(body));
        if (conflict) {
            db.sql("UPDATE ticket_payment_notice SET conflicting_payload=? WHERE notice_id=?")
                    .params(body, n.noticeId()).update();
        }
        if (conflict || verifyOnly || row.conflict()) {
            String originalPayment = "RECEIVED".equals(row.status()) && o != null ? o.paymentId() : row.paymentId();
            markVerification(n.noticeId(), originalPayment);
            return Account.DURABLE;
        }
        if ("DONE".equals(row.status()) || "VERIFY".equals(row.status()) || "UNMATCHED".equals(row.status())) {
            return Account.DURABLE;
        }
        if (o == null) {
            db.sql("UPDATE ticket_payment_notice SET status='UNMATCHED',next_retry_at=NULL WHERE notice_id=?")
                    .param(n.noticeId()).update();
            return Account.DURABLE;
        }
        var settlement = ledger.apply(o, s, "NOTICE", n.noticeId());
        if (!settlement.applied()) {
            markVerification(n.noticeId(), o.paymentId());
            return Account.DURABLE;
        }
        db.sql("UPDATE ticket_payment_notice SET status='DONE',next_retry_at=NULL WHERE notice_id=?")
                .param(n.noticeId())
                .update();
        return settlement.paid() != null && "PAID".equals(s.status())
                ? new Account(Result.CONFIRMED, settlement.paid())
                : Account.DURABLE;
    }

    /**
     * 保存冲突证据与关联支付号的持久查单起点。
     * @param noticeId 通知原号
     * @param paymentId 原始通知核对到的支付号
     */
    private void markVerification(String noticeId, String paymentId) {
        if (ledger.orderFor(paymentId) == null) {
            db.sql("UPDATE ticket_payment_notice SET status='UNMATCHED',next_retry_at=NULL WHERE notice_id=?")
                    .param(noticeId).update();
            return;
        }
        db.sql("UPDATE ticket_payment_notice SET payment_id=?,status='VERIFY',next_retry_at=NULL WHERE notice_id=?")
                .params(paymentId, noticeId).update();
        db.sql("""
                UPDATE ticket_payment SET next_verify_at=COALESCE(next_verify_at,UNIX_TIMESTAMP(NOW(6)))
                WHERE payment_id=?
                """).param(paymentId).update();
    }
}
