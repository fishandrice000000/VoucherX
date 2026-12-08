package com.bethere.mock;

import static com.bethere.mock.ChannelProtocol.*;

import java.math.BigDecimal;
import java.util.Objects;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.web.server.ResponseStatusException;
import tools.jackson.databind.ObjectMapper;

/** 在独立渠道库按 P 行锁串行化付款、关闭与退款。 */
@Service
public class ChannelLedger {
    /** 渠道专用数据库。 */
    private final JdbcClient db;
    /** 以与 HTTP 一致的协议保存通知快照。 */
    private final ObjectMapper json;
    /** 支付单与已提交的最新尝试结果。 */
    private static final String READ = """
            SELECT p.payment_id,p.order_id,p.amount_cents,p.deadline,p.status,CONVERT(p.last_attempt USING utf8mb4) AS attempt_id,
                   a.result AS attempt_result,p.transaction_id,p.paid_at,p.refund_id,p.refunded_at,p.received_cents,p.refunded_cents
            FROM channel_payment p LEFT JOIN channel_attempt a
              ON a.payment_id=p.payment_id AND a.attempt_id=p.last_attempt WHERE p.payment_id=?
            """;

    /** 连接本进程自己的资金账本。
     * @param db 渠道数据库
     * @param json HTTP JSON 编解码器
     */
    public ChannelLedger(JdbcClient db, ObjectMapper json) {
        this.db = db;
        this.json = json;
    }

    /** 装载已提交的整单收付结果。
     * @param p 原支付号
     * @return 原订单的资金事实
     */
    public Statement query(UUID p) {
        return db.sql(READ).param(p.toString()).query(Statement.class).optional()
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));
    }

    /** 在同一支付单上裁决新尝试，在同一事务保存资金事实、尝试与待发送通知。
     * @param p 原支付号
     * @param a 原尝试号
     * @param binding 原订单绑定
     * @param decline 是否模拟明确拒付
     * @return 该次尝试的确定答复
     */
    @Transactional
    public Statement pay(UUID p, String a, Binding binding, boolean decline) {
        if (!ChannelProtocol.validAttempt(a)) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
        }
        Statement prior = bindAndLock(p, binding);
        String id = p.toString();
        String known = db.sql("SELECT result FROM channel_attempt WHERE payment_id=? AND attempt_id=?")
                .params(id, a).query(String.class).optional().orElse(null);
        if (known != null) {
            return attempt(prior, a, known);
        }
        BigDecimal now = now();
        String result;
        if (prior.transactionId() != null) {
            result = "ALREADY_PAID";
        } else if ("CLOSED".equals(prior.status()) || now.compareTo(binding.deadline()) >= 0) {
            result = "CLOSED";
            db.sql("UPDATE channel_payment SET status='CLOSED',last_attempt=? WHERE payment_id=?").params(a, id)
                    .update();
        } else if (decline) {
            result = "DECLINED";
            db.sql("UPDATE channel_payment SET last_attempt=? WHERE payment_id=?").params(a, id).update();
        } else {
            result = "PAID";
            db.sql("UPDATE channel_payment SET status='PAID',last_attempt=?,transaction_id=?,paid_at=?,received_cents=amount_cents WHERE payment_id=?")
                    .params(a, UUID.randomUUID().toString(), now, id).update();
        }
        db.sql("INSERT INTO channel_attempt(payment_id,attempt_id,result) VALUES(?,?,?)").params(id, a, result)
                .update();
        Statement outcome = attempt(query(p), a, result);
        String notice = UUID.randomUUID().toString();
        db.sql("INSERT INTO channel_notification(notice_id,payment_id,attempt_id,payload,next_send_at) VALUES(?,?,?,?,UTC_TIMESTAMP(6))")
                .params(notice, id, a, json.writeValueAsString(new Notice(notice, outcome))).update();
        if ("DECLINED".equals(result)) {
            // 本次新尝试的拒付与待回调一同提交后才记命中，重放已有尝试在前面已经返回。
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                /** 只有本次新拒付的事务已提交才有可核对的渠道事实。 */
                @Override
                public void afterCommit() {
                    ChannelFaultHit.record("pay", "DECLINE", id, a, notice);
                }
            });
        }
        return outcome;
    }

    /** 关闭未收款的原单，包括尚未收到付款命令的原单。
     * @param p 原支付号
     * @param binding 原订单绑定
     * @return 已关闭或已收款的事实
     */
    @Transactional
    public Statement close(UUID p, Binding binding) {
        Statement prior = bindAndLock(p, binding);
        if ("OPEN".equals(prior.status())) {
            db.sql("UPDATE channel_payment SET status='CLOSED' WHERE payment_id=?").param(p.toString()).update();
        }
        return query(p);
    }

    /** 退回原 P 的整笔实收；重放返回已确认退款交易。
     * @param p 原支付号
     * @param request 原交易与全额应退分数
     * @return 已退款的独立资金记录
     */
    @Transactional
    public Statement refund(UUID p, Refund request) {
        lock(p);
        Statement prior = query(p);
        if (prior.transactionId() == null || request.amountCents() != prior.amountCents()
                || !Objects.equals(request.transactionId(), prior.transactionId())) {
            throw new ResponseStatusException(HttpStatus.CONFLICT);
        }
        if (prior.refundId() == null) {
            db.sql("UPDATE channel_payment SET status='REFUNDED',refund_id=?,refunded_cents=received_cents,refunded_at=UNIX_TIMESTAMP(NOW(6)) WHERE payment_id=?")
                    .params(UUID.randomUUID().toString(), p.toString()).update();
        }
        return query(p);
    }

    /** 首次创建绑定，重复访问核对全部不可变字段。持有 P 的行锁直到命令提交。
     * @param p 原支付号
     * @param b 原订单绑定
     * @return 持锁读取的支付单
     */
    private Statement bindAndLock(UUID p, Binding b) {
        if (b == null || !b.valid()) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
        }
        db.sql("""
                INSERT INTO channel_payment(payment_id,order_id,amount_cents,deadline) VALUES(?,?,?,?)
                ON DUPLICATE KEY UPDATE payment_id=channel_payment.payment_id
                """).params(p.toString(), b.orderId(), b.amountCents(), b.deadline()).update();
        if (!lock(p) || !query(p).matches(b)) {
            throw new ResponseStatusException(HttpStatus.CONFLICT);
        }
        return query(p);
    }

    /** 取得已存在 P 的互斥行锁。
     * @param p 支付单号
     * @return 找到原单时为真
     */
    private boolean lock(UUID p) {
        return db.sql("SELECT payment_id FROM channel_payment WHERE payment_id=? FOR UPDATE")
                .param(p.toString()).query(String.class).optional().isPresent();
    }

    /** 读取该次裁决的渠道主库时刻。
     * @return Unix 秒，保留微秒精度
     */
    private BigDecimal now() {
        return db.sql("SELECT UNIX_TIMESTAMP(NOW(6))").query(BigDecimal.class).single();
    }

    /** 从持久尝试结果恢复当时的答复；迟到的旧拒付始终返回原拒付。
     * @param s 当前支付单
     * @param a 请求的尝试
     * @param result 尝试的固化结果
     * @return 对应尝试的结果
     */
    private Statement attempt(Statement s, String a, String result) {
        boolean paid = "PAID".equals(result) || "ALREADY_PAID".equals(result);
        String status = paid ? "PAID" : "CLOSED".equals(result) ? "CLOSED" : "OPEN";
        return new Statement(s.paymentId(), s.orderId(), s.amountCents(), s.deadline(), status, a, result,
                paid ? s.transactionId() : null, paid ? s.paidAt() : null, null, null, paid ? s.receivedCents() : null,
                null);
    }
}
