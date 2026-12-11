package com.bethere.payment;

import com.bethere.admission.CircuitBreaker;
import org.springframework.beans.factory.annotation.Qualifier;
import static com.bethere.payment.ChannelProtocol.*;
import com.bethere.messaging.ConsumerDataSource;
import java.io.IOException;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.Objects;
import com.bethere.order.OrderInventoryReturn;
import org.slf4j.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.*;
import org.springframework.transaction.support.TransactionTemplate;

/** 无法出票时登记原交易的全额退款，渠道确认后更新本地账本。 */
@Service
public class RefundSettlement {
    /** 退款按原支付单记录结果。 */
    private static final Logger LOG = LoggerFactory.getLogger(RefundSettlement.class);
    /** 原桶单次归还逻辑。 */
    private final OrderInventoryReturn inventory;
    /** 原单互斥和归属。 */
    private final PaymentLedger ledger;
    /** 平台库。 */
    private final JdbcClient db;
    /** 渠道 HTTP。 */
    private final ChannelClient channel;
    /** 退款与其他主动渠道操作共用的熔断器。 */
    private final CircuitBreaker breaker;
    /** 查询退款结果与主动查、关单共用额度。 */
    private final PaymentLookupGate lookup;
    /** 原单更新和本地退款结清同一事务。 */
    private final TransactionTemplate tx;
    /** 本批处理的原单上限。 */
    private final int batch;
    /** 同一原单的再次检查间隔。 */
    private final BigDecimal interval;

    /** 配置恢复扫描及平台本地事务。
     * @param inventory 库存返还服务
     * @param ledger 原订单锁和进度
     * @param db 绑定调用方事务的主库 SQL 入口
     * @param channel 渠道客户端
     * @param breaker 所有主动渠道调用的熔断器
     * @param lookup 与普通查、关单共享的持久租约及实例预算
     * @param manager 平台默认事务管理器
     * @param batch 每轮退款数
     * @param interval 再次核实间隔
     * @param delay 扫描周期
     */
    public RefundSettlement(OrderInventoryReturn inventory, PaymentLedger ledger, JdbcClient db,
            ChannelClient channel, PaymentLookupGate lookup, PlatformTransactionManager manager,
            @Qualifier("paymentChannelBreaker") CircuitBreaker breaker,
            @Value("${bethere.refund.batch-size}") int batch,
            @Value("${bethere.refund.retry-interval}") Duration interval,
            @Value("${bethere.refund.scan-delay}") Duration delay) {
        this.inventory = inventory;
        this.ledger = ledger;
        this.db = db;
        this.channel = channel;
        this.breaker = breaker;
        this.lookup = lookup;
        this.tx = new TransactionTemplate(manager);
        if (batch <= 0) {
            throw new IllegalArgumentException("bethere.refund.batch-size 必须为正");
        }
        PaymentLedger.seconds(delay, "bethere.refund.scan-delay");
        this.batch = batch;
        this.interval = PaymentLedger.seconds(interval, "bethere.refund.retry-interval");
    }

    /** 由已锁 O、核实入场截止且确认无电子票的出票事务调用。
     * @param orderId 已收款但不能履约的原订单
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public void register(long orderId) {
        if (!inventory.release(orderId, "PAID_PENDING_ISSUE", "REFUND_PENDING")) {
            return;
        }
        int n = db.sql("""
                INSERT INTO ticket_refund(order_id,payment_id,transaction_id,amount_cents,next_retry_at)
                SELECT order_id,payment_id,transaction_id,received_cents,UNIX_TIMESTAMP(NOW(6)) FROM ticket_payment
                WHERE order_id=? AND transaction_id IS NOT NULL AND received_cents=amount_cents
                """).param(orderId).update();
        if (n != 1) {
            throw new IllegalStateException("原订单缺少确认实收，无法登记全额退款");
        }
        db.sql("UPDATE ticket_order SET next_retry_at=NULL WHERE id=?").param(orderId).update();
    }

    /** 准备进行全额退款的原单。
     * @param orderId 订单号
     * @param paymentId 支付单号
     * @param transactionId 原收款交易
     * @param amountCents 原实收分数
     * @param attempts 此前可能已发出的次数
     */
    public record Due(long orderId, String paymentId, String transactionId, long amountCents, int attempts) {
    }

    /** 首次直接发起原单退款，回复未知时下次先查 P，已退即在本地结清。 */
    @Scheduled(fixedDelayString = "${bethere.refund.scan-delay}")
    public void scan() {
        if (channel.configured()) {
            ConsumerDataSource.paymentRecovery(this::scanRefunds);
        }
    }

    /** 在付款池扫描待执行退款并按原交易结清。 */
    private void scanRefunds() {
        var rows = db.sql("""
                SELECT r.order_id,r.payment_id,r.transaction_id,r.amount_cents,r.attempts FROM ticket_refund r
                JOIN ticket_payment p ON p.order_id=r.order_id
                WHERE r.next_retry_at<=UNIX_TIMESTAMP(NOW(6))
                AND (r.attempts=0 OR p.verify_lease_until IS NULL OR p.verify_lease_until<=UNIX_TIMESTAMP(NOW(6)))
                ORDER BY r.next_retry_at LIMIT ?
                """).param(batch).query(Due.class).list();
        for (var row : rows) {
            settle(row);
        }
    }

    /** 已发送过的退款先领取原 P 核实机会，许可不足时保持退款行到期且不增加尝试数。
     * @param row 到期的原单退款
     */
    private void settle(Due row) {
        PaymentLookupGate.Lease lease = row.attempts() > 0 ? lookup.acquire(row.orderId(), true) : null;
        if (row.attempts() > 0 && lease == null) {
            return;
        }
        try {
            String operation = lease == null ? "refund" : "lookup";
            Statement s;
            boolean sent = false;
            try (var permit = breaker.tryAcquire().orElse(null)) {
                if (permit == null || permit.revoked()) {
                    channel.deferred(operation);
                    return;
                }
                int claimed = db.sql("""
                        UPDATE ticket_refund SET next_retry_at=UNIX_TIMESTAMP(NOW(6))+?,attempts=attempts+1
                        WHERE order_id=? AND attempts=? AND next_retry_at<=UNIX_TIMESTAMP(NOW(6))
                        """).params(interval, row.orderId(), row.attempts()).update();
                if (claimed == 0) {
                    return;
                }
                if (permit.revoked()) {
                    db.sql("""
                            UPDATE ticket_refund SET next_retry_at=UNIX_TIMESTAMP(NOW(6)),attempts=?
                            WHERE order_id=? AND attempts=? AND refund_id IS NULL
                            """).params(row.attempts(), row.orderId(), row.attempts() + 1).update();
                    channel.deferred(operation);
                    return;
                }
                sent = true;
                s = call(row, permit, lease != null);
            } finally {
                if (lease != null) {
                    lookup.release(lease, sent);
                }
            }
            if (lease != null && (s == null || s.refundId() == null)) {
                try (var permit = breaker.tryAcquire().orElse(null)) {
                    if (permit == null || permit.revoked()) {
                        channel.deferred("refund");
                        return;
                    }
                    s = call(row, permit, false);
                }
            }
            Statement result = s;
            tx.executeWithoutResult(t -> {
                var o = ledger.lock(row.orderId());
                if (!"REFUND_PENDING".equals(o.status()) || result == null || !"REFUNDED".equals(result.status())
                        || !ledger.confirmedReceipt(o, result)
                        || !Objects.equals(result.paymentId(), row.paymentId())
                        || !Objects.equals(result.transactionId(), row.transactionId())
                        || !Objects.equals(result.refundedCents(), row.amountCents()) || result.refundId() == null
                        || result.refundedAt() == null) {
                    return;
                }
                db.sql("UPDATE ticket_refund SET refund_id=?,refunded_at=?,next_retry_at=NULL WHERE order_id=?")
                        .params(result.refundId(), result.refundedAt(), row.orderId()).update();
                db.sql("UPDATE ticket_order SET status='REFUNDED' WHERE id=?").param(row.orderId()).update();
            });
        } catch (IOException ex) {
            LOG.info("channel operation=refund payment={} result=unknown", row.paymentId());
        }
    }

    /**
     * 从实际发出的查单或退款取一次熔断样本。
     * @param row 定位原单和原交易的退款信息
     * @param permit 渠道许可
     * @param query 为真时只查原号资金事实
     * @return 渠道答复，可信查无时为空
     * @throws IOException 渠道结果未知或回执无法读取
     */
    private Statement call(Due row, CircuitBreaker.Permit permit, boolean query) throws IOException {
        try {
            Statement result = query ? channel.call(row.paymentId(), null)
                    : channel.call(row.paymentId(), new Refund(row.transactionId(), row.amountCents()), "refund");
            permit.complete(true);
            return result;
        } catch (IOException failure) {
            permit.complete(false);
            throw failure;
        }
    }
}
