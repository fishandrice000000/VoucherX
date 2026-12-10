package com.bethere.payment;

import com.bethere.messaging.ConsumerDataSource;
import java.io.IOException;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.concurrent.*;
import com.bethere.messaging.BusinessMessages;
import jakarta.annotation.PreDestroy;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

/** 从平台已提交记录恢复通知补投、到期关单与有界主动查单。 */
@Component
public class PaymentRecovery {
    /** 本场显式开启才注入的隔离实验探针。 */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.bethere.eval.ExperimentProbe experiment;

    /** 记录渠道通信失败的原号和阶段。 */
    private static final Logger LOG = LoggerFactory.getLogger(PaymentRecovery.class);
    /** 到期待办来源。 */
    private final JdbcClient db;
    /** 订单锁与到账裁决。 */
    private final PaymentLedger ledger;
    /** 通知及出票提交后发送。 */
    private final BusinessMessages messages;
    /** 平台到渠道的 HTTP。 */
    private final ChannelClient channel;
    /** 查与关共享调用许可。 */
    private final PaymentLookupGate lookup;
    /** 主动核实首次确认实收后，按来源计数。 */
    private final MeterRegistry meters;
    /** 仅覆盖本地业务读写的短事务。 */
    private final TransactionTemplate tx;
    /** 关单每轮处理量。 */
    private final int closeBatch;
    /** 通知重投批量。 */
    private final int noticeBatch;
    /** 两次通知补投的最小间隔。 */
    private final BigDecimal noticeRetry;
    /** 将网络等待移出调度线程。 */
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();

    /** 建立独立的恢复流程和共享调用预算。
     * @param db 平台主库
     * @param ledger 原订单裁决
     * @param messages MQ 发送入口
     * @param channel HTTP 渠道客户端
     * @param lookup 主动查关单持久租约和实例预算
     * @param manager 普通池事务管理器
     * @param settings 支付参数
     * @param meters 首次确认实收指标表
     * @param closeBatch 每轮处理到期订单数
     * @param noticeBatch 每轮补投通知数
     * @param noticeRetry 通知重新检查延时
     * @param closeScan 到期扫描周期
     * @param noticeScan 通知补投周期
     */
    public PaymentRecovery(JdbcClient db, PaymentLedger ledger, BusinessMessages messages, ChannelClient channel,
            PaymentLookupGate lookup, PlatformTransactionManager manager, PaymentSettings settings,
            MeterRegistry meters,
            @Value("${bethere.order.close.batch-size}") int closeBatch,
            @Value("${bethere.recovery.payment-notice.batch-size}") int noticeBatch,
            @Value("${bethere.recovery.payment-notice.retry-interval}") Duration noticeRetry,
            @Value("${bethere.order.close.scan-delay}") Duration closeScan,
            @Value("${bethere.recovery.payment-notice.scan-delay}") Duration noticeScan) {
        this.db = db;
        this.ledger = ledger;
        this.messages = messages;
        this.channel = channel;
        this.lookup = lookup;
        this.meters = meters;
        this.tx = new TransactionTemplate(manager);
        this.tx.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
        if (closeBatch <= 0 || noticeBatch <= 0) {
            throw new IllegalArgumentException(
                    "bethere.order.close.batch-size 和 bethere.recovery.payment-notice.batch-size 必须为正");
        }
        PaymentLedger.seconds(closeScan, "bethere.order.close.scan-delay");
        PaymentLedger.seconds(noticeScan, "bethere.recovery.payment-notice.scan-delay");
        this.closeBatch = closeBatch;
        this.noticeBatch = noticeBatch;
        this.noticeRetry = PaymentLedger.seconds(noticeRetry, "bethere.recovery.payment-notice.retry-interval");
        LOG.info("channel http={} reconcile={} closeBatch={} noticeBatch={} noticeRetry={}",
                settings.http(), settings.reconcile(), closeBatch, noticeBatch, noticeRetry);
    }

    /** 从已落库的通知独立扫描，取得发送许可并成功延期才补投。 */
    @Scheduled(fixedDelayString = "${bethere.recovery.payment-notice.scan-delay}")
    public void notices() {
        ConsumerDataSource.paymentRecovery(this::retryNotices);
    }

    /** 从付款池读取到期通知并按原号补投。 */
    private void retryNotices() {
        var ids = db
                .sql("""
                        SELECT notice_id FROM ticket_payment_notice WHERE status='PENDING' AND next_retry_at<=UNIX_TIMESTAMP(NOW(6))
                        ORDER BY next_retry_at LIMIT ?
                        """)
                .param(noticeBatch).query(String.class).list();
        for (String id : ids) {
            messages.retry(PaymentNotifications.KIND, id, () -> db.sql("""
                    UPDATE ticket_payment_notice SET next_retry_at=UNIX_TIMESTAMP(NOW(6))+?
                    WHERE notice_id=? AND status='PENDING' AND next_retry_at<=UNIX_TIMESTAMP(NOW(6))
                    """).params(noticeRetry, id).update() == 1);
        }
    }

    /** 到期仅触发原单关单裁决，曾经发出的付款仍须在渠道获得可信结论。 */
    @Scheduled(fixedDelayString = "${bethere.order.close.scan-delay}")
    public void closeExpired() {
        ConsumerDataSource.paymentRecovery(this::closeOrders);
    }

    /** 在付款池按原订单逐笔处理已到期订单。 */
    private void closeOrders() {
        var ids = db
                .sql("""
                        SELECT id FROM ticket_order WHERE status IN ('AWAITING_PAYMENT','PAYMENT_VERIFYING') AND payment_deadline<=UNIX_TIMESTAMP(NOW(6))
                        ORDER BY payment_deadline LIMIT ?
                        """)
                .param(closeBatch).query(Long.class).list();
        for (long id : ids) {
            ledger.cancel(id, null);
        }
    }

    /** 批量选择原 P，条件延期避免多实例同时发出同一项核实。 */
    @Scheduled(fixedDelayString = "${bethere.order.close.scan-delay}")
    public void reconcile() {
        ConsumerDataSource.paymentRecovery(this::claimVerifications);
    }

    /** 在付款池领取需主动核实的原单并提交给虚拟线程。 */
    private void claimVerifications() {
        var ids = db.sql("""
                SELECT order_id FROM ticket_payment WHERE next_verify_at<=UNIX_TIMESTAMP(NOW(6))
                AND (verify_lease_until IS NULL OR verify_lease_until<=UNIX_TIMESTAMP(NOW(6)))
                ORDER BY next_verify_at LIMIT ?
                """).param(closeBatch).query(Long.class).list();
        for (long id : ids) {
            var lease = lookup.acquire(id, false);
            if (lease == null) {
                continue;
            }
            try {
                var original = ledger.snapshot(id);
                if (original.nextVerifyAt() != null) {
                    executor.execute(() -> ConsumerDataSource.paymentRecovery(() -> {
                        try {
                            verify(original);
                        } finally {
                            lookup.release(lease, true);
                        }
                    }));
                    continue;
                }
            } catch (RuntimeException failure) {
                lookup.release(lease, false);
                throw failure;
            }
            lookup.release(lease, false);
        }
    }

    /** 已延期的原单在事务外调用渠道，再以最新订单锁核实其结果。
     * @param original 领取工作时已提交的原单
     */
    private void verify(PaymentLedger.Order original) {
        try {
            boolean close = "CLOSE_VERIFYING".equals(original.status());
            var receipt = close ? channel.call(original.paymentId(), original.binding(), "close")
                    : channel.call(original.paymentId(), null);
            if (receipt == null) {
                return;
            }
            boolean paid = Boolean.TRUE.equals(tx.execute(t -> {
                var o = ledger.lock(original.orderId());
                if (!ledger.apply(o, receipt, true)) {
                    return false;
                }
                db.sql("UPDATE ticket_payment_notice SET status='DONE' WHERE payment_id=? AND status='VERIFY'")
                        .param(o.paymentId()).update();
                // 主动核实旧冲突通知可能遇到早已结清的订单，一并结清其查单待办。
                if (!o.unsettled() || o.transactionId() != null) {
                    db.sql("UPDATE ticket_payment SET next_verify_at=NULL WHERE order_id=?").param(o.orderId())
                            .update();
                }
                return o.transactionId() == null && receipt.timelyPayment();
            }));
            if (paid) {
                meters.counter("bethere.payment.confirmed", "source", "reconcile").increment();
                if (experiment != null) {
                    experiment.event("payment_confirmed", "orderId", original.orderId(), "source", "reconcile");
                }
                messages.first("ISSUE_TICKET", Long.toString(original.orderId()));
            }
        } catch (IOException ex) {
            LOG.info("channel operation=verify payment={} result=unknown", original.paymentId());
        }
    }

    /** 停止主动核实线程。已经延期的原单会再次到期。 */
    @PreDestroy
    public void shutdown() {
        executor.shutdownNow();
    }
}
