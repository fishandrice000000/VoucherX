package com.bethere.payment;

import com.bethere.admission.CircuitBreaker;
import org.springframework.beans.factory.annotation.Qualifier;
import com.bethere.messaging.ConsumerDataSource;
import java.io.IOException;
import java.time.Duration;
import java.util.concurrent.*;
import jakarta.annotation.PreDestroy;
import org.slf4j.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

/** 从平台已提交记录执行到期关单与有界主动查单。 */
@Component
public class PaymentRecovery {
    /** 记录渠道通信失败的原号和阶段。 */
    private static final Logger LOG = LoggerFactory.getLogger(PaymentRecovery.class);
    /** 到期待办来源。 */
    private final JdbcClient db;
    /** 订单锁与到账裁决。 */
    private final PaymentLedger ledger;
    /** 整单事实和同步回执、通知共用的本机裁决。 */
    private final PaymentConfirmation confirmation;
    /** 平台到渠道的 HTTP。 */
    private final ChannelClient channel;
    /** 所有主动渠道调用共用的状态，开路时原查关义务保持到期。 */
    private final CircuitBreaker breaker;
    /** 查与关共享调用许可。 */
    private final PaymentLookupGate lookup;
    /** 仅覆盖本地业务读写的短事务。 */
    private final TransactionTemplate tx;
    /** 关单每轮处理量。 */
    private final int closeBatch;
    /** 将网络等待移出调度线程。 */
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();

    /** 建立独立的恢复流程和共享调用预算。
     * @param db 平台主库
     * @param ledger 原订单裁决
     * @param confirmation 已有收款事实的合并裁决
     * @param channel HTTP 渠道客户端
     * @param breaker 所有主动渠道调用的熔断器
     * @param lookup 主动查关单持久租约和实例预算
     * @param manager 普通池事务管理器
     * @param settings 支付参数
     * @param closeBatch 每轮处理到期订单数
     * @param closeScan 到期扫描周期
     */
    public PaymentRecovery(JdbcClient db, PaymentLedger ledger, PaymentConfirmation confirmation, ChannelClient channel,
            PaymentLookupGate lookup, PlatformTransactionManager manager, PaymentSettings settings,
            @Qualifier("paymentChannelBreaker") CircuitBreaker breaker,
            @Value("${bethere.order.close.batch-size}") int closeBatch,
            @Value("${bethere.order.close.scan-delay}") Duration closeScan) {
        this.db = db;
        this.ledger = ledger;
        this.confirmation = confirmation;
        this.channel = channel;
        this.breaker = breaker;
        this.lookup = lookup;
        this.tx = new TransactionTemplate(manager);
        this.tx.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
        if (closeBatch <= 0) {
            throw new IllegalArgumentException("bethere.order.close.batch-size 必须为正");
        }
        PaymentLedger.seconds(closeScan, "bethere.order.close.scan-delay");
        this.closeBatch = closeBatch;
        LOG.info("channel http={} reconcile={} closeBatch={}", settings.http(), settings.reconcile(), closeBatch);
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
        if (channel.configured()) {
            ConsumerDataSource.paymentRecovery(this::claimVerifications);
        }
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
                    executor.execute(() -> ConsumerDataSource.paymentRecovery(() -> verify(original, lease)));
                    continue;
                }
            } catch (RuntimeException failure) {
                lookup.release(lease, false);
                throw failure;
            }
            lookup.release(lease, false);
        }
    }

    /**
     * 已领取的原单使用共享渠道许可在事务外查关，再以最新订单锁核实结果。
     * @param original 领取工作时已提交的原单
     * @param lease 本轮持久租约及本机额度
     */
    private void verify(PaymentLedger.Order original, PaymentLookupGate.Lease lease) {
        long deadline = confirmation.deadline();
        boolean close = "CLOSE_VERIFYING".equals(original.status());
        String operation = close ? "close" : "lookup";
        boolean sent = false;
        try (var permit = breaker.tryAcquire().orElse(null)) {
            if (permit == null || permit.revoked()) {
                channel.deferred(operation);
                return;
            }
            ChannelProtocol.Statement receipt;
            try {
                sent = true;
                receipt = close ? channel.call(original.paymentId(), original.binding(), "close")
                        : channel.call(original.paymentId(), null);
            } catch (IOException ex) {
                permit.complete(false);
                LOG.info("channel operation={} payment={} result=unknown", operation, original.paymentId());
                return;
            }
            permit.complete(true);
            if (receipt != null) {
                confirmation.reconcile(original, receipt, deadline, executor, () -> settle(original.orderId(), receipt),
                        () -> resolveConfirmed(original.orderId(), receipt));
            }
        } finally {
            lookup.release(lease, sent);
        }
    }

    /**
     * 持原单锁核实整单回执，收款和相关查单结果共同提交。
     * @param id 查关单所用的原订单
     * @param receipt 渠道整单回执
     * @return 该事务核实到的成功付款进度，无匹配实收时为空
     */
    private PaymentLedger.Progress settle(long id, ChannelProtocol.Statement receipt) {
        return tx.execute(t -> {
            var o = ledger.lock(id);
            var result = ledger.apply(o, receipt, "RECONCILE", null);
            if (result.applied()) {
                resolve(o);
            }
            return result.paid();
        });
    }

    /**
     * 同步回执或通知先确认时，仍以最新原单完成本次主动核实的冲突待办。
     * @param id 查关单所用的原订单
     * @param receipt 渠道整单回执
     */
    private void resolveConfirmed(long id, ChannelProtocol.Statement receipt) {
        tx.executeWithoutResult(t -> {
            var o = ledger.lock(id);
            if (ledger.confirmedReceipt(o, receipt)) {
                resolve(o);
            }
        });
    }

    /**
     * 已持原单锁且有可信回执时完成通知的 VERIFY 待办，清除结清支付的查单起点。
     * @param o 本次事务锁定的原订单快照
     */
    private void resolve(PaymentLedger.Order o) {
        db.sql("UPDATE ticket_payment_notice SET status='DONE' WHERE payment_id=? AND status='VERIFY'")
                .param(o.paymentId()).update();
        if (!o.unsettled() || o.transactionId() != null) {
            db.sql("UPDATE ticket_payment SET next_verify_at=NULL WHERE order_id=?").param(o.orderId()).update();
        }
    }

    /** 停止主动核实线程。已经延期的原单会再次到期。 */
    @PreDestroy
    public void shutdown() {
        executor.shutdownNow();
    }
}
