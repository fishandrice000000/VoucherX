package com.bethere.payment;

import java.math.BigDecimal;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

/** 将主动支付查单、关单和未知退款查单的实例预算与原 P 的持久租约一起领取。 */
@Component
class PaymentLookupGate {
    /** 本场显式开启才注入的隔离实验探针。 */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.bethere.eval.ExperimentProbe experiment;

    /** 原支付单保存正在执行的租约和下一次可呼叫时间。 */
    private final JdbcClient db;
    /** 三种查关操作共同占用的本实例速率与在途数。 */
    private final ReconcileBudget budget;
    /** 调用完成后再次查询原 P 的最小间隔。 */
    private final BigDecimal interval;
    /** 占用者退出时，经过调用时限及重试间隔后允许接管。 */
    private final BigDecimal leaseDuration;

    /** 配置持久领取及实例共享额度。
     * @param db 平台主库
     * @param budget 查关调用共享预算
     * @param settings 渠道时限及重试配置
     */
    PaymentLookupGate(JdbcClient db, ReconcileBudget budget, PaymentSettings settings) {
        this.db = db;
        this.budget = budget;
        interval = PaymentLedger.seconds(settings.reconcile().retryInterval(),
                "bethere.payment.reconcile.retry-interval");
        leaseDuration = interval
                .add(PaymentLedger.seconds(settings.http().callTimeout(), "bethere.payment.http.call-timeout"));
    }

    /**
     * 已取得某个原 P 的呼叫机会。
     * @param orderId 与 P 一一关联的原订单号
     * @param token 本次调用唯一租约号
     */
    record Lease(long orderId, String token) {
    }

    /** 原号到期且无其他调用时，在独立语句中持久登记本次租约。未领取不会推进业务待办。
     * @param orderId 原订单
     * @param refund 是否处理已可能发出的退款
     * @return 本次租约，本地限额、其他持有者或业务状态阻止领取时为空
     */
    Lease acquire(long orderId, boolean refund) {
        long grantNs = 0;
        if (experiment != null) {
            var grant = budget.measuredAcquire();
            grantNs = grant.monoNs();
            experiment.event("reconcile_budget", "orderId", orderId, "refund", refund,
                    "grantNs", grant.monoNs(), "active", grant.active(), "reason", grant.reason());
            if (!grant.granted()) {
                return null;
            }
        } else if (!budget.acquire()) {
            return null;
        }
        boolean held = false;
        try {
            String token = UUID.randomUUID().toString();
            String due = refund ? """
                    AND EXISTS (SELECT 1 FROM ticket_refund r WHERE r.order_id=ticket_payment.order_id
                        AND r.attempts>0 AND r.next_retry_at<=UNIX_TIMESTAMP(NOW(6)))
                    """ : " AND next_verify_at<=UNIX_TIMESTAMP(NOW(6))";
            held = db.sql("""
                    UPDATE ticket_payment SET verify_lease=?,verify_lease_until=UNIX_TIMESTAMP(NOW(6))+?
                    WHERE order_id=? AND (verify_lease_until IS NULL OR verify_lease_until<=UNIX_TIMESTAMP(NOW(6)))
                    """ + due).params(token, leaseDuration, orderId).update() == 1;
            if (experiment != null) {
                experiment.event(held ? "reconcile_permit" : "reconcile_coalesced", "orderId", orderId,
                        "lease", token, "refund", refund, "grantNs", grantNs);
            }
            return held ? new Lease(orderId, token) : null;
        } finally {
            if (!held) {
                budget.release(false);
            }
        }
    }

    /** 实际发出后将本次完成时刻加重试间隔写回同一 P，过期旧租约不会覆盖接管者。
     * @param lease 本次领取
     * @param sent 本次是否实际呼叫了渠道
     */
    void release(Lease lease, boolean sent) {
        try {
            db.sql("""
                    UPDATE ticket_payment SET verify_lease=NULL,verify_lease_until=IF(?,UNIX_TIMESTAMP(NOW(6))+?,NULL),
                    next_verify_at=IF(? AND next_verify_at IS NOT NULL,GREATEST(next_verify_at,UNIX_TIMESTAMP(NOW(6))+?),next_verify_at)
                    WHERE order_id=? AND verify_lease=?
                    """)
                    .params(sent, interval, sent, interval, lease.orderId(), lease.token()).update();
        } finally {
            if (experiment != null) {
                experiment.event("reconcile_returned", "orderId", lease.orderId(), "lease", lease.token(), "sent",
                        sent);
            }
            budget.release(sent);
        }
    }
}
