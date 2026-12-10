package com.bethere.ticket;

import java.math.BigDecimal;
import java.util.Objects;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import com.baomidou.mybatisplus.core.incrementer.DefaultIdentifierGenerator;
import com.bethere.messaging.BusinessHandler;
import com.bethere.payment.RefundSettlement;
import com.bethere.payment.PaymentConfirmed;
import tools.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.MeterRegistry;

/** 消费已确认收款的订单，在同一主库事务裁决出票或停止出票并登记全额退款。 */
@Service
public class TicketIssuance implements BusinessHandler {
    /** 本场显式开启才注入的隔离实验探针。 */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.bethere.eval.ExperimentProbe experiment;

    /** 当前出票事务的平台订单、资金及票据查询。 */
    private final JdbcTemplate jdbc;
    /** 一次锁单、出票或登记退款构成一个本地事务。 */
    private final TransactionTemplate tx;
    /** 解码 Broker 投递的版本化资金事实。 */
    private final ObjectMapper json;
    /** 在本事务中归还原桶并登记退款义务。 */
    private final RefundSettlement refunds;
    /** 仅在事务确认后累计实际出票量和资金确认至出票的时间。 */
    private final MeterRegistry meters;

    /**
     * 连接出票所需的平台服务。
     * @param jdbc 与默认事务管理器共享数据源的 SQL 入口
     * @param manager 管理同一池的事务管理器
     * @param refunds 原交易全额退款义务登记服务
     * @param meters 平台业务指标
     * @param json 支付事件编解码
     */
    public TicketIssuance(JdbcTemplate jdbc, PlatformTransactionManager manager, RefundSettlement refunds,
            MeterRegistry meters, ObjectMapper json) {
        this.jdbc = jdbc;
        this.tx = new TransactionTemplate(manager);
        this.refunds = refunds;
        this.meters = meters;
        this.json = json;
    }

    /** @return 已确认付款后交付的出票消息标签 */
    @Override
    public String kind() {
        return PaymentConfirmed.TAG;
    }

    /**
     * 核对事件标识和完整事实，然后以原订单最新状态裁决。重复交付可确认原结论。
     * @param id Broker 消息键
     * @param body 已提交支付事件的 JSON
     * @return 资金与出票或停止出票已有可信结果时为真
     */
    @Override
    public boolean handle(String id, String body) {
        var event = json.readValue(body, PaymentConfirmed.class);
        if (event == null || event.eventVersion() != 1 || event.paymentId() == null
                || !Objects.equals(id, event.eventId())
                || !PaymentConfirmed.id(event.paymentId()).equals(id)) {
            return false;
        }
        if (experiment != null && experiment.blockIssue(event.orderId(), id)) {
            return false;
        }
        return settle(event.orderId(), event);
    }

    /**
     * 扫描器仅选择主库中待履约的原单，直接调用同一裁决。
     * @param orderId 条件领取的原订单
     * @return 已有可信履约结论时为真
     */
    public boolean recover(long orderId) {
        return settle(orderId, null);
    }

    /**
     * 事务结束后记录实际变化和用途，重复处理不累计新票。
     * @param orderId 原订单号
     * @param event Broker 资金事实，独立巡检时为空
     * @return 已核实有效结论时为真
     */
    private boolean settle(long orderId, PaymentConfirmed event) {
        var result = Objects.requireNonNull(tx.execute(status -> decide(orderId, event)));
        if (result.elapsed() != null) {
            if (experiment != null) {
                experiment.event("ticket_issued", "orderId", orderId);
            }
            meters.counter("bethere.ticket.issued").increment();
            meters.timer("bethere.ticket.after.confirmation").record(result.elapsed().movePointRight(9).longValue(),
                    java.util.concurrent.TimeUnit.NANOSECONDS);
        }
        return result.confirmed();
    }

    /**
     * 先锁订单，再取得当前主库时间。插票与修改订单一起提交，库存已由锁票事务扣减。
     * @param orderId 原单号
     * @param event Broker 资金事实，直接巡检为空
     * @return 本次事务可确认的裁决与首发耗时
     * @throws IllegalStateException 已锁住订单却未成功记录票号
     */
    private Result decide(long orderId, PaymentConfirmed event) {
        var states = jdbc.queryForList("SELECT status FROM ticket_order WHERE id=? FOR UPDATE", String.class, orderId);
        if (states.isEmpty())
            return new Result(false, null);
        if (event != null && !matchesEvent(event)) {
            return new Result(false, null);
        }
        if (!"PAID_PENDING_ISSUE".equals(states.getFirst()))
            return new Result(true, null);
        // 支付、归还和出票均先锁同一订单。此时读出的实收及旧票不会被另一裁决改写。
        var paid = jdbc.query("""
                SELECT p.confirmed_at, s.admission_end FROM ticket_order o
                JOIN ticket_session s ON s.id=o.session_id JOIN ticket_payment p ON p.order_id=o.id
                WHERE o.id=? AND o.returned_at IS NULL AND o.ticket_id IS NULL AND p.transaction_id IS NOT NULL
                  AND p.confirmed_at IS NOT NULL AND p.received_cents=o.price_cents AND p.amount_cents=o.price_cents
                  AND p.deadline=o.payment_deadline AND p.paid_at>=o.locked_at AND p.paid_at<o.payment_deadline
                  AND NOT EXISTS(SELECT 1 FROM electronic_ticket e WHERE e.order_id=o.id)
                """, (rs, n) -> new Paid(rs.getBigDecimal(1), rs.getBigDecimal(2)), orderId);
        if (paid.isEmpty())
            return new Result(false, null);
        long ticket = DefaultIdentifierGenerator.getInstance().nextId(orderId);
        int inserted = jdbc.update("""
                INSERT INTO electronic_ticket(id,order_id,session_id,account_id,issued_at)
                SELECT ?,id,session_id,account_id,UNIX_TIMESTAMP(CURRENT_TIMESTAMP(6)) FROM ticket_order
                WHERE id=? AND UNIX_TIMESTAMP(CURRENT_TIMESTAMP(6)) < ?
                """, ticket, orderId, paid.getFirst().admissionEnd());
        if (inserted == 0) {
            refunds.register(orderId);
            return new Result(true, null);
        }
        if (jdbc.update(
                "UPDATE ticket_order SET status='ISSUED',ticket_id=?,next_retry_at=NULL WHERE id=? AND status='PAID_PENDING_ISSUE'",
                ticket, orderId) != 1) {
            throw new IllegalStateException("已插票但更新原订单失败");
        }
        var issued = jdbc.queryForObject("SELECT issued_at FROM electronic_ticket WHERE id=?", BigDecimal.class,
                ticket);
        return new Result(true, issued.subtract(paid.getFirst().confirmedAt()));
    }

    /**
     * 锁住原订单后，从与原收款原子写入的独立表核对全部不可变字段。
     * @param event 实际送达的原事件
     * @return 该消息的资金归属与原支付事实一致时为真
     */
    private boolean matchesEvent(PaymentConfirmed event) {
        if (event.attemptId() == null || event.transactionId() == null || event.paidAt() == null) {
            return false;
        }
        return Boolean.TRUE.equals(jdbc.queryForObject("""
                SELECT EXISTS(SELECT 1 FROM ticket_payment_outbox
                    WHERE event_id=? AND event_version=? AND order_id=? AND payment_id=?
                    AND attempt_id=? AND BINARY transaction_id=BINARY ? AND received_cents=? AND paid_at=?)
                """, Boolean.class, event.eventId(), event.eventVersion(), event.orderId(), event.paymentId(),
                event.attemptId(), event.transactionId(), event.receivedCents(), event.paidAt()));
    }

    /**
     * 已核实的收款和场次事实。
     * @param confirmedAt 平台确认实收的时刻
     * @param admissionEnd 订单关联场次的入场截止
     */
    private record Paid(BigDecimal confirmedAt, BigDecimal admissionEnd) {
    }

    /**
     * 供消息响应和提交后计量使用的结果。
     * @param confirmed 本次消息是否已有可信裁决
     * @param elapsed 首次出票相对平台确认收款的秒数
     */
    private record Result(boolean confirmed, BigDecimal elapsed) {
    }
}
