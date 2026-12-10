package com.bethere.eval;

import java.util.List;
import java.util.UUID;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Profile;
import org.springframework.web.bind.annotation.*;
import com.bethere.messaging.BusinessMessages;
import com.bethere.payment.PaymentConfirmed;
import com.bethere.order.lock.OrderLockProducer.SendResult;
import org.springframework.jdbc.core.simple.JdbcClient;

/** 隔离部署中供本场控制器选择目标、放行和重放消息的接口。 */
@RestController
@Profile("test")
@ConditionalOnProperty(name = "bethere.eval.probes", havingValue = "true")
@RequestMapping("/internal/eval")
final class ExperimentControl {
    /** 当前 JVM 的目标名册和消费者屏障。 */
    private final ExperimentProbe probe;
    /** 使用真实的发送端与 Broker。 */
    private final BusinessMessages messages;

    /** 取已保存的原事件供专用试次重放。 */
    private final JdbcClient db;

    /**
     * 装配实验控制器。
     * @param probe 当前试次探针
     * @param messages 已装配的支付事件生产者
     * @param db 本场平台数据源
     */
    ExperimentControl(ExperimentProbe probe, BusinessMessages messages, JdbcClient db) {
        this.probe = probe;
        this.messages = messages;
        this.db = db;
    }

    /**
     * 登记本场目标。
     * @param input 注入位置和原号
     */
    @PostMapping("/targets")
    void targets(@RequestBody Targets input) {
        probe.register(input.action(), input.ids());
    }

    /**
     * 放行某个原号的消费者。
     * @param id 购票原号
     */
    @PostMapping("/release/{id}")
    void release(@PathVariable UUID id) {
        probe.release(id);
    }

    /**
     * 用原业务键投递一次重放，返回 Broker 发送确认结果。
     * @param input 消息标签与原业务号
     * @return 已获发送确认时为真
     */
    @PostMapping("/replay")
    boolean replay(@RequestBody Replay input) {
        if (!PaymentConfirmed.TAG.equals(input.kind())) {
            throw new IllegalArgumentException("不支持的重放类型");
        }
        var event = db.sql("""
                SELECT event_id,event_version,order_id,payment_id,CONVERT(attempt_id USING utf8mb4) AS attempt_id,
                       transaction_id,received_cents,paid_at
                FROM ticket_payment_outbox WHERE event_id=?
                """).param(input.businessId()).query(PaymentConfirmed.class).single();
        return messages.sendPaymentConfirmed(event, false) == SendResult.CONFIRMED;
    }

    /**
     * 单次登记的目标名册。
     * @param action 故障种类
     * @param ids 原购票号
     */
    record Targets(String action, List<UUID> ids) {
    }

    /**
     * 定向重投请求。
     * @param kind 业务标签
     * @param businessId 稳定支付事件标识
     */
    record Replay(String kind, String businessId) {
    }
}
