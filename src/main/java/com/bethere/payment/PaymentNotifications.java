package com.bethere.payment;

import com.bethere.messaging.*;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

/** Mock 专用的无签名回调，付款人的凭据不会赋予渠道身份。 */
@RestController
public class PaymentNotifications implements BusinessHandler {
    /** 本场显式开启才注入的隔离实验探针。 */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.bethere.eval.ExperimentProbe experiment;

    /** 付款通知消费和补投所用的 MQ 标签。 */
    static final String KIND = "PAYMENT_NOTICE";
    /** 平台收悉事务。 */
    private final NoticeLedger notices;
    /** 提交后投递通道。 */
    private final BusinessMessages messages;

    /** 组装通知接收和消费。
     * @param notices 平台通知表
     * @param messages 三类业务共享的发送通道
     */
    public PaymentNotifications(NoticeLedger notices, BusinessMessages messages) {
        this.notices = notices;
        this.messages = messages;
    }

    /** 持久收悉通知后按原号首投。
     * @param n 原号及渠道事实
     * @return 收悉结果
     */
    @PostMapping("/api/payment-notifications")
    public ResponseEntity<Void> receive(@RequestBody ChannelProtocol.Notice n) {
        String id = ConsumerDataSource.deliver(ConsumerDataSource.CALLBACK, () -> notices.receive(n));
        if (experiment != null) {
            experiment.event("notice_committed", "noticeId", id, "orderId", n.statement().orderId());
        }
        messages.first(KIND, id);
        return ResponseEntity.noContent().build();
    }

    /** 选择支付通知消息。
     * @return 通知类别
     */
    @Override
    public String kind() {
        return KIND;
    }

    /** 消费已落库通知，收款事务提交后再向出票消费者发送原 O。
     * @param id 原通知编号
     * @return 本地已取得可恢复裁决时为真
     */
    @Override
    public boolean handle(String id) {
        Long paid = notices.consume(id);
        if (paid != null) {
            if (experiment != null) {
                experiment.event("payment_confirmed", "orderId", paid, "noticeId", id);
            }
            messages.first("ISSUE_TICKET", paid.toString());
        }
        return true;
    }
}
