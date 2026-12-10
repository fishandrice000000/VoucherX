package com.bethere.payment;

import java.math.BigDecimal;

/**
 * 已提交的渠道实收事实。消息重发沿用相同标识、版本和金额。
 * @param eventId 稳定事件标识，同时是 Broker 消息键
 * @param eventVersion 消息契约版本
 * @param orderId 商家原票务订单
 * @param paymentId 平台原支付号
 * @param attemptId 实际成功的付款尝试
 * @param transactionId 渠道实收交易
 * @param receivedCents 实收分数
 * @param paidAt 渠道确认实收的 Unix 秒
 */
public record PaymentConfirmed(String eventId, int eventVersion, long orderId, String paymentId, String attemptId,
        String transactionId, long receivedCents, BigDecimal paidAt) {
    /** 订阅方用于识别已确认资金的标签。 */
    public static final String TAG = "PAYMENT_CONFIRMED";

    /**
     * 按支付号生成每次重投都使用的事件标识。
     * @param paymentId 平台登记的支付号
     * @return 版本演进时保持稳定的事件标识
     */
    public static String id(String paymentId) {
        return "payment-confirmed:" + paymentId;
    }
}
