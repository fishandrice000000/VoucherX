package com.bethere.payment;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;

/** 平台和渠道通过 HTTP 传递的金额单位为分，所有绝对时间均为 Unix 秒。 */
public interface ChannelProtocol {
    /**
     * 创建或核实支付单时必须匹配的不可变字段。
     * @param orderId 原票务订单
     * @param amountCents 成交金额
     * @param deadline 原单绝对付款截止
     */
    record Binding(long orderId, long amountCents, BigDecimal deadline) {
        /** 判断绑定是否在主库支持的有效范围内。
         * @return 正订单号、正金额和有效截止均满足时为真
         */
        public boolean valid() {
            return orderId > 0 && amountCents > 0 && deadline != null && deadline.signum() > 0
                    && deadline.stripTrailingZeros().scale() <= 9 && deadline.precision() - deadline.scale() <= 17;
        }
    }

    /**
     * 一次原交易的全额退款请求。
     * @param transactionId 渠道原实收交易号
     * @param amountCents 原实收分数
     */
    record Refund(String transactionId, long amountCents) {
    }

    /**
     * 渠道提交的支付单或付款尝试事实。
     * @param paymentId 支付单号
     * @param orderId 原订单
     * @param amountCents 原金额或实收金额
     * @param deadline 原付款截止
     * @param status 支付单结果 OPEN、PAID、CLOSED 或 REFUNDED
     * @param attemptId 对应尝试
     * @param attemptResult 对应尝试的结果
     * @param transactionId 原实收交易号
     * @param paidAt 渠道实收时刻
     * @param refundId 确认退款号
     * @param refundedAt 确认退款时刻
     * @param receivedCents 渠道资金账本的实际收款分数
     * @param refundedCents 渠道资金账本的实际退款分数
     */
    record Statement(String paymentId, long orderId, long amountCents, BigDecimal deadline, String status,
            String attemptId, String attemptResult, String transactionId, BigDecimal paidAt,
            String refundId, BigDecimal refundedAt, Long receivedCents, Long refundedCents) {
        /** 核对渠道与平台的不可变订单字段。
         * @param binding 平台或来访请求的原单事实
         * @return 三项字段完全匹配时为真
         */
        public boolean matches(Binding binding) {
            return binding != null && binding.deadline() != null && deadline != null && orderId == binding.orderId()
                    && amountCents == binding.amountCents() && deadline.compareTo(binding.deadline()) == 0;
        }

        /** 核实渠道没有报告任何收付款事实，矛盾回执仍需主动查原单。
         * @return 全部资金交易号、时刻及实际金额均为空时为真
         */
        public boolean unfunded() {
            return transactionId == null && paidAt == null && receivedCents == null
                    && refundId == null && refundedAt == null && refundedCents == null;
        }

        /** 检查持久关闭是否自洽。整单关单可能先于任何尝试到达，或发生于上一尝试已明确拒付之后。
         * @param whole 当前是否正在核实渠道整单事实
         * @return 关闭、尝试和资金字段均匹配时为真
         */
        public boolean confirmedClosed(boolean whole) {
            if (!"CLOSED".equals(status) || !unfunded()) {
                return false;
            }
            if (attemptId == null) {
                return whole && attemptResult == null;
            }
            return "CLOSED".equals(attemptResult) || (whole && "DECLINED".equals(attemptResult));
        }

        /** 核对按时足额的实收、尝试结果以及退款字段能否同时成立。
         * @return 资金字段完整且符合该整单状态时为真
         */
        public boolean timelyPayment() {
            if (!ChannelProtocol.validAttempt(attemptId)
                    || !("PAID".equals(attemptResult) || "ALREADY_PAID".equals(attemptResult))
                    || transactionId == null || transactionId.isBlank() || transactionId.length() > 36
                    || amountCents <= 0
                    || receivedCents == null || receivedCents != amountCents || !validTime(paidAt)
                    || deadline == null || paidAt.compareTo(deadline) >= 0) {
                return false;
            }
            if ("PAID".equals(status)) {
                return refundId == null && refundedAt == null && refundedCents == null;
            }
            return "REFUNDED".equals(status) && refundId != null && !refundId.isBlank() && refundId.length() <= 36
                    && !transactionId.equals(refundId) && validTime(refundedAt) && refundedAt.compareTo(paidAt) >= 0
                    && receivedCents.equals(refundedCents);
        }

    }

    /**
     * 渠道稳定通知与该次提交时固化的资金依据。
     * @param noticeId 通知编号
     * @param statement 该尝试提交时的渠道事实
     */
    record Notice(String noticeId, Statement statement) {
    }

    /**
     * 判断渠道时刻是否可以无损写入平台精确时间列。
     * @param time 渠道返回的 Unix 秒
     * @return 正数且符合十进制定点范围时为真
     */
    private static boolean validTime(BigDecimal time) {
        return time != null && time.signum() > 0 && time.stripTrailingZeros().scale() <= 9
                && (long) time.precision() - time.scale() <= 17;
    }

    /** 校验支付尝试号的 UTF-8 长度，保持精确重放。
     * @param value 客户端原号
     * @return 非空且可写入数据库时为真
     */
    static boolean validAttempt(String value) {
        return value != null && !value.isBlank() && value.getBytes(StandardCharsets.UTF_8).length <= 128;
    }
}
