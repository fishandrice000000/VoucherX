package com.bethere.mock;

import java.time.Instant;
import java.util.LinkedHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.databind.json.JsonMapper;

/** 将一次确实改变渠道裁决、传输或回调的故障记为可按原号核对的单行事件。 */
final class ChannelFaultHit {
    /** 归档脚本从固定标记之后解析 JSON。 */
    private static final Logger LOG = LoggerFactory.getLogger(ChannelFaultHit.class);
    /** 保证原号中的引号、换行等字符遵守 JSON 转义。 */
    private static final JsonMapper JSON = JsonMapper.builder().build();

    /** 故障点直接调用静态记录方法。 */
    private ChannelFaultHit() {
    }

    /** 保存本次实际命中的 UTC 时刻、类别和涉及的原号。
     * @param operation 付款、查单、关单、退款或回调动作
     * @param mode 实际执行的故障类型
     * @param paymentId 渠道支付单
     * @param attemptId 涉及的原付款尝试，无则为空
     * @param noticeId 涉及的原通知，无则为空
     */
    static void record(String operation, String mode, String paymentId, String attemptId, String noticeId) {
        var fields = new LinkedHashMap<String, String>();
        fields.put("time", Instant.now().toString());
        fields.put("operation", operation);
        fields.put("mode", mode);
        fields.put("paymentId", paymentId);
        if (attemptId != null) {
            fields.put("attemptId", attemptId);
        }
        if (noticeId != null) {
            fields.put("noticeId", noticeId);
        }
        LOG.info("BETHERE_FAULT_HIT {}", JSON.writeValueAsString(fields));
    }
}
