package com.bethere.checkin;

import com.bethere.checkin.CheckInController.CheckInRequest;

import tools.jackson.core.JacksonException;
import tools.jackson.core.JsonParser;
import tools.jackson.databind.DeserializationContext;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ValueDeserializer;

/** 按 JSON 中的原类型读取验票号和 64 位整数票号，保留原请求号。 */
public final class CheckInRequestDeserializer extends ValueDeserializer<CheckInRequest> {

    /** 由 Jackson 创建验票正文读取器。 */
    public CheckInRequestDeserializer() {
    }

    /**
     * 解析验票所需的两项业务参数，拒绝缺失的字段和不符合约定的字段类型。
     *
     * @param parser 验票请求正文的 JSON 解析器
     * @param context 用于报告解析失败的 Jackson 上下文
     * @return 原验票号和票号
     * @throws JacksonException 正文或字段类型不符合验票请求契约
     */
    @Override
    public CheckInRequest deserialize(JsonParser parser, DeserializationContext context) throws JacksonException {
        JsonNode body = context.readTree(parser);
        JsonNode requestNo = body.path("requestNo");
        JsonNode ticketId = body.path("ticketId");
        if (!body.isObject() || !requestNo.isString() || !ticketId.isIntegralNumber() || !ticketId.canConvertToLong()
                || ticketId.longValue() < 1) {
            return context.reportInputMismatch(CheckInRequest.class, "验票请求须含字符串请求号和正整数票号");
        }
        return new CheckInRequest(requestNo.stringValue(), ticketId.longValue());
    }
}
