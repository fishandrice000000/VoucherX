package com.voucherx.redemption;

import com.voucherx.redemption.RedemptionController.RedeemRequest;

import tools.jackson.core.JacksonException;
import tools.jackson.core.JsonParser;
import tools.jackson.databind.DeserializationContext;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ValueDeserializer;

/** 按 JSON 中的原类型读取核销号和 64 位整数券号，保留原请求号。 */
public final class RedeemRequestDeserializer extends ValueDeserializer<RedeemRequest> {

    /** 由 Jackson 创建核销正文读取器。 */
    public RedeemRequestDeserializer() {
    }

    /**
     * 解析核销所需的两项业务参数，拒绝缺失的字段和不符合约定的字段类型。
     *
     * @param parser 核销请求正文的 JSON 解析器
     * @param context 用于报告解析失败的 Jackson 上下文
     * @return 原核销号和券号
     * @throws JacksonException 正文或字段类型不符合核销请求契约
     */
    @Override
    public RedeemRequest deserialize(JsonParser parser, DeserializationContext context) throws JacksonException {
        JsonNode body = context.readTree(parser);
        JsonNode requestNo = body.path("requestNo");
        JsonNode couponId = body.path("couponId");
        if (!body.isObject() || !requestNo.isString() || !couponId.isIntegralNumber() || !couponId.canConvertToLong()
                || couponId.longValue() < 1) {
            return context.reportInputMismatch(RedeemRequest.class, "核销请求须含字符串请求号和正整数券号");
        }
        return new RedeemRequest(requestNo.stringValue(), couponId.longValue());
    }
}
