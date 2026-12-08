package com.bethere.purchase;

import java.util.UUID;

import tools.jackson.core.JacksonException;
import tools.jackson.core.JsonParser;
import tools.jackson.databind.DeserializationContext;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ValueDeserializer;

/** 读取购票正文的原始字段，按 UUIDv4 和布尔类型解释提交意图。 */
public final class PurchaseSubmitRequestDeserializer extends ValueDeserializer<PurchaseController.SubmitRequest> {
    /** 供 Jackson 装配购票正文读取器。 */
    public PurchaseSubmitRequestDeserializer() {
    }

    /**
     * 校验原号及可选布尔标记，缺省标记进入普通提交。
     * @param parser 当前 JSON 解析器
     * @param context 用于报告请求格式错误
     * @return 已解析的用户提交
     * @throws JacksonException 正文结构或字段类型非法
     */
    @Override
    public PurchaseController.SubmitRequest deserialize(JsonParser parser, DeserializationContext context)
            throws JacksonException {
        JsonNode body = context.readTree(parser);
        if (!body.isObject() || !body.path("requestId").isString()) {
            return context.reportInputMismatch(PurchaseController.SubmitRequest.class, "缺少 UUIDv4 申请号");
        }
        JsonNode verify = body.path("verifyExistingReservation");
        if (!verify.isMissingNode() && !verify.isBoolean()) {
            return context.reportInputMismatch(PurchaseController.SubmitRequest.class, "核实标记须为布尔值");
        }
        try {
            return new PurchaseController.SubmitRequest(parseId(body.path("requestId").stringValue()),
                    verify.booleanValue(false));
        } catch (IllegalArgumentException invalid) {
            return context.reportInputMismatch(PurchaseController.SubmitRequest.class, "申请号须为 UUIDv4");
        }
    }

    /**
     * 核对数字版本、变体和完整文本格式，供两条 HTTP 路径共用。
     * @param raw HTTP 携带的原号文本
     * @return 经过校验的 UUIDv4
     * @throws IllegalArgumentException 原号文本、版本或变体不符
     */
    static UUID parseId(String raw) {
        UUID id = UUID.fromString(raw);
        if (id.version() != 4 || id.variant() != 2 || !id.toString().equalsIgnoreCase(raw)) {
            throw new IllegalArgumentException("申请号须为 UUIDv4");
        }
        return id;
    }
}
