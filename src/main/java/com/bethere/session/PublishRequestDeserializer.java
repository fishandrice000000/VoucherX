package com.bethere.session;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;

import com.bethere.session.SessionController.PublishRequest;

import tools.jackson.core.JacksonException;
import tools.jackson.core.JsonParser;
import tools.jackson.databind.DeserializationContext;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ValueDeserializer;

/**
 * 按发布接口的 JSON 字段类型绑定请求。必填字段缺失或为 null 时立即报告结构错误，显式数值留给业务校验。
 */
public final class PublishRequestDeserializer extends ValueDeserializer<PublishRequest> {

    /**
     * 由 Jackson 为主办方发布正文创建。
     */
    public PublishRequestDeserializer() {
    }

    /**
     * 读取原号、发行配置及两个窗口，保留调用方省略桶数的语义。
     *
     * @param parser 当前请求的 JSON 解析器
     * @param context 用于报告绑定错误的 Jackson 上下文
     * @return 已按类型绑定的发布正文
     * @throws JacksonException 请求 JSON 结构、字段类型或日期格式错误
     */
    @Override
    public PublishRequest deserialize(JsonParser parser, DeserializationContext context) throws JacksonException {
        JsonNode body = context.readTree(parser);
        if (!body.isObject()) {
            return context.reportInputMismatch(PublishRequest.class, "发布正文应为 JSON 对象");
        }
        return new PublishRequest(string(body, "publishRequestNo", context), string(body, "name", context),
                integer(body, "priceCents", context), integer(body, "totalQuantity", context),
                bucketCount(body, context), window(body, "saleWindow", context),
                window(body, "admissionWindow", context));
    }

    /**
     * 要求一个必填字段实际为 JSON 字符串。
     *
     * @param object 包含该字段的 JSON 对象
     * @param name 字段名
     * @param context 用于报告绑定错误的上下文
     * @return 字符串原值，由后续代码校验业务内容
     * @throws JacksonException 字段缺失、为 null 或类型错误
     */
    private String string(JsonNode object, String name, DeserializationContext context) throws JacksonException {
        JsonNode value = object.path(name);
        if (value.isString()) {
            return value.stringValue();
        }
        return context.reportInputMismatch(PublishRequest.class, "%s 应为 JSON 字符串", name);
    }

    /**
     * 要求一个必填字段实际为可由 long 承接的 JSON 整数。
     *
     * @param object 包含该字段的发布正文
     * @param name 字段名
     * @param context 用于报告绑定错误的上下文
     * @return 正文中的整数
     * @throws JacksonException 字段缺失、为 null、类型错误或整数溢出
     */
    private long integer(JsonNode object, String name, DeserializationContext context) throws JacksonException {
        JsonNode value = object.path(name);
        if (value.isIntegralNumber() && value.canConvertToLong()) {
            return value.longValue();
        }
        return context.reportInputMismatch(PublishRequest.class, "%s 应为 long 范围内的 JSON 整数", name);
    }

    /**
     * 允许省略桶数或显式为 null，提供时要求可由 int 承接的 JSON 整数。
     *
     * @param body 发布正文
     * @param context 用于报告绑定错误的上下文
     * @return 调用方提供的桶数，待使用默认值时为空
     * @throws JacksonException 显式桶数的类型错误或整数溢出
     */
    private Integer bucketCount(JsonNode body, DeserializationContext context) throws JacksonException {
        JsonNode value = body.path("bucketCount");
        if (value.isMissingNode() || value.isNull()) {
            return null;
        }
        if (value.isIntegralNumber() && value.canConvertToInt()) {
            return value.intValue();
        }
        return context.reportInputMismatch(PublishRequest.class, "bucketCount 应为 int 范围内的 JSON 整数");
    }

    /**
     * 绑定售票或入场窗口，要求两个端点均为带时区偏移的 ISO 8601 字符串。
     *
     * @param body 发布正文
     * @param name 售票或入场窗口的字段名
     * @param context 用于报告绑定错误的上下文
     * @return 端点为 UTC 时刻的窗口
     * @throws JacksonException 窗口或端点缺失、类型错误或日期格式错误
     */
    private TimeWindow window(JsonNode body, String name, DeserializationContext context) throws JacksonException {
        JsonNode value = body.path(name);
        if (!value.isObject()) {
            return context.reportInputMismatch(PublishRequest.class, "%s 应为时间窗口对象", name);
        }
        try {
            Instant start = OffsetDateTime.parse(string(value, "start", context)).toInstant();
            Instant end = OffsetDateTime.parse(string(value, "end", context)).toInstant();
            return new TimeWindow(start, end);
        } catch (DateTimeParseException failure) {
            return context.reportInputMismatch(PublishRequest.class, "%s 的端点须为带时区的 ISO 8601 时间", name);
        }
    }
}
