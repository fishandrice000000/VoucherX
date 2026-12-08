package com.bethere.session;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Instant;
import java.util.stream.IntStream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.bethere.session.SessionController.PublishRequest;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * 验证发布请求的 JSON 结构约束和库存分桶计算。
 */
final class PublicationInputTest {

    /** 用于按发布接口的实际反序列化规则读取正文。 */
    private final JsonMapper json = JsonMapper.builder().build();

    /**
     * 创建无需访问 MySQL 的发布请求测试。
     */
    PublicationInputTest() {
    }

    /**
     * 验证显式零由后续业务校验处理，并保留空桶数和纳秒时间。
     */
    @Test
    void bindsExactIntegersAndInstants() {
        ObjectNode body = validBody();
        body.put("priceCents", 0);
        body.putNull("bucketCount");

        PublishRequest request = json.readValue(json.writeValueAsBytes(body), PublishRequest.class);

        assertThat(request.priceCents()).isZero();
        assertThat(request.bucketCount()).isNull();
        assertThat(request.saleWindow().start()).isEqualTo(Instant.parse("2027-01-08T01:00:00.000000001Z"));
    }

    /**
     * 验证每个必填字段缺失或为 null 时，JSON 绑定都明确失败。
     *
     * @param field 待删除或置空的必填字段
     */
    @ParameterizedTest
    @ValueSource(strings = { "publishRequestNo", "name", "priceCents", "totalQuantity", "saleWindow",
            "admissionWindow" })
    void rejectsMissingAndNullRequiredFields(String field) {
        ObjectNode body = validBody();
        body.remove(field);
        assertThatThrownBy(() -> json.readValue(json.writeValueAsBytes(body), PublishRequest.class))
                .isInstanceOf(JacksonException.class);

        body.putNull(field);
        assertThatThrownBy(() -> json.readValue(json.writeValueAsBytes(body), PublishRequest.class))
                .isInstanceOf(JacksonException.class);
    }

    /**
     * 验证字符串、带小数的数值和超出 long 范围的 JSON 整数均不能作为票价。
     *
     * @param rawValue 待替换的票价 JSON 值
     */
    @ParameterizedTest
    @ValueSource(strings = { "\"500\"", "500.0", "500.5", "9223372036854775808", "true" })
    void rejectsIncorrectNumericTypes(String rawValue) {
        ObjectNode body = validBody();
        body.set("priceCents", json.readTree(rawValue));

        assertThatThrownBy(() -> json.readValue(json.writeValueAsBytes(body), PublishRequest.class))
                .isInstanceOf(JacksonException.class);
    }

    /**
     * 验证窗口端点必须带时区并使用 JSON 字符串。
     *
     * @param rawValue 待替换的时间端点 JSON 值
     */
    @ParameterizedTest
    @ValueSource(strings = { "\"2027-01-08T09:00:00\"", "1799370000", "null" })
    void rejectsIncorrectTimeTypes(String rawValue) {
        ObjectNode body = validBody();
        ((ObjectNode) body.get("saleWindow")).set("start", json.readTree(rawValue));

        assertThatThrownBy(() -> json.readValue(json.writeValueAsBytes(body), PublishRequest.class))
                .isInstanceOf(JacksonException.class);
    }

    /**
     * 验证单桶、均分和余数分配，并检查 long 上界仍满足库存守恒。
     */
    @Test
    void dividesTheWholeQuantity() {
        BucketPlan plan = new EvenBucketPlan();

        assertThat(plan.initialQuantity(1, 1, 0)).isEqualTo(1);
        assertThat(plan.initialQuantity(3, 3, 2)).isEqualTo(1);
        assertThat(IntStream.range(0, 3).mapToLong(bucket -> plan.initialQuantity(10, 3, bucket)).toArray())
                .containsExactly(4, 3, 3);
        assertThat(IntStream.range(0, 256).mapToLong(bucket -> plan.initialQuantity(Long.MAX_VALUE, 256, bucket)).sum())
                .isEqualTo(Long.MAX_VALUE);
    }

    /** 验证默认桶数、部署调整后的上限、显式输入与票额边界。 */
    @Test
    void resolvesConfiguredBuckets() {
        var defaults = new PublicationInventorySettings(128, 256);
        assertThat(defaults.resolve(80, null)).isEqualTo(80);
        assertThat(defaults.resolve(180, null)).isEqualTo(128);
        assertThat(defaults.resolve(180, 1)).isEqualTo(1);
        var overridden = new PublicationInventorySettings(300, 500);
        assertThat(overridden.resolve(500, null)).isEqualTo(300);
        assertThatThrownBy(() -> new PublicationInventorySettings(300, 256))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("bethere.inventory.max-bucket-count");
    }

    /**
     * 创建一个包含所有必填字段及精确时间边界的样例正文。
     *
     * @return 可供单个测试修改的 JSON 对象
     */
    private ObjectNode validBody() {
        return (ObjectNode) json.readTree("""
                {
                  "publishRequestNo": "P1",
                  "name": "周末音乐会",
                  "priceCents": 500,
                  "totalQuantity": 10,
                  "saleWindow": {
                    "start": "2027-01-08T09:00:00.000000001+08:00",
                    "end": "2027-01-08T22:00:00+08:00"
                  },
                  "admissionWindow": {"start": "2027-01-09T00:00:00+08:00", "end": "2027-01-11T00:00:00+08:00"}
                }
                """);
    }
}
