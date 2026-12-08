package com.bethere.observation;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.springframework.boot.actuate.endpoint.annotation.Endpoint;
import org.springframework.boot.actuate.endpoint.annotation.ReadOperation;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import io.micrometer.core.instrument.MeterRegistry;

/** 在隔离试次的一次管理端口请求中读取应用积压、放行率及各依赖的熔断状态。 */
@Component
@Profile("test")
@Endpoint(id = "evalsample")
@ConditionalOnProperty(name = "bethere.eval.probes", havingValue = "true")
final class EvaluationSample {
    /** 应用已注册的有界业务指标，标签含依赖操作及业务阶段。 */
    private final MeterRegistry meters;

    /**
     * 绑定本实例实际用于记录业务计数的指标注册表。
     * @param meters 平台共享注册表
     */
    EvaluationSample(MeterRegistry meters) {
        this.meters = meters;
    }

    /**
     * 在采集时逐表保留标签和计量值，跳过尚未取得样本的非有限值。
     * @return 带指标名、标签、统计量名称和当前数值的样本列表
     */
    @ReadOperation
    public List<Map<String, Object>> read() {
        var result = new ArrayList<Map<String, Object>>();
        for (var meter : meters.getMeters()) {
            var id = meter.getId();
            if (id.getName().startsWith("bethere.") || id.getName().startsWith("hikaricp.")) {
                var tags = new java.util.TreeMap<String, String>();
                id.getTags().forEach(tag -> tags.put(tag.getKey(), tag.getValue()));
                for (var measurement : meter.measure()) {
                    double value = measurement.getValue();
                    if (Double.isFinite(value)) {
                        result.add(Map.of("name", id.getName(), "tags", tags, "statistic",
                                measurement.getStatistic().toString(), "value", value));
                    }
                }
            }
        }
        return result;
    }
}
