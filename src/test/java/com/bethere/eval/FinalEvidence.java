package com.bethere.eval;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Map;
import tools.jackson.databind.json.JsonMapper;

/** 追加本次定向夹具的逐原号证据。 */
public final class FinalEvidence {
    /** 测试任务提供的本次新原件位置。 */
    private static final String TARGET = System.getProperty("final.evidence");
    /** 按行编码完整的回执和标识。 */
    private static final JsonMapper JSON = JsonMapper.builder().build();

    /** 此类仅保存测试回执。 */
    private FinalEvidence() {
    }

    /**
     * 把同一个原号的当前证据与纳秒级墙钟同时写出。
     * @param facts 原号、故障和业务核账
     * @throws java.io.IOException 无法写入新原件
     */
    public static synchronized void append(Map<String, ?> facts) throws java.io.IOException {
        var row = new java.util.LinkedHashMap<String, Object>(facts);
        row.put("at", java.time.Instant.now().toString());
        Files.writeString(Path.of(TARGET), JSON.writeValueAsString(row) + "\n",
                StandardOpenOption.CREATE, StandardOpenOption.APPEND);
    }
}
