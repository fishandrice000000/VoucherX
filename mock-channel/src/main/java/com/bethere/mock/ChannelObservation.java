package com.bethere.mock;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Map;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/** 由独立的评测凭据保护的只读渠道控制面。 */
@RestController
@RequestMapping("/internal/mock-ledger")
public class ChannelObservation {
    /** 当前 Mock 实例的独立账本。 */
    private final ChannelLedger ledger;
    /** 当前试次分配的部署号。 */
    private final String runId;
    /** 单场凭据的 UTF-8 表示，空值禁用控制面。 */
    private final byte[] token;

    /** 绑定当前实例的评测控制面。
     * @param ledger 独立账本
     * @param settings 已验证的评测设置
     */
    public ChannelObservation(ChannelLedger ledger, ChannelSettings settings) {
        this.ledger = ledger;
        this.runId = settings.observationRunId();
        this.token = settings.observationToken().getBytes(StandardCharsets.UTF_8);
    }

    /** 返回轻量实时指标和渠道时刻。
     * @param supplied 来自评测控制面的单场凭据
     * @return 原件采样数据
     */
    @GetMapping("/status")
    public Map<String, Object> status(@RequestHeader(value = "BeThere-Mock-Token", required = false) String supplied) {
        authorize(supplied);
        return ledger.status(runId);
    }

    /** 返回同一时点的独立支付、尝试和回调事实。
     * @param supplied 来自评测控制面的单场凭据
     * @return 版本化渠道快照
     */
    @GetMapping("/snapshot")
    public ChannelLedger.Snapshot snapshot(
            @RequestHeader(value = "BeThere-Mock-Token", required = false) String supplied) {
        authorize(supplied);
        return ledger.snapshot(runId);
    }

    /** 验证控制面已启用且请求匹配单场凭据。
     * @param supplied 传入凭据，可空
     */
    private void authorize(String supplied) {
        if (token.length == 0 || supplied == null
                || !MessageDigest.isEqual(token, supplied.getBytes(StandardCharsets.UTF_8))) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND);
        }
    }
}
