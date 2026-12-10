package com.bethere.mock;

import static com.bethere.mock.ChannelProtocol.*;

import java.util.UUID;
import java.util.Base64;
import java.nio.charset.StandardCharsets;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

/** 接受平台按原支付号发出的渠道请求。人工网络故障始终发生在账本锁外。 */
@RestController
@RequestMapping("/payments/{p}")
public class ChannelHttp {
    /** 每次命中故障的原号和故障点。 */
    private static final Logger LOG = LoggerFactory.getLogger(ChannelHttp.class);
    /** 进程内资金裁决。 */
    private final ChannelLedger ledger;
    /** 模拟网络和拒付参数。 */
    private final ChannelSettings settings;

    /** 配置资金裁决和模拟故障。
     * @param ledger 独立渠道账本
     * @param settings 实验设置
     */
    public ChannelHttp(ChannelLedger ledger, ChannelSettings settings) {
        this.ledger = ledger;
        this.settings = settings;
    }

    /** 提交或重放一次付款尝试。
     * @param p 原支付单
     * @param a 本次原尝试
     * @param encoding 含路径保留字符的原号使用 base64url 编码传输
     * @param binding 固定订单字段
     * @return 原尝试结果
     */
    @PostMapping("/attempts/{a}")
    public Statement pay(@PathVariable UUID p, @PathVariable String a,
            @RequestHeader(value = "BeThere-Attempt-Encoding", required = false) String encoding,
            @RequestBody Binding binding) {
        if (encoding != null) {
            if (!"base64url".equals(encoding)) {
                throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
            }
            try {
                a = new String(Base64.getUrlDecoder().decode(a), StandardCharsets.UTF_8);
            } catch (IllegalArgumentException invalid) {
                throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
            }
        }
        before("pay", p, a);
        Statement result = ledger.pay(p, a, binding, settings.faultInjection().hits("DECLINE", a)
                || settings.faultInjection().hits("DECLINE", p.toString()));
        if (settings.faultInjection().hits("LOSE_REPLY", a)
                || settings.faultInjection().hits("LOSE_REPLY", p.toString())) {
            ChannelFaultHit.record("pay", "LOSE_REPLY", p.toString(), a, null);
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE);
        }
        return result;
    }

    /** 读取整笔支付和退款事实。
     * @param p 支付单号
     * @return 渠道已提交事实
     */
    @GetMapping
    public Statement read(@PathVariable UUID p) {
        before("read", p, null);
        return ledger.query(p);
    }

    /** 关闭原支付单。
     * @param p 支付单号
     * @param binding 原订单字段
     * @return 已关闭或已收款事实
     */
    @PostMapping("/close")
    public Statement close(@PathVariable UUID p, @RequestBody Binding binding) {
        before("close", p, null);
        return ledger.close(p, binding);
    }

    /** 按原成功收款全额退款。
     * @param p 支付单号
     * @param refund 原交易和金额
     * @return 已退款事实
     */
    @PostMapping("/refund")
    public Statement refund(@PathVariable UUID p, @RequestBody Refund refund) {
        before("refund", p, null);
        return ledger.refund(p, refund);
    }

    /** 在账本锁外施加共同网络延时或渠道失联故障。
     * @param operation 调用种类
     * @param p 支付单号
     * @param a 付款尝试，可空
     */
    private void before(String operation, UUID p, String a) {
        LOG.info("operation={} payment={} attempt={}", operation, p, a);
        if (settings.faultInjection().hits("UNAVAILABLE", p.toString())) {
            ChannelFaultHit.record(operation, "UNAVAILABLE", p.toString(), a, null);
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE);
        }
        try {
            Thread.sleep(settings.delay(operation));
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE);
        }
    }
}
