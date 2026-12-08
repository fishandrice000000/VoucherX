package com.voucherx.coupon.grant;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Primary;
import org.springframework.stereotype.Component;

/** 只装入 B2 实验制品。按原号观察首次入队，在故障场跳过名单中每个原号的第一次入队。 */
@Component
@Primary
final class B2FirstSendProbe implements CouponGrantProducer {
    /** 按原号记录实验分组和是否跳过，以便与发送、主库和 Broker 记录核对。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(B2FirstSendProbe.class);
    /** 处理正常首投与所有后台补发的实际发送方。 */
    private final CouponGrantProducer delegate;
    /** 本场尚未观察到首投的目标原号。 */
    private final Set<UUID> remaining = ConcurrentHashMap.newKeySet();
    /** 故障组跳过首次入队，对照组照常入队。 */
    private final boolean skip;

    /**
     * 从实验启动器传入的只读名单装载本场目标，拒绝未知分组和重复原号。
     * @param delegate 应用原有的发送方
     * @param manifest 每行一个原号的本地文件路径
     * @param arm 当前分组，control 或 fault
     * @throws IOException 无法读取名单
     */
    B2FirstSendProbe(@Qualifier("rocketMqGrantProducer") CouponGrantProducer delegate,
            @Value("${voucherx.eval.b2-manifest}") String manifest, @Value("${voucherx.eval.b2-arm}") String arm)
            throws IOException {
        this.delegate = delegate;
        skip = switch (arm) {
            case "control" -> false;
            case "fault" -> true;
            default -> throw new IllegalArgumentException("未知 B2 分组");
        };
        for (String line : Files.readAllLines(Path.of(manifest))) {
            if (!remaining.add(UUID.fromString(line))) {
                throw new IllegalArgumentException("B2 名单包含重复原号");
            }
        }
        LOGGER.atInfo().addKeyValue("event", "b2_probe_ready").addKeyValue("arm", arm)
                .addKeyValue("targets", remaining.size()).addKeyValue("pid", ProcessHandle.current().pid())
                .log("在线漏首投探针已加载名单");
    }

    /**
     * 首次遇到目标号时记录动作。故障场直接返回入队失败，其余调用交给原发送方。
     * @param message 提交受理后的首投消息
     * @return 本地队列实际接收任务时为真
     */
    @Override
    public boolean enqueueFirst(CouponGrantMessage message) {
        if (remaining.remove(message.claimRequestId())) {
            LOGGER.atInfo().addKeyValue("event", "b2_first_enqueue")
                    .addKeyValue("claim_request_id", message.claimRequestId()).addKeyValue("skipped", skip)
                    .log("记录目标原号的首次入队动作");
            if (skip) {
                return false;
            }
        }
        return delegate.enqueueFirst(message);
    }

    /**
     * 后台扫描使用正常熔断器和真实发送方取得补发许可。
     * @param message 待补发的原号消息
     * @return 实际发送方返回的许可
     */
    @Override
    public Optional<SendPermit> tryAcquireSend(CouponGrantMessage message) {
        return delegate.tryAcquireSend(message);
    }
}
