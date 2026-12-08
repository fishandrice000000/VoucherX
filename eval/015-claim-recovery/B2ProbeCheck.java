package com.voucherx.coupon.grant;

import java.nio.file.Path;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.env.MapPropertySource;

/** 使用内存中的发送方检查 Spring 选择的 B2 探针和两条委托路径，全程不连接中间件。 */
final class B2ProbeCheck implements CouponGrantProducer {
    /** 已交给发送方的首投次数。 */
    private int first;
    /** 已交给发送方的补发许可请求数。 */
    private int retries;

    /**
     * 记录实际委托的入队次数。
     * @param message 待发送的消息
     * @return 本地替身接收所有入队
     */
    @Override
    public boolean enqueueFirst(CouponGrantMessage message) {
        first++;
        return true;
    }

    /**
     * 记录实际委托的许可请求次数。
     * @param message 待补发的消息
     * @return 空许可，避免进行网络操作
     */
    @Override
    public Optional<SendPermit> tryAcquireSend(CouponGrantMessage message) {
        retries++;
        return Optional.empty();
    }

    /**
     * 按命令行名单分别组装两个实验分组，校验目标首次调用、再次调用、其他原号和后台许可。
     * @param args 依次为名单文件路径和其中的目标 UUID
     */
    public static void main(String[] args) {
        CouponGrantMessage target = new CouponGrantMessage(UUID.fromString(args[1]));
        for (String arm : new String[] { "control", "fault" }) {
            try (var context = new AnnotationConfigApplicationContext()) {
                context.getEnvironment().getPropertySources().addFirst(new MapPropertySource("b2",
                        Map.of("voucherx.eval.b2-arm", arm, "voucherx.eval.b2-manifest", Path.of(args[0]).toString())));
                B2ProbeCheck recorder = new B2ProbeCheck();
                context.getBeanFactory().registerSingleton("rocketMqGrantProducer", recorder);
                context.register(B2FirstSendProbe.class);
                context.refresh();
                CouponGrantProducer selected = context.getBean(CouponGrantProducer.class);
                boolean control = arm.equals("control");
                if (selected.enqueueFirst(target) != control || !selected.enqueueFirst(target)
                        || !selected.enqueueFirst(new CouponGrantMessage(UUID.randomUUID()))) {
                    throw new AssertionError("目标首次入队或正常首投不符");
                }
                selected.tryAcquireSend(target);
                if (recorder.first != (control ? 3 : 2) || recorder.retries != 1) {
                    throw new AssertionError("下游委托次数不符");
                }
            }
        }
    }
}
