package com.voucherx.coupon.grant;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;

/** 在 C1 制品中延后目标号进入发券事务，并记录目标实际提交的库存桶。 */
@Configuration(proxyBeanMethods = false)
class C1GrantProbe {

    /** 记录名单、放行时间和扣桶结果，供客户端与主库证据关联。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(C1GrantProbe.class);

    /** 单次等待上限，避免把回执丢失变成等待后台补发。 */
    private static final long WAIT_NANOS = Duration.ofMillis(2500).toNanos();

    /** 由发压计划生成的目标原号。 */
    private final Set<UUID> targets;

    /** 客户端写入同名空文件后放行原号。 */
    private final Path releases;

    /**
     * 从隔离试次目录加载目标名单。
     *
     * @param manifest 每行一个目标原号的文件
     * @param releases 只为本场创建的放行目录
     * @throws IOException 无法读取名单时
     */
    C1GrantProbe(@Value("${voucherx.eval.c1-manifest}") String manifest,
            @Value("${voucherx.eval.c1-releases}") String releases) throws IOException {
        targets = Files.readAllLines(Path.of(manifest)).stream().map(UUID::fromString)
                .collect(Collectors.toUnmodifiableSet());
        this.releases = Path.of(releases);
        LOGGER.atInfo().addKeyValue("event", "c1_probe_ready").addKeyValue("targets", targets.size())
                .addKeyValue("pid", ProcessHandle.current().pid()).log("C1 发券探针已加载");
    }

    /**
     * 在目标号进入主库发券服务前等待许可信号，再调用实际服务。
     *
     * @param delegate 处理真实发券的主库服务
     * @return 等待点位于发券事务外的入口
     */
    @Bean
    @Primary
    CouponGrantService c1GrantService(@Qualifier("mySqlCouponGrantService") CouponGrantService delegate) {
        return requestId -> {
            if (targets.contains(requestId) && !awaitRelease(requestId)) {
                return CouponGrantResult.Retry.CONTENTION;
            }
            return delegate.grantCoupon(requestId);
        };
    }

    /**
     * 保持事务边界，包装返回时已经确认提交的扣桶结果。
     *
     * @param delegate 实际执行扣桶和发券事务的服务
     * @return 记录目标号首次成功扣桶的事务入口
     */
    @Bean
    @Primary
    CouponGrantTransaction c1GrantTransaction(
            @Qualifier("mySqlCouponGrantTransaction") CouponGrantTransaction delegate) {
        return new CouponGrantTransaction() {
            /**
             * 执行指定桶的真实尝试，首次成功提交后记录桶号和券号。
             *
             * @param requestId 正在发券的申请号
             * @param bucketNo 本次尝试的库存桶
             * @return 原事务返回的待处理结果或已确认结果
             */
            @Override
            public Optional<CouponGrantResult> tryBucket(UUID requestId, int bucketNo) {
                var result = delegate.tryBucket(requestId, bucketNo);
                if (targets.contains(requestId) && result.orElse(null) instanceof CouponGrantResult.Granted grant
                        && grant.firstCompletion()) {
                    LOGGER.atInfo().addKeyValue("event", "c1_debit").addKeyValue("claim_request_id", requestId)
                            .addKeyValue("bucket", bucketNo).addKeyValue("coupon", grant.couponId())
                            .log("记录 C1 目标已提交的库存扣减");
                }
                return result;
            }

            /**
             * 按实际发券规则完成售罄复核。
             *
             * @param requestId 需要重新锁定并复核的申请号
             * @return 原事务返回的售罄复核结果
             */
            @Override
            public CouponGrantResult finishIfSoldOut(UUID requestId) {
                return delegate.finishIfSoldOut(requestId);
            }
        };
    }

    /**
     * 等待客户端查回和重提结束，超时自动放行并计入探针证据。
     *
     * @param requestId 当前目标原号
     * @return 允许继续实际发券时为真，线程被中断时为假
     */
    private boolean awaitRelease(UUID requestId) {
        long deadline = System.nanoTime() + WAIT_NANOS;
        Path signal = releases.resolve(requestId.toString());
        LOGGER.atInfo().addKeyValue("event", "c1_gate_enter").addKeyValue("claim_request_id", requestId)
                .log("C1 目标进入发券前等待");
        try {
            while (!Files.exists(signal) && System.nanoTime() < deadline) {
                TimeUnit.MILLISECONDS.sleep(5);
            }
            LOGGER.atInfo().addKeyValue("event", "c1_gate_release").addKeyValue("claim_request_id", requestId)
                    .addKeyValue("reason", Files.exists(signal) ? "client" : "timeout")
                    .addKeyValue("epoch_ms", System.currentTimeMillis()).log("C1 目标放行");
            return true;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return false;
        }
    }
}
