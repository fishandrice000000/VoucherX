package com.voucherx.claim;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.Collectors;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Primary;
import org.springframework.stereotype.Component;

import com.voucherx.reservation.ClaimReservation;

/** 仅编入 C2 制品，令同号重提在业务入口汇合，记录每次实际提交的区间。 */
@Component
@Primary
final class C2RetryProbe implements ClaimSubmissionService {

    /** 本场入口探针的就绪和逐次记录。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(C2RetryProbe.class);

    /** 每个目标原号需要同时进入的重提数。 */
    private static final int RETRIES = 8;

    /** 缺少重提时释放已到的请求，避免挂住 HTTP 线程。 */
    private static final long WAIT_MILLIS = 1000;

    /** 实际受理服务，负责查回、预占和主库写入。 */
    private final ClaimSubmissionService delegate;

    /** 从发流名单装载的每笔目标原号及其入口等待状态。 */
    private final Map<UUID, Gate> targets;

    /**
     * 加载目标名单，每笔目标的首次提交直达真实入口。
     *
     * @param delegate 实际受理服务
     * @param manifest 逐行保存目标原号的文件
     * @throws IOException 无法加载名单
     */
    C2RetryProbe(@Qualifier("defaultClaimSubmissionService") ClaimSubmissionService delegate,
            @Value("${voucherx.eval.c1-manifest}") String manifest) throws IOException {
        this.delegate = delegate;
        targets = Files.readAllLines(Path.of(manifest)).stream().map(UUID::fromString)
                .collect(Collectors.toUnmodifiableMap(Function.identity(),
                        id -> new Gate(new AtomicInteger(), new CountDownLatch(RETRIES))));
        LOGGER.atInfo().addKeyValue("event", "c2_probe_ready").addKeyValue("targets", targets.size())
                .addKeyValue("retries", RETRIES).addKeyValue("pid", ProcessHandle.current().pid())
                .log("C2 同号并发探针已加载");
    }

    /**
     * 放行首发与普通请求。收到目标的重提时，在执行业务前汇合并记录服务器区间。
     *
     * @param command 来自 HTTP 入口的申请号和已认证的申请归属
     * @return 实际业务服务返回的提交结果
     */
    @Override
    public ClaimSubmissionResult submit(SubmitClaimCommand command) {
        Gate gate = targets.get(command.requestId());
        if (gate == null) {
            return delegate.submit(command);
        }
        int attempt = gate.attempts().getAndIncrement();
        if (attempt == 0) {
            return delegate.submit(command);
        }
        long entered = System.nanoTime();
        gate.arrivals().countDown();
        boolean released = await(gate);
        long started = System.nanoTime();
        try {
            return delegate.submit(command);
        } finally {
            long finished = System.nanoTime();
            LOGGER.atInfo().addKeyValue("event", "c2_retry").addKeyValue("claim_request_id", command.requestId())
                    .addKeyValue("user_id", command.userId()).addKeyValue("activity_id", command.activityId())
                    .addKeyValue("attempt", attempt).addKeyValue("arrived_at", command.arrivedAt())
                    .addKeyValue("entered_ns", entered).addKeyValue("started_ns", started)
                    .addKeyValue("finished_ns", finished).addKeyValue("finished_at", Instant.now())
                    .addKeyValue("released", released).log("记录 C2 重提的到达和处理区间");
        }
    }

    /**
     * 后台已确认预占的登记直接沿用原服务。
     *
     * @param command 已核实的原申请主体
     * @param reservation 已核实的预占记录
     * @param redisServerId 预占所属 Redis 实例
     * @return 实际登记结果
     */
    @Override
    public ClaimSubmissionResult register(SubmitClaimCommand command, ClaimReservation reservation,
            String redisServerId) {
        return delegate.register(command, reservation, redisServerId);
    }

    /**
     * 在进入实际抢券逻辑前等待同号组抵达。
     *
     * @param gate 该原号的重提计数
     * @return 八次重提均在上限内抵达时为真
     */
    private boolean await(Gate gate) {
        try {
            return gate.arrivals().await(WAIT_MILLIS, TimeUnit.MILLISECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    /**
     * 保存一个原号的首次提交与重提计数，以及一次性的八路等待点。
     *
     * @param attempts 已进入的提交数，首次提交占用第零次
     * @param arrivals 八个重提抵达后归零的等待点
     */
    private record Gate(AtomicInteger attempts, CountDownLatch arrivals) {
    }
}
