package com.voucherx.reservation;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.UUID;

import org.springframework.stereotype.Component;

import com.voucherx.activity.ActivityVersion;
import com.voucherx.activity.TimeWindow;
import com.voucherx.admission.CircuitBreaker;
import com.voucherx.admission.DependencyCircuitBreaker;
import com.voucherx.claim.ClaimRequestConflictException;
import com.voucherx.claim.SubmitClaimCommand;
import com.voucherx.common.ResultUnavailableException;
import com.voucherx.observation.ClaimPipelineMetrics;
import com.voucherx.observation.VoucherMetrics.CallOutcome;
import com.voucherx.observation.VoucherMetrics.Operation;

import io.lettuce.core.ClientOptions;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisConnectionException;
import io.lettuce.core.RedisException;
import io.lettuce.core.RedisNoScriptException;
import io.lettuce.core.RedisURI;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;
import jakarta.annotation.PreDestroy;

/** 在同一个 Redis 脚本内完成版本核对、预占和按原归属结清。 */
@Component
final class LuaReservationStore implements RedisReservationStore, RedisReservationVersionStore {
    /** 预占脚本的完整文本。 */
    private final String script;
    /** 服务器脚本缓存所用的 SHA-1。 */
    private final String digest;
    /** 新预占使用的独立熔断器。 */
    private final CircuitBreaker breaker;
    /** 不含客户端重放的 Redis 连接工厂。 */
    private final RedisClient client;
    /** 已建立的连接，所有线程共享其同步命令视图。 */
    private volatile StatefulRedisConnection<String, String> connection;
    /** 令牌补充和巡检时间的配置。 */
    private final RedisClaimProperties properties;
    /** 结清时判断领取时段的应用时钟。 */
    private final Clock clock;
    /** 预占和依赖调用的计数入口。 */
    private final ClaimPipelineMetrics metrics;

    /**
     * 装载脚本并初始化独立熔断器，首次实际调用时才连接 Redis。
     * @param properties Redis 连接、令牌及熔断配置
     * @param clock 服务端时钟
     * @param metrics 入口指标
     * @throws IOException 脚本资源无法打开
     * @throws NoSuchAlgorithmException 无法计算脚本摘要
     */
    LuaReservationStore(RedisClaimProperties properties, Clock clock, ClaimPipelineMetrics metrics)
            throws IOException, NoSuchAlgorithmException {
        this.properties = properties;
        this.clock = clock;
        this.metrics = metrics;
        try (var input = LuaReservationStore.class.getResourceAsStream("/redis/reservations.lua")) {
            if (input == null) {
                throw new IOException("缺少 Redis 抢券脚本");
            }
            byte[] source = input.readAllBytes();
            script = new String(source, StandardCharsets.UTF_8);
            digest = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-1").digest(source));
        }
        breaker = new DependencyCircuitBreaker(properties.breakerWindow(), properties.breakerCooldown(),
                properties.breakerMinimum(), properties.breakerFailurePercent(), properties.breakerProbes());
        if (properties.enabled()) {
            RedisURI endpoint = RedisURI.create(properties.uri());
            endpoint.setTimeout(properties.timeout());
            client = RedisClient.create(endpoint);
            client.setOptions(ClientOptions.builder().autoReconnect(false)
                    .disconnectedBehavior(ClientOptions.DisconnectedBehavior.REJECT_COMMANDS).build());
        } else {
            client = null;
        }
    }

    /**
     * 先申请许可再提交一次真实脚本，根据连接或消息阶段确定答复。
     * @param command 当前请求的可信身份和到达时间
     * @param version 主库授权的目标版本
     * @param redisServerId 主库授权的 Redis 实例基线
     * @param allowNewReservation 当前积压样本是否允许新增占用
     * @return 预占结果或明确的拒绝及未知原因
     */
    @Override
    public ClaimReservationResult reserveOrReuse(SubmitClaimCommand command, ActivityVersion version,
            String redisServerId, boolean allowNewReservation) {
        if (redisServerId == null || redisServerId.isBlank() || command.activityId() != version.activityId()) {
            return ClaimReservationResult.Problem.VERSION_NOT_READY;
        }
        Optional<CircuitBreaker.Permit> acquired = breaker.tryAcquire();
        metrics.recordBreakerState(Operation.NEW_RESERVATION, breaker.state());
        if (acquired.isEmpty()) {
            metrics.recordBreakerRejection(Operation.NEW_RESERVATION);
            return ClaimReservationResult.Problem.BREAKER_OPEN;
        }
        try (var permit = acquired.orElseThrow()) {
            long started = System.nanoTime();
            RedisCommands<String, String> commands;
            try {
                commands = commands();
            } catch (RedisException failure) {
                report(permit, started, CallOutcome.CONNECTION_FAILED);
                return ClaimReservationResult.Problem.CONNECTION_FAILED;
            }
            try {
                String result = execute(commands, "reserve", Long.toString(version.activityId()),
                        Long.toString(version.reservationVersion()), Long.toString(command.userId()),
                        command.requestId().toString(), redisServerId, timeKey(command.arrivedAt()),
                        Boolean.toString(allowNewReservation), Integer.toString(properties.tokensPerSecond()),
                        Integer.toString(properties.tokenCapacity()),
                        Long.toString(properties.inspectionDelay().toMillis()));
                report(permit, started, CallOutcome.RESPONDED);
                return switch (result.split(":", 2)[0]) {
                    case "NEW", "HELD" -> new ClaimReservationResult.Held(new ClaimReservation(command.activityId(),
                            Long.parseLong(result.substring(result.indexOf(':') + 1)), command.userId(),
                            command.requestId()), result.startsWith("NEW:"));
                    case "OTHER" -> new ClaimReservationResult.OtherRequestInProgress(
                            UUID.fromString(result.substring("OTHER:".length())));
                    case "ABSENT", "UNTRUSTED", "PAUSED" -> ClaimReservationResult.Problem.VERSION_NOT_READY;
                    default -> ClaimReservationResult.Problem.valueOf(result);
                };
            } catch (RedisException failure) {
                report(permit, started, CallOutcome.CONFIRMATION_UNKNOWN);
                return ClaimReservationResult.Problem.OUTCOME_UNKNOWN;
            }
        }
    }

    /**
     * 记录一次实际调用并结束其许可。
     * @param permit 对应的熔断许可
     * @param started 调用起点
     * @param outcome 已观察到的依赖结果
     */
    private void report(CircuitBreaker.Permit permit, long started, CallOutcome outcome) {
        permit.complete(outcome == CallOutcome.RESPONDED);
        metrics.recordCall(Operation.NEW_RESERVATION, permit.phaseAtAcquisition(), outcome,
                java.time.Duration.ofNanos(System.nanoTime() - started));
        metrics.recordBreakerState(Operation.NEW_RESERVATION, breaker.state());
    }

    /**
     * 只读核实全局号，可信数据才能给出未命中或归属冲突。
     * @param version 主库当前的活动版本
     * @param redisServerId 主库保存的该版 Redis 实例基线
     * @param userId 服务端可信用户
     * @param requestId 客户端原号
     * @return 已核实的原占用
     * @throws ClaimRequestConflictException 原号已属于其他用户或活动
     * @throws ResultUnavailableException 当前版本的数据无法验证
     */
    @Override
    public Optional<ClaimReservation> findExistingReservation(ActivityVersion version, String redisServerId,
            long userId,
            UUID requestId) throws ClaimRequestConflictException, ResultUnavailableException {
        if (redisServerId == null || redisServerId.isBlank()) {
            throw untrusted("find");
        }
        String answer = versionCall("find", version, Long.toString(userId), requestId.toString(), redisServerId);
        if (answer.startsWith("HELD:")) {
            return Optional
                    .of(new ClaimReservation(version.activityId(), Long.parseLong(answer.substring(5)), userId,
                            requestId));
        }
        return switch (answer) {
            case "NOT_FOUND" -> Optional.empty();
            case "REQUEST_CONFLICT" -> throw new ClaimRequestConflictException();
            default -> throw untrusted(answer);
        };
    }

    /**
     * 巡检扫描由活动恢复批次启用。
     * @param now 本轮检查上限
     * @param limit 本轮条数上限
     * @return 到期原占用
     * @throws UnsupportedOperationException 当前批次仅写入待检查条目
     */
    @Override
    public List<ClaimReservation> findDue(Instant now, int limit) {
        throw new UnsupportedOperationException("逐笔预占巡检由恢复批次接入");
    }

    /**
     * 巡检延期由活动恢复批次启用。
     * @param reservation 原占用
     * @param nextCheckAt 下次检查时间
     * @return 原成员成功延期时为真
     * @throws UnsupportedOperationException 当前批次未接入逐笔延期
     */
    @Override
    public boolean postponeIfHeld(ClaimReservation reservation, Instant nextCheckAt) {
        throw new UnsupportedOperationException("逐笔预占巡检由恢复批次接入");
    }

    /**
     * 核对原版及全局映射后结清或保留差异，迟到的操作对新占用无影响。
     * @param reservation 来源于主库终态的原占用
     * @param action 主库终态对应的处理
     * @return 仍持有且执行了动作时为真
     * @throws ResultUnavailableException 数据不可信或结清未获答复
     */
    @Override
    public boolean settleIfHeld(ClaimReservation reservation, Settlement action) throws ResultUnavailableException {
        return switch (call("settle", Long.toString(reservation.activityId()),
                Long.toString(reservation.reservationVersion()), Long.toString(reservation.userId()),
                reservation.requestId().toString(), action.name(), timeKey(clock.instant()))) {
            case "SETTLED" -> true;
            case "ABSENT", "NOT_FOUND" -> false;
            default -> throw untrusted("settle");
        };
    }

    /**
     * 获取脚本实际运行的 Redis 实例标识。
     * @return 当前运行标识
     * @throws ResultUnavailableException Redis 实例信息不可用
     */
    @Override
    public String serverId() throws ResultUnavailableException {
        String server = call("server", "", "");
        if (!server.matches("[0-9a-f]{40}")) {
            throw untrusted("server");
        }
        return server;
    }

    /**
     * 校验指定版的 Redis 状态和必要数据。
     * @param version 欲核对的活动版本
     * @return 可用于恢复判断的版本状态
     * @throws ResultUnavailableException Redis 未确认查询
     */
    @Override
    public State readState(ActivityVersion version) throws ResultUnavailableException {
        return State.valueOf(versionCall("state", version));
    }

    /**
     * 仅在同一 Redis 实例中准备目标版本。
     * @param version 主库授权准备的版本
     * @param serverId 主库保存的实例标识
     * @param available 初始名额
     * @param claimWindow 领取窗口
     * @return 同版就绪或已启用时为真
     * @throws ResultUnavailableException Redis 未确认操作
     */
    @Override
    public boolean prepareIfAbsent(ActivityVersion version, String serverId, long available, TimeWindow claimWindow)
            throws ResultUnavailableException {
        String answer = versionCall("prepare", version, serverId, Long.toString(available),
                timeKey(claimWindow.start()), timeKey(claimWindow.end()));
        return "READY".equals(answer) || "ENABLED".equals(answer);
    }

    /**
     * 向仍为当前版的数据写入暂停状态。
     * @param version 待暂停的原版本
     * @return Redis 确认同版已暂停时为真
     * @throws ResultUnavailableException Redis 未确认暂停
     */
    @Override
    public boolean pauseIfCurrent(ActivityVersion version) throws ResultUnavailableException {
        return "PAUSED".equals(versionCall("pause", version));
    }

    /**
     * 用主库已经确认开放的实例和版本授权启用。
     * @param version 已确认开放的版本
     * @param serverId 主库版本绑定的 Redis 实例
     * @return 同版已启用时为真
     * @throws ResultUnavailableException Redis 未确认启用
     */
    @Override
    public boolean enableIfReady(ActivityVersion version, String serverId) throws ResultUnavailableException {
        return "ENABLED".equals(versionCall("enable", version, serverId));
    }

    /**
     * 调用针对活动版本的脚本操作。
     * @param action 版本操作名
     * @param version 活动版本
     * @param arguments 操作需要的额外参数
     * @return 脚本答复
     * @throws ResultUnavailableException Redis 未确认调用
     */
    private String versionCall(String action, ActivityVersion version, String... arguments)
            throws ResultUnavailableException {
        String[] input = new String[arguments.length + 3];
        input[0] = action;
        input[1] = Long.toString(version.activityId());
        input[2] = Long.toString(version.reservationVersion());
        System.arraycopy(arguments, 0, input, 3, arguments.length);
        return call(input);
    }

    /**
     * 规范普通维护及只读调用的依赖错误。
     * @param arguments 脚本参数
     * @return 已确认的答复
     * @throws ResultUnavailableException 连接或执行失败
     */
    private String call(String... arguments) throws ResultUnavailableException {
        try {
            return execute(commands(), arguments);
        } catch (RedisException failure) {
            throw new ResultUnavailableException(failure);
        }
    }

    /**
     * 优先使用脚本缓存。明确未执行的 NOSCRIPT 可以安全地改用脚本正文。
     * @param commands 当前连接上的命令视图
     * @param arguments 脚本参数
     * @return Redis 返回的文本
     */
    private String execute(RedisCommands<String, String> commands, String... arguments) {
        try {
            return commands.evalsha(digest, ScriptOutputType.VALUE, new String[0], arguments);
        } catch (RedisNoScriptException missing) {
            return commands.eval(script, ScriptOutputType.VALUE, new String[0], arguments);
        }
    }

    /**
     * 取得复用连接，首次连接或连接中断后的重建由单线程完成。
     * @return 当前连接的同步命令视图
     * @throws RedisConnectionException 当前没有可用连接
     */
    private RedisCommands<String, String> commands() {
        var existing = connection;
        if (existing != null && existing.isOpen()) {
            return existing.sync();
        }
        synchronized (this) {
            if (client == null) {
                throw new RedisConnectionException("未配置抢券 Redis 地址");
            }
            if (connection == null || !connection.isOpen()) {
                if (connection != null) {
                    connection.close();
                }
                connection = client.connect();
            }
            return connection.sync();
        }
    }

    /**
     * 将完整 Instant 转为可在 Lua 中按字典序无损比较的固定宽度文本。
     * @param instant 原始时刻
     * @return 偏移后秒数及九位纳秒
     */
    private static String timeKey(Instant instant) {
        return String.format(Locale.ROOT, "%017d%09d", instant.getEpochSecond() - Instant.MIN.getEpochSecond(),
                instant.getNano());
    }

    /**
     * 构造版本状态无法信任的维护异常。
     * @param action 脚本的结果或调用阶段
     * @return 携带诊断的异常
     */
    private static ResultUnavailableException untrusted(String action) {
        return new ResultUnavailableException(new IllegalStateException("Redis 版本数据未核实 " + action));
    }

    /** 停止重用连接并释放 Redis 客户端资源。 */
    @PreDestroy
    void shutdown() {
        if (client != null) {
            client.shutdown();
        }
    }
}
