package com.bethere.reservation;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import com.bethere.session.SessionVersion;
import com.bethere.session.TimeWindow;
import com.bethere.admission.CircuitBreaker;
import org.springframework.beans.factory.annotation.Qualifier;
import com.bethere.admission.RedisRateLimitStore;
import com.bethere.purchase.PurchaseRequestConflictException;
import com.bethere.purchase.SubmitPurchaseCommand;
import com.bethere.common.ResultUnavailableException;
import com.bethere.observation.PurchasePipelineMetrics;
import com.bethere.observation.TicketMetrics.CallOutcome;
import com.bethere.observation.TicketMetrics.Operation;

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
final class LuaReservationStore implements RedisReservationStore, RedisReservationVersionStore, RedisRateLimitStore {
    /** 本场显式开启才注入的隔离实验探针。 */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.bethere.eval.ExperimentProbe experiment;

    /** 记录不能定位归属的残留 Redis 条目。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(LuaReservationStore.class);
    /** 待轮转的目录页。 */
    private final Deque<SessionVersion> inspectionPage = new ArrayDeque<>();
    /** Redis 目录扫描游标，重新到零后开始下一轮。 */
    private String inspectionCursor = "0";

    /** 预占脚本的完整文本。 */
    private final String script;
    /** 服务器脚本缓存所用的 SHA-1。 */
    private final String digest;
    /** 该实例全部 Redis 业务使用的熔断器。 */
    private final CircuitBreaker breaker;
    /** 不含客户端重放的 Redis 连接工厂。 */
    private final RedisClient client;
    /** 实验给新预占单独指定的线端地址，其他 Redis 调用始终沿用原连接。 */
    private RedisURI reserveEndpoint;
    /** 仅 reserve 使用的连接，故障期间阻塞的响应不会排在其他 Redis 操作之前。 */
    private volatile StatefulRedisConnection<String, String> reserveConnection;
    /** 已建立的连接，所有线程共享其同步命令视图。 */
    private volatile StatefulRedisConnection<String, String> connection;
    /** 令牌补充和巡检时间的配置。 */
    private final RedisPurchaseProperties properties;
    /** 结清时判断售票时段的应用时钟。 */
    private final Clock clock;
    /** 预占和依赖调用的计数入口。 */
    private final PurchasePipelineMetrics metrics;

    /**
     * 装载脚本并关联实例共用熔断器，首次实际调用时才连接 Redis。
     * @param properties Redis 连接与令牌配置
     * @param breaker Redis 全部业务命令共用的熔断器
     * @param clock 服务端时钟
     * @param metrics 入口指标
     * @throws IOException 脚本资源无法打开
     * @throws NoSuchAlgorithmException 无法计算脚本摘要
     */
    LuaReservationStore(RedisPurchaseProperties properties, Clock clock, PurchasePipelineMetrics metrics,
            @Qualifier("redisBreaker") CircuitBreaker breaker)
            throws IOException, NoSuchAlgorithmException {
        this.properties = properties;
        this.clock = clock;
        this.metrics = metrics;
        try (var input = LuaReservationStore.class.getResourceAsStream("/redis/reservations.lua")) {
            if (input == null) {
                throw new IOException("缺少 Redis 购票脚本");
            }
            byte[] source = input.readAllBytes();
            script = new String(source, StandardCharsets.UTF_8);
            digest = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-1").digest(source));
        }
        this.breaker = breaker;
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
     * 配置隔离试次的新预占专线。未注册实验探针时不会执行此装配。
     * @param probe 显式启用的实验探针
     * @param uri 代理地址，留空使用普通 Redis 连接
     */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    void configureReserveEndpoint(com.bethere.eval.ExperimentProbe probe,
            @org.springframework.beans.factory.annotation.Value("${bethere.eval.reserve-uri:}") String uri) {
        if (!uri.isBlank()) {
            reserveEndpoint = RedisURI.create(uri);
            reserveEndpoint.setTimeout(properties.timeout());
            probe.event("reserve_connection", "host", reserveEndpoint.getHost(), "port", reserveEndpoint.getPort(),
                    "timeoutMs", properties.timeout().toMillis());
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
    public PurchaseReservationResult reserveOrReuse(SubmitPurchaseCommand command, SessionVersion version,
            String redisServerId, boolean allowNewReservation) {
        if (redisServerId == null || redisServerId.isBlank() || command.sessionId() != version.sessionId()) {
            return PurchaseReservationResult.Problem.VERSION_NOT_READY;
        }
        if (!properties.enabled()) {
            return PurchaseReservationResult.Problem.CONNECTION_FAILED;
        }
        Optional<CircuitBreaker.Permit> acquired = breaker.tryAcquire();
        metrics.recordBreakerState(Operation.NEW_RESERVATION, breaker.state());
        if (experiment != null) {
            experiment.event(acquired.isEmpty() ? "breaker_rejected" : "breaker_permit", "dependency", "redis",
                    "businessId", command.requestId(), "phase",
                    acquired.map(CircuitBreaker.Permit::phaseAtAcquisition).orElse(breaker.state()));
        }
        if (acquired.isEmpty()) {
            metrics.recordBreakerRejection(Operation.NEW_RESERVATION);
            metrics.recordDependencyOperation("redis", "reserve", "breaker_rejected");
            return PurchaseReservationResult.Problem.BREAKER_OPEN;
        }
        try (var permit = acquired.orElseThrow()) {
            long started = System.nanoTime();
            RedisCommands<String, String> commands;
            try {
                commands = reserveEndpoint == null ? commands() : reserveCommands();
            } catch (RedisException failure) {
                report(permit, started, CallOutcome.CONNECTION_FAILED);
                return PurchaseReservationResult.Problem.CONNECTION_FAILED;
            }
            if (permit.revoked()) {
                metrics.recordBreakerRejection(Operation.NEW_RESERVATION);
                metrics.recordDependencyOperation("redis", "reserve", "breaker_rejected");
                return PurchaseReservationResult.Problem.BREAKER_OPEN;
            }
            try {
                boolean lose = experiment != null && experiment.targets("lose-reservation", command.requestId());
                String[] args = { "reserve", Long.toString(version.sessionId()),
                        Long.toString(version.reservationVersion()), Long.toString(command.userId()),
                        command.requestId().toString(), redisServerId, timeKey(command.arrivedAt()),
                        Boolean.toString(allowNewReservation),
                        Integer.toString(properties.tokenCapacity()),
                        Long.toString(properties.inspectionDelay().toMillis()), command.membership().name() };
                if (experiment != null) {
                    args = java.util.Arrays.copyOf(args, args.length + 1);
                    args[args.length - 1] = lose ? "receipt" : "observe";
                }
                String result = execute(commands, args);
                if (experiment != null && result.startsWith("EVAL_OVERLOAD:")) {
                    experiment.event("reserve_overload", "requestId", command.requestId(),
                            "reason", result.substring("EVAL_OVERLOAD:".length()));
                    result = "OVERLOADED";
                }
                if (experiment != null && result.startsWith("NEW:")) {
                    experiment.event("reserved", "requestId", command.requestId());
                }
                if (lose && result.startsWith("EVAL_NEW:")) {
                    String[] receipt = result.split(":");
                    experiment.event("reservation_reply_lost", "requestId", command.requestId(),
                            "sessionId", command.sessionId(), "userId", command.userId(), "version",
                            version.reservationVersion(),
                            "redisMs", Long.parseLong(receipt[1]), "dueMs", Long.parseLong(receipt[2]),
                            "quotaBefore", Long.parseLong(receipt[3]) + 1, "quotaAfter", Long.parseLong(receipt[3]),
                            "arrivedAt", command.arrivedAt().toString());
                    report(permit, started, CallOutcome.CONFIRMATION_UNKNOWN);
                    return PurchaseReservationResult.Problem.OUTCOME_UNKNOWN;
                }
                report(permit, started, CallOutcome.RESPONDED);
                return switch (result.split(":", 2)[0]) {
                    case "NEW" -> new PurchaseReservationResult.Held(new PurchaseReservation(command.sessionId(),
                            version.reservationVersion(), command.userId(), command.requestId()), command.arrivedAt(),
                            true);
                    case "HELD" -> parseHeld(version, command.userId(), command.requestId(), result);
                    case "ORDER" -> new PurchaseReservationResult.ExistingOrder(UUID.fromString(result.substring(6)));
                    case "OTHER" -> new PurchaseReservationResult.OtherRequestInProgress(
                            UUID.fromString(result.substring("OTHER:".length())));
                    case "ABSENT", "UNTRUSTED", "PAUSED" -> PurchaseReservationResult.Problem.VERSION_NOT_READY;
                    default -> PurchaseReservationResult.Problem.valueOf(result);
                };
            } catch (RedisException failure) {
                report(permit, started, CallOutcome.CONFIRMATION_UNKNOWN);
                return PurchaseReservationResult.Problem.OUTCOME_UNKNOWN;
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
        metrics.recordDependencyOperation("redis", "reserve", outcome.name());
        metrics.recordCall(Operation.NEW_RESERVATION, permit.phaseAtAcquisition(), outcome,
                java.time.Duration.ofNanos(System.nanoTime() - started));
        metrics.recordBreakerState(Operation.NEW_RESERVATION, breaker.state());
    }

    /**
     * 从当前 Redis 实例读取预占脚本实际使用的轮次和速率。
     * @return 已应用值，尚未设置轮次时为空
     * @throws ResultUnavailableException Redis 调用或令牌账本检查失败
     */
    @Override
    public Optional<AppliedRate> current() throws ResultUnavailableException {
        String answer = call("rate-current");
        return "ABSENT".equals(answer) ? Optional.empty() : Optional.of(readAppliedRate(answer));
    }

    /**
     * 原子应用较新的绝对速率，旧轮及同轮只读现值。
     * @param target 本轮的绝对目标
     * @return 经同一次脚本调用确认的轮次、速率和已保存令牌余额
     * @throws IllegalArgumentException 轮次或速率超出有效范围
     * @throws ResultUnavailableException Redis 未确认应用结果或令牌账本检查失败
     */
    @Override
    public RateUpdate apply(AppliedRate target) throws ResultUnavailableException {
        if (target.round() < 1 || target.tokensPerSecond() < 1 || target.tokensPerSecond() > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("无效的调速目标");
        }
        String answer = call("rate-apply", Long.toString(target.round()), Long.toString(target.tokensPerSecond()),
                Integer.toString(properties.tokenCapacity()), Integer.toString(properties.tokensPerSecond()));
        String[] fields = answer.split(":", -1);
        if (fields.length != 5 || !java.util.Set.of("changed", "initialized", "retained").contains(fields[2])
                || "-".equals(fields[3]) != "-".equals(fields[4])) {
            throw untrusted(answer);
        }
        try {
            return new RateUpdate(new AppliedRate(Long.parseLong(fields[0]), Long.parseLong(fields[1])), fields[2],
                    "-".equals(fields[3]) ? null : Long.valueOf(fields[3]),
                    "-".equals(fields[4]) ? null : Long.valueOf(fields[4]));
        } catch (NumberFormatException failure) {
            throw new ResultUnavailableException(failure);
        }
    }

    /**
     * 把可信的 Redis 轮次答复转换为 Java 值。
     * @param answer 脚本的轮次和速率答复
     * @return 解析后的生效值
     * @throws ResultUnavailableException 脚本返还不可用状态或无法解析的值
     */
    private AppliedRate readAppliedRate(String answer) throws ResultUnavailableException {
        String[] fields = answer.split(":", -1);
        if (fields.length != 2) {
            throw untrusted(answer);
        }
        try {
            return new AppliedRate(Long.parseLong(fields[0]), Long.parseLong(fields[1]));
        } catch (NumberFormatException failure) {
            throw new ResultUnavailableException(failure);
        }
    }

    /**
     * 只读核实全局号，可信数据才能给出未命中或归属冲突。
     * @param version 主库当前的场次版本
     * @param redisServerId 主库保存的该版 Redis 实例基线
     * @param userId 服务端可信用户
     * @param requestId 客户端原号
     * @return 已核实的原占用
     * @throws PurchaseRequestConflictException 原号已属于其他用户或场次
     * @throws ResultUnavailableException 当前版本的数据无法验证
     */
    @Override
    public Optional<PurchaseReservationResult.Held> findExistingReservation(SessionVersion version,
            String redisServerId,
            long userId,
            UUID requestId) throws PurchaseRequestConflictException, ResultUnavailableException {
        if (redisServerId == null || redisServerId.isBlank()) {
            throw untrusted("find");
        }
        String answer = versionCall("find", version, Long.toString(userId), requestId.toString(), redisServerId);
        if (answer.startsWith("HELD:")) {
            return Optional.of(parseHeld(version, userId, requestId, answer));
        }
        return switch (answer) {
            case "NOT_FOUND" -> Optional.empty();
            case "REQUEST_CONFLICT" -> throw new PurchaseRequestConflictException();
            default -> throw untrusted(answer);
        };
    }

    /**
     * 分批轮转有占用的版本。单版读到的条目和实例来自同一次 Lua，异常版本单独交接。
     * @param now 本轮检查上限
     * @param limit 本轮条数及访问版本数上限
     * @return 到期占用和可定位的异常版本
     * @throws ResultUnavailableException 目录或 Redis 调用结果无法确认
     */
    @Override
    public InspectionBatch findDue(Instant now, int limit) throws ResultUnavailableException {
        synchronized (inspectionPage) {
            return readDuePage(now, limit);
        }
    }

    /**
     * 持进程内目录游标扫描一页，每版最多取配置上限和本轮剩余预算的较小值。连接重建使用独立同步边界。
     * @param now 本次确认到期的上限
     * @param limit 最多访问的版本及最多返回的成员数
     * @return 已核对的到期原占用和异常版本
     * @throws ResultUnavailableException 目录或到期成员读取结果未知
     */
    private InspectionBatch readDuePage(Instant now, int limit) throws ResultUnavailableException {
        if (limit < 1) {
            throw new IllegalArgumentException("巡检批量须为正数");
        }
        if (inspectionPage.isEmpty()) {
            String[] page = call("directory", "", "", inspectionCursor, Integer.toString(limit)).split("\\|");
            if (!page[0].matches("[0-9]+")) {
                throw untrusted("directory");
            }
            for (int index = 1; index < page.length; index++) {
                String[] entry = page[index].split(":", -1);
                try {
                    if (entry.length != 2) {
                        throw new IllegalArgumentException("场次与版本格式错误");
                    }
                    inspectionPage.add(new SessionVersion(Long.parseLong(entry[0]), Long.parseLong(entry[1])));
                } catch (IllegalArgumentException failure) {
                    LOGGER.atWarn().addKeyValue("directory_member", page[index]).log("保留无法定位的巡检目录成员");
                }
            }
            inspectionCursor = page[0];
        }
        var found = new ArrayList<DueReservation>();
        var untrusted = new ArrayList<SessionVersion>();
        for (int visited = 0; visited < limit && found.size() < limit && !inspectionPage.isEmpty(); visited++) {
            SessionVersion version = inspectionPage.removeFirst();
            String[] page = versionCall("due", version, Long.toString(now.toEpochMilli()),
                    Integer.toString(Math.min(limit - found.size(), properties.inspectionPerVersionLimit())))
                    .split("\\|");
            if ("UNTRUSTED".equals(page[0])) {
                untrusted.add(version);
            } else if (!"ABSENT".equals(page[0])) {
                for (int index = 1; index < page.length; index++) {
                    int split = page[index].lastIndexOf(':');
                    String stamp = page[index].substring(split + 1);
                    found.add(new DueReservation(parseMember(version, page[index].substring(0, split)),
                            "?".equals(stamp) ? null : parseTime(stamp), page[0]));
                }
            }
        }
        return new InspectionBatch(List.copyOf(found), List.copyOf(untrusted));
    }

    /**
     * 还原 Lua 使用的偏移秒与纳秒。
     * @param stamp 售票窗口内的定长原始到达时刻
     * @return 服务端首次记录的到达时间
     */
    private static Instant parseTime(String stamp) {
        return Instant.ofEpochSecond(Long.parseLong(stamp.substring(0, 17)) + Instant.MIN.getEpochSecond(),
                Long.parseLong(stamp.substring(17)));
    }

    /**
     * 解析已核实的旧占用及其首次到达时刻。
     * @param version 对应场次版本
     * @param userId 原持有人
     * @param requestId 原申请号
     * @param reply Lua 返回的版本与时间
     * @return 可供原号登记的预占
     */
    private static PurchaseReservationResult.Held parseHeld(SessionVersion version, long userId, UUID requestId,
            String reply) {
        String[] fields = reply.split(":");
        return new PurchaseReservationResult.Held(new PurchaseReservation(version.sessionId(),
                Long.parseLong(fields[1]), userId, requestId), parseTime(fields[2]), false);
    }

    /**
     * 按版本解析已经由 Lua 核实的持有关系。
     * @param version 成员所属版本
     * @param member 用户与申请号组合
     * @return 完整原占用
     */
    private static PurchaseReservation parseMember(SessionVersion version, String member) {
        String[] owner = member.split(":", 2);
        return new PurchaseReservation(version.sessionId(), version.reservationVersion(), Long.parseLong(owner[0]),
                UUID.fromString(owner[1]));
    }

    /**
     * 仅为仍在原实例上由同一申请持有的既有巡检成员延期，并保留其他线程已经推迟的时间。
     * @param due 与实例一起读取的原占用
     * @param nextCheckAt 下次检查时间
     * @return 原成员已延期时为真
     * @throws ResultUnavailableException 未确认 Redis 执行结果
     */
    @Override
    public boolean postponeIfHeld(DueReservation due, Instant nextCheckAt) throws ResultUnavailableException {
        PurchaseReservation reservation = due.reservation();
        return switch (call("postpone", Long.toString(reservation.sessionId()),
                Long.toString(reservation.reservationVersion()), Long.toString(reservation.userId()),
                reservation.requestId().toString(), due.redisServerId(), Long.toString(nextCheckAt.toEpochMilli()))) {
            case "POSTPONED" -> true;
            case "ABSENT", "NOT_FOUND" -> false;
            default -> throw untrusted("postpone");
        };
    }

    /**
     * 独立清除售罄原号的待锁票缓存，库存差异留给场次暂停流程。
     * @param request 主库已确认终态的原号
     * @throws ResultUnavailableException Redis 未确认删除
     */
    @Override
    public void evictPending(UUID request) throws ResultUnavailableException {
        if (!"OK".equals(call("pending-evict", request.toString()))) {
            throw untrusted("pending-evict");
        }
    }

    /**
     * 核对原版及全局映射后结清或保留差异，迟到的操作对新占用无影响。
     * @param reservation 来源于主库终态的原占用
     * @param action 主库终态对应的处理
     * @return 仍持有且执行了动作时为真
     * @throws ResultUnavailableException 数据不可信或结清未获答复
     */
    @Override
    public boolean settleIfHeld(PurchaseReservation reservation, Settlement action) throws ResultUnavailableException {
        String[] args = { "settle", Long.toString(reservation.sessionId()),
                Long.toString(reservation.reservationVersion()),
                Long.toString(reservation.userId()), reservation.requestId().toString(), action.name(),
                timeKey(clock.instant()) };
        if (experiment != null && experiment.targets("lose-reservation", reservation.requestId())) {
            args = java.util.Arrays.copyOf(args, args.length + 1);
            args[args.length - 1] = "receipt";
        }
        String response = call(args);
        if (response.startsWith("EVAL_SETTLED:") && experiment != null) {
            experiment.event("reservation_settled", "requestId", reservation.requestId(), "redisMs",
                    Long.parseLong(response.substring("EVAL_SETTLED:".length())), "action", action);
            return true;
        }
        return switch (response) {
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
     * @param version 欲核对的场次版本
     * @return 可用于恢复判断的版本状态
     * @throws ResultUnavailableException Redis 未确认查询
     */
    @Override
    public State readState(SessionVersion version) throws ResultUnavailableException {
        return State.valueOf(versionCall("state", version));
    }

    /**
     * 仅在同一 Redis 实例中准备目标版本。
     * @param version 主库授权准备的版本
     * @param serverId 主库保存的实例标识
     * @param available 初始名额
     * @param saleWindow 售票窗口
     * @return 同版就绪或已启用时为真
     * @throws ResultUnavailableException Redis 未确认操作
     */
    @Override
    public boolean prepareIfAbsent(SessionVersion version, String serverId, long available, TimeWindow saleWindow)
            throws ResultUnavailableException {
        String answer = versionCall("prepare", version, serverId, Long.toString(available),
                timeKey(saleWindow.start()), timeKey(saleWindow.end()),
                Integer.toString(properties.tokensPerSecond()));
        return "READY".equals(answer) || "ENABLED".equals(answer);
    }

    /**
     * 在归还时核实过的版本内按原申请补一次名额。
     * @param version 归还事务见到的开放版本
     * @param server 该版可信实例
     * @param accountId 原单账号
     * @param requestId 建单申请号
     * @return 已补入、待原占用结清或需要换版核实
     * @throws ResultUnavailableException 未确认 Redis 调用结果
     */
    @Override
    public String creditReturnedOrder(SessionVersion version, String server, long accountId, UUID requestId)
            throws ResultUnavailableException {
        String answer = versionCall("credit-return", version, server, Long.toString(accountId), requestId.toString());
        return switch (answer) {
            case "APPLIED", "WAIT" -> answer;
            default -> "REBUILD";
        };
    }

    /**
     * 分页恢复同场有效订单的原申请号。Lua 仅在同版准备期写标记。
     * @param version 待启用版本
     * @param serverId 主库认可的 Redis 实例
     * @param owners 主库按原单读取的账号资格
     * @return 本页已写入或同版已经启用时为真
     * @throws ResultUnavailableException Redis 写入结果无法确认
     */
    @Override
    public boolean seedOrderOwners(SessionVersion version, String serverId,
            List<com.bethere.session.TicketSessionMapper.OrderOwner> owners) throws ResultUnavailableException {
        var arguments = new java.util.ArrayList<String>();
        arguments.add(serverId);
        for (var owner : owners) {
            arguments.add(Long.toString(owner.accountId()));
            arguments.add(owner.requestId());
        }
        String state = versionCall("seed-orders", version, arguments.toArray(String[]::new));
        return "READY".equals(state) || "ENABLED".equals(state);
    }

    /**
     * 在实际运行脚本的 Redis 实例上写入场次最低可用版本。
     * @param version 主库已经封住旧写入的目标版
     * @param serverId 目标版绑定的实例
     * @return Redis 确认目标版已封住先前版本时为真
     * @throws ResultUnavailableException 未确认脚本结果
     */
    @Override
    public boolean fenceBefore(SessionVersion version, String serverId) throws ResultUnavailableException {
        return "FENCED".equals(versionCall("fence", version, serverId));
    }

    /**
     * 按 Redis COUNT 提示逐段清理旧版归属和版本目录，保留无法解析的记录供核查。
     * @param version 已封版并排清的目标版
     * @param serverId 目标版绑定的实例
     * @param cursor 脚本上次已确认的游标
     * @return 继续扫描的游标或 DONE
     * @throws ResultUnavailableException 全局计数不可信或清理结果未知
     */
    @Override
    public String cleanBefore(SessionVersion version, String serverId, String cursor)
            throws ResultUnavailableException {
        String count = Integer.toString(properties.cleanupScanCount());
        String[] page = versionCall("cleanup", version, serverId, cursor, count).split("\\|");
        if (page.length != 2) {
            throw untrusted("cleanup");
        }
        if (!"0".equals(page[1])) {
            LOGGER.atWarn().addKeyValue("version", version).addKeyValue("unrecognized_entries", page[1])
                    .log("已保留无法核实归属的 Redis 残留");
        }
        return page[0];
    }

    /**
     * 原子确认余额仍为零、当前没有到期成员，并读取同一修订号下的持有关系。
     * @param version 主库已开放的版本
     * @param serverId 该版的实例基线
     * @param offset 本页成员起点
     * @param limit 索引页大小
     * @param revision 首次为空，后续携带前一页的修订号
     * @return 同一次 Lua 读取的零额度页面，状态变化等结束当前观察时为空
     * @throws ResultUnavailableException 数据不能核实
     */
    @Override
    public Optional<ZeroQuotaPage> readZeroQuota(SessionVersion version, String serverId, int offset, int limit,
            String revision) throws ResultUnavailableException {
        String[] page = versionCall("zero", version, serverId, Integer.toString(offset), Integer.toString(limit),
                revision).split("\\|");
        if (page.length < 2) {
            if ("RETRY".equals(page[0])) {
                return Optional.empty();
            }
            throw untrusted("zero");
        }
        var held = new ArrayList<PurchaseReservation>();
        for (int index = 2; index < page.length; index++) {
            held.add(parseMember(version, page[index]));
        }
        return Optional.of(new ZeroQuotaPage(page[0], Long.parseLong(page[1]), List.copyOf(held)));
    }

    /**
     * 读取已经暂停新占的版本，逐页返回仍有持有关系的申请号。
     * @param version 当前场次版本
     * @param serverId 主库实例基线
     * @param cursor 当前持有人哈希游标
     * @return 本页原号与下次游标
     * @throws ResultUnavailableException 版本、实例或数据无法核实
     */
    @Override
    public PausedHolds readPausedHolds(SessionVersion version, String serverId, String cursor)
            throws ResultUnavailableException {
        String[] page = versionCall("paused-holds", version, serverId, cursor,
                Integer.toString(properties.inspectionPerVersionLimit())).split("\\|");
        if (!page[0].matches("[0-9]+")) {
            throw untrusted("paused-holds");
        }
        var members = new ArrayList<PurchaseReservation>();
        for (int index = 1; index < page.length; index++) {
            String[] owner = page[index].split(":", 2);
            members.add(new PurchaseReservation(version.sessionId(), version.reservationVersion(),
                    Long.parseLong(owner[0]), UUID.fromString(owner[1])));
        }
        return new PausedHolds(page[0], List.copyOf(members));
    }

    /**
     * 向仍为当前版的数据写入暂停状态。
     * @param version 待暂停的原版本
     * @return Redis 确认同版已暂停时为真
     * @throws ResultUnavailableException Redis 未确认暂停
     */
    @Override
    public boolean pauseIfCurrent(SessionVersion version) throws ResultUnavailableException {
        return "PAUSED".equals(versionCall("pause", version));
    }

    /**
     * 按目标实例和场次版本执行幂等停占。
     * @param version 要停止新占的版本
     * @param serverId Redis 运行实例
     * @return 同一实例已封住新占时为真
     * @throws ResultUnavailableException Redis 无法确认停占
     */
    @Override
    public boolean stopNewReservations(SessionVersion version, String serverId) throws ResultUnavailableException {
        return "STOPPED".equals(versionCall("stop", version, serverId));
    }

    /**
     * 封住全局过滤器，防止已在重建中的旧租约覆盖核账状态。
     * @param serverId 当前 Redis 进程
     * @throws ResultUnavailableException 切换进程或 Lua 结果未知
     */
    @Override
    public void blockUntrustedDirectory(String serverId) throws ResultUnavailableException {
        if (!"STOPPED".equals(call("index-block", serverId))) {
            throw untrusted("index-block");
        }
    }

    /**
     * 对照主库持久授权核实 READY 的初始名额和时段。
     * @param version 主库目标版
     * @param serverId 对应实例
     * @param available 主库授权准备的名额
     * @param window 场次售票窗口
     * @return 对应 Redis 版本已经就绪或启用且可继续使用时为真
     * @throws ResultUnavailableException Redis 未确认核实结果
     */
    @Override
    public boolean matchesPreparation(SessionVersion version, String serverId, long available, TimeWindow window)
            throws ResultUnavailableException {
        String answer = versionCall("check-ready", version, serverId, Long.toString(available),
                timeKey(window.start()), timeKey(window.end()));
        return "READY".equals(answer) || "ENABLED".equals(answer);
    }

    /**
     * 在启用的同一次脚本调用中核对主库授权。重复启用沿用实时数据。
     * @param version 已确认开放的版本
     * @param serverId 主库版本绑定的 Redis 实例
     * @param available 主库授权的初始名额
     * @param window 场次固定的售票窗口
     * @return 同版已启用时为真
     * @throws ResultUnavailableException Redis 未确认启用
     */
    @Override
    public boolean enableIfReady(SessionVersion version, String serverId, long available, TimeWindow window)
            throws ResultUnavailableException {
        return "ENABLED".equals(versionCall("enable", version, serverId, Long.toString(available),
                timeKey(window.start()), timeKey(window.end())));
    }

    /**
     * 调用针对场次版本的脚本操作。
     * @param action 版本操作名
     * @param version 场次版本
     * @param arguments 操作需要的额外参数
     * @return 脚本答复
     * @throws ResultUnavailableException Redis 未确认调用
     */
    private String versionCall(String action, SessionVersion version, String... arguments)
            throws ResultUnavailableException {
        String[] input = new String[arguments.length + 3];
        input[0] = action;
        input[1] = Long.toString(version.sessionId());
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
    String call(String... arguments) throws ResultUnavailableException {
        if (!properties.enabled()) {
            throw new ResultUnavailableException(new IllegalStateException("未配置购票 Redis 地址"));
        }
        String operation = arguments[0];
        var acquired = breaker.tryAcquire();
        metrics.recordBreakerState(Operation.NEW_RESERVATION, breaker.state());
        if (acquired.isEmpty()) {
            metrics.recordDependencyOperation("redis", operation, "breaker_rejected");
            throw new ResultUnavailableException(new IllegalStateException("Redis 业务调用已熔断"));
        }
        try (var permit = acquired.orElseThrow()) {
            try {
                var active = commands();
                if (permit.revoked()) {
                    metrics.recordDependencyOperation("redis", operation, "breaker_rejected");
                    throw new ResultUnavailableException(new IllegalStateException("Redis 业务调用已熔断"));
                }
                String answer = execute(active, arguments);
                permit.complete(true);
                metrics.recordDependencyOperation("redis", operation, "responded");
                return answer;
            } catch (RedisException failure) {
                permit.complete(false);
                metrics.recordDependencyOperation("redis", operation, "failed");
                throw new ResultUnavailableException(failure);
            } finally {
                metrics.recordBreakerState(Operation.NEW_RESERVATION, breaker.state());
            }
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
     * 连接本场预占专线；重用普通客户端的连接选项与超时。
     * @return 专线同步命令视图
     */
    private RedisCommands<String, String> reserveCommands() {
        var existing = reserveConnection;
        if (existing != null && existing.isOpen()) {
            return existing.sync();
        }
        synchronized (this) {
            if (reserveConnection == null || !reserveConnection.isOpen()) {
                if (reserveConnection != null) {
                    reserveConnection.close();
                }
                reserveConnection = client.connect(io.lettuce.core.codec.StringCodec.UTF8, reserveEndpoint);
            }
            return reserveConnection.sync();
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
                throw new RedisConnectionException("未配置购票 Redis 地址");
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
