package com.bethere.common;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadMXBean;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.ContextKey;
import io.opentelemetry.context.Scope;

/** 评测时为采样购票记录同一请求线程在过滤器、凭据查找和第一次读连接上的计时。 */
public final class PurchaseEntryProbe {
    /** 仅在本次同步 HTTP 调用的 OTel 上下文中传递采样记录。 */
    private static final ContextKey<PurchaseEntryProbe> KEY = ContextKey.named("bethere.purchase-entry");
    /** JVM 提供的当前平台线程累计 CPU 时间。 */
    private static final ThreadMXBean CPU = ManagementFactory.getThreadMXBean();
    /** 逐笔记录写到评测端已经回收的应用日志。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(PurchaseEntryProbe.class);
    /** 收到请求时的入口 span 身份。 */
    private final SpanContext http;
    /** 业务过滤器已记录的 UTC 时刻。 */
    private final Instant arrived;
    /** 只有发起本次同步请求的平台或虚拟线程可以写这组读数。 */
    private final Thread owner = Thread.currentThread();
    /** 过滤器刚记录到达时刻后的首次计数。 */
    private final Tick filter = Tick.read();
    /** 查找令牌索引前的读数。 */
    private Tick lookupStart;
    /** 完成索引查询和候选核对后的读数。 */
    private Tick lookupEnd;
    /** 实际执行的候选令牌字节核对次数。 */
    private int comparisons;
    /** 候选核对通过后读取的用户编号，未绑定用户时为空。 */
    private Long authenticatedUser;
    /** 本次业务线程调用购票服务时携带的申请号。 */
    private UUID request;
    /** 第一次业务借连接前的读数。 */
    private Tick borrowStart;
    /** 第一次业务借连接返回后的读数。 */
    private Tick borrowEnd;
    /** Hikari 开始借用的单调时刻。 */
    private long requested;
    /** Hikari 返回连接的单调时刻。 */
    private long acquired;
    /** 首个归类为购票读的物理借用序号。 */
    private long readLease;
    /** 进入该读连接首个 JDBC 方法前的读数。 */
    private Tick firstJdbc;
    /** 该读连接上实际调用的首个 JDBC 方法名。 */
    private String firstMethod;

    /**
     * 关联过滤器的业务时钟和当前请求的 OTel 身份。
     * @param http 采样的入口 span 上下文
     * @param arrived 过滤器记录的 UTC 时刻
     */
    private PurchaseEntryProbe(SpanContext http, Instant arrived) {
        this.http = http;
        this.arrived = arrived;
    }

    /**
     * 仅为已经被 OTel 采样的请求读取计数。
     * @param arrived 入口业务时刻
     * @return 本次请求的记录，未采样时为空
     */
    public static PurchaseEntryProbe sampled(Instant arrived) {
        SpanContext http = Span.current().getSpanContext();
        return http.isSampled() ? new PurchaseEntryProbe(http, arrived) : null;
    }

    /**
     * 把记录传到下游的连接代理，关闭作用域时恢复外层上下文。
     * @return 本次 HTTP 调用持有的作用域
     */
    public Scope attach() {
        return Context.current().with(KEY, this).makeCurrent();
    }

    /**
     * 在当前 HTTP 线程上查找本次记录，异步传递到其他线程的上下文不参与计时。
     * @return 当前线程的入口记录，没有时为空
     */
    static PurchaseEntryProbe current() {
        PurchaseEntryProbe entry = Context.current().get(KEY);
        return entry != null && entry.owner == Thread.currentThread() ? entry : null;
    }

    /** 在收到 Bearer 令牌、即将编码并查索引时读取计数。 */
    public void startLookup() {
        lookupStart = Tick.read();
    }

    /**
     * 记录索引查找与字节核对的结束边界，保存本次用于核对的候选数和身份。
     * @param compared 是否对索引返回的候选执行了字节核对
     * @param userId 核对成功的用户编号，未命中或主办方时为空
     */
    public void endLookup(boolean compared, Long userId) {
        lookupEnd = Tick.read();
        comparisons = compared ? 1 : 0;
        authenticatedUser = userId;
    }

    /**
     * 在解析到业务申请号后的第一次普通池借用前打点。
     * @param id 业务层透传的申请号
     * @return 此次调用是否需要记录返回时刻
     */
    boolean startBorrow(UUID id) {
        if (id == null || request != null) {
            return false;
        }
        request = id;
        borrowStart = Tick.read();
        return true;
    }

    /**
     * 在实际 getConnection 返回后记录线程计数和原有代理计时。
     * @param start 原代理发起借用的单调时刻
     * @param end 连接返回的单调时刻
     */
    void endBorrow(long start, long end) {
        borrowEnd = Tick.read();
        requested = start;
        acquired = end;
    }

    /**
     * 只对已由调用栈识别为购票读的首次借用计时。
     * @param lease 该连接在当前进程内的借用序号
     */
    void bindRead(long lease) {
        readLease = lease;
    }

    /**
     * 在首个读连接上执行实际方法之前留下边界和方法名。
     * @param lease 发生调用的借用序号
     * @param method 驱动调用方法名
     */
    void beforeJdbc(long lease, String method) {
        if (lease == readLease && firstJdbc == null) {
            firstJdbc = Tick.read();
            firstMethod = method;
        }
    }

    /**
     * 核对受理写事务归属，供连接探针保存采样提交的入口身份。
     * @param id 提交连接的业务申请号
     * @return 同一申请的入口 span 身份，其他申请为空
     */
    SpanContext contextFor(UUID id) {
        return id != null && id.equals(request) ? http : null;
    }

    /** 请求退出时写一条记录，异常路径上已完成的边界也会保留。 */
    public void finish() {
        long beforeClock = System.nanoTime();
        Instant utc = Instant.now();
        long afterClock = System.nanoTime();
        LOGGER.atInfo().addKeyValue("event", "purchase_entry_probe").addKeyValue("purchase_request_id", request)
                .addKeyValue("entry_trace", http.getTraceId()).addKeyValue("entry_span", http.getSpanId())
                .addKeyValue("arrived_at", arrived).addKeyValue("tid", nativeThreadId())
                .addKeyValue("clock_at", utc).addKeyValue("clock_before_ns", beforeClock)
                .addKeyValue("clock_after_ns", afterClock)
                .addKeyValue("filter", filter).addKeyValue("scan_start", lookupStart).addKeyValue("scan_end", lookupEnd)
                .addKeyValue("auth_lookup", "indexed").addKeyValue("auth_user", authenticatedUser)
                .addKeyValue("compared", comparisons).addKeyValue("borrow_start", borrowStart)
                .addKeyValue("borrow_end", borrowEnd).addKeyValue("requested_ns", requested)
                .addKeyValue("acquired_ns", acquired).addKeyValue("read_lease", readLease)
                .addKeyValue("first_jdbc", firstJdbc).addKeyValue("first_method", firstMethod).log("购票入口采样计时");
    }

    /**
     * 读取与当前平台线程对应的原生线程编号。
     * @return 线程号，虚拟线程或平台不提供时为负一
     */
    private static long nativeThreadId() {
        if (!Thread.currentThread().isVirtual()) {
            try {
                return Long.parseLong(Files.readSymbolicLink(Path.of("/proc/thread-self")).getFileName().toString());
            } catch (IOException | SecurityException | NumberFormatException unavailable) {
                return -1;
            }
        }
        return -1;
    }

    /**
     * 用两个单调时刻括住读线程计数的成本。计数缺失以负一记录。
     * @param before 读数前的单调纳秒
     * @param cpu 当前线程的累计 CPU 纳秒
     * @param queue 当前线程累计在运行队列等待的纳秒
     * @param after 读数完成后的单调纳秒
     */
    private record Tick(long before, long cpu, long queue, long after) {
        /**
         * 在当前线程上读取 CPU 和运行队列计数。
         * @return 含读数起止边界的快照
         */
        private static Tick read() {
            long before = System.nanoTime();
            long cpu = !Thread.currentThread().isVirtual() && CPU.isCurrentThreadCpuTimeSupported()
                    && CPU.isThreadCpuTimeEnabled() ? CPU.getCurrentThreadCpuTime() : -1;
            long queue = LockSqlProbe.delay();
            return new Tick(before, cpu, queue, System.nanoTime());
        }

        /**
         * 按固定顺序序列化，离线复算保留整数纳秒。
         * @return 读数前、CPU、运行队列、读数后的四列
         */
        @Override
        public String toString() {
            return before + "," + cpu + "," + queue + "," + after;
        }
    }
}
