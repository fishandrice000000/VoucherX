package com.bethere.mock;

import static com.bethere.mock.ChannelProtocol.*;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.DelayQueue;
import java.util.concurrent.Delayed;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.ReentrantLock;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

/** 独立裁决当前 Mock 进程的收付与通知事实，整场保留账目。 */
@Service
public class ChannelLedger {
    /** 评测快照格式版本。 */
    static final String FORMAT = "mock-memory-v1";
    /** 每个支付单及其尝试和通知由一条短锁保护。 */
    private final ReentrantLock[] stripes = new ReentrantLock[256];
    /** 原支付号到原单及历史。 */
    private final Map<UUID, Account> payments = new ConcurrentHashMap<>();
    /** 原订单只允许首次绑定到一个支付号。 */
    private final Map<Long, UUID> orders = new ConcurrentHashMap<>();
    /** 待派发通知按单调钟的截止顺序排列。 */
    private final DelayQueue<ScheduledNotice> pending = new DelayQueue<>();
    /** 本次进程启动标识。 */
    private final String bootId = UUID.randomUUID().toString();
    /** 本次 Mock 初始化时刻。 */
    private final BigDecimal startedAt = now();
    /** 整场产生的尝试数，每次新尝试恰好生成一条通知。 */
    private final LongAdder attemptCount = new LongAdder();
    /** 最近状态的通知数，实时读数允许当下正在执行的单次状态转换。 */
    private final Map<String, LongAdder> deliveryCounts = Map.of("PENDING", new LongAdder(),
            "IN_FLIGHT", new LongAdder(), "ACKNOWLEDGED", new LongAdder(), "EXHAUSTED", new LongAdder());
    /** 待发送及在途通知的总量，跨调度状态转换保持不变。 */
    private final AtomicLong outstanding = new AtomicLong();
    /** 全场回调领取次数。 */
    private final LongAdder sends = new LongAdder();
    /** 最近一笔实收时刻，用于排空窗口与轻量观测。 */
    private final AtomicLong latestPaidMicros = new AtomicLong();

    /** 初始化原支付单条带锁。 */
    public ChannelLedger() {
        Arrays.setAll(stripes, ignored -> new ReentrantLock());
    }

    /** 原单及其尝试历史，所有访问由原支付号的条带锁保护。 */
    private static final class Account {
        /** 最新整单事实。 */
        private Statement statement;
        /** 按原尝试号精确匹配的历史。 */
        private final Map<String, Attempt> attempts = new HashMap<>();

        /** 建立原单的初始状态。
         * @param statement 初始整单事实
         */
        private Account(Statement statement) {
            this.statement = statement;
        }
    }

    /** 一笔原尝试及通知的当前状态。
     * @param result 固定的尝试结果
     * @param delivery 不可变通知状态，可在持锁时整体替换
     */
    record Attempt(Statement result, Delivery delivery) {
    }

    /** 一次原通知的不可变内容、最近领取次数与最终收悉。
     * @param notice 固化原始通知
     * @param sentCount 已领取发送的次数
     * @param status PENDING、IN_FLIGHT、ACKNOWLEDGED 或 EXHAUSTED
     * @param nextSendAt 下次到期的渠道时刻，仅待发送时有值
     * @param acknowledgedAt 实际收到成功 HTTP 回应的渠道时刻
     */
    record Delivery(Notice notice, int sentCount, String status, BigDecimal nextSendAt, BigDecimal acknowledgedAt) {
    }

    /** 到期队列条目使用单调时钟，资金和归档仍使用渠道实时时钟。
     * @param paymentId 原支付号
     * @param attemptId 原尝试号
     * @param dueNanos 到期单调时刻
     */
    record ScheduledNotice(UUID paymentId, String attemptId, long dueNanos) implements Delayed {
        /** 返回相对当前单调时钟的剩余等待。
         * @param unit 要求的时间单位
         * @return 剩余时间
         */
        @Override
        public long getDelay(TimeUnit unit) {
            return unit.convert(dueNanos - System.nanoTime(), TimeUnit.NANOSECONDS);
        }

        /** 以到期先后决定派发顺序。
         * @param other 同一队列的其他通知
         * @return 相对排序值
         */
        @Override
        public int compareTo(Delayed other) {
            return Long.compare(dueNanos - ((ScheduledNotice) other).dueNanos, 0);
        }
    }

    /** 单个时点的独立资金与通知事实。
     * @param format 证据格式
     * @param runId 本场部署标识
     * @param bootId 实际 Mock 进程启动标识
     * @param startedAt 账本创建时刻
     * @param capturedAt 快照的渠道时点
     * @param payments 整单资金事实
     * @param attempts 各尝试和实际回调状态
     */
    record Snapshot(String format, String runId, String bootId, BigDecimal startedAt, BigDecimal capturedAt,
            List<Statement> payments, List<Attempt> attempts) {
    }

    /** 读取已提交的整单资金事实。
     * @param p 原支付号
     * @return 原订单的资金事实
     */
    public Statement query(UUID p) {
        var lock = lock(p);
        lock.lock();
        try {
            return requireAccount(p).statement;
        } finally {
            lock.unlock();
        }
    }

    /** 裁决新尝试或返回该尝试已保存的答复，同时发布资金、原尝试和原始待回调。
     * @param p 原支付号
     * @param a 原尝试号
     * @param binding 原订单绑定
     * @param decline 是否模拟明确拒付
     * @return 该次尝试的确定答复
     */
    public Statement pay(UUID p, String a, Binding binding, boolean decline) {
        if (!ChannelProtocol.validAttempt(a)) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
        }
        Statement outcome;
        String notice;
        var lock = lock(p);
        lock.lock();
        try {
            var account = bind(p, binding);
            var known = account.attempts.get(a);
            if (known != null) {
                return known.result();
            }
            var prior = account.statement;
            BigDecimal now = now();
            String result;
            if (prior.transactionId() != null) {
                result = "ALREADY_PAID";
            } else if ("CLOSED".equals(prior.status()) || now.compareTo(binding.deadline()) >= 0) {
                result = "CLOSED";
                account.statement = withUnfundedStatus(prior, "CLOSED", a, result);
            } else if (decline) {
                result = "DECLINED";
                account.statement = withUnfundedStatus(prior, "OPEN", a, result);
            } else {
                result = "PAID";
                account.statement = new Statement(prior.paymentId(), prior.orderId(), prior.amountCents(),
                        prior.deadline(), "PAID", a, result, UUID.randomUUID().toString(), now,
                        null, null, prior.amountCents(), null);
            }
            outcome = attempt(account.statement, a, result);
            notice = UUID.randomUUID().toString();
            var delivery = new Delivery(new Notice(notice, outcome), 0, "PENDING", now, null);
            account.attempts.put(a, new Attempt(outcome, delivery));
            attemptCount.increment();
            deliveryCounts.get("PENDING").increment();
            outstanding.incrementAndGet();
            pending.add(new ScheduledNotice(p, a, System.nanoTime()));
            if ("PAID".equals(result)) {
                latestPaidMicros.accumulateAndGet(now.movePointRight(6).longValueExact(), Math::max);
            }
        } finally {
            lock.unlock();
        }
        if ("DECLINED".equals(outcome.attemptResult())) {
            ChannelFaultHit.record("pay", "DECLINE", p.toString(), a, notice);
        }
        return outcome;
    }

    /** 关闭未实收原单，首次操作可以写入关闭事实。
     * @param p 原支付号
     * @param binding 原订单绑定
     * @return 已关闭或已收款的事实
     */
    public Statement close(UUID p, Binding binding) {
        var lock = lock(p);
        lock.lock();
        try {
            var account = bind(p, binding);
            var prior = account.statement;
            if ("OPEN".equals(prior.status())) {
                account.statement = withUnfundedStatus(prior, "CLOSED", prior.attemptId(), prior.attemptResult());
            }
            return account.statement;
        } finally {
            lock.unlock();
        }
    }

    /** 退回原交易对应的整笔实收，重放复用首次退款事实。
     * @param p 原支付号
     * @param request 原交易和全额应退分数
     * @return 原整单含已确认退款的资金事实
     */
    public Statement refund(UUID p, Refund request) {
        var lock = lock(p);
        lock.lock();
        try {
            var account = requireAccount(p);
            var prior = account.statement;
            if (prior.transactionId() == null || request.amountCents() != prior.amountCents()
                    || !Objects.equals(request.transactionId(), prior.transactionId())) {
                throw new ResponseStatusException(HttpStatus.CONFLICT);
            }
            if (prior.refundId() == null) {
                account.statement = new Statement(prior.paymentId(), prior.orderId(), prior.amountCents(),
                        prior.deadline(), "REFUNDED", prior.attemptId(), prior.attemptResult(), prior.transactionId(),
                        prior.paidAt(), UUID.randomUUID().toString(), now(), prior.receivedCents(),
                        prior.receivedCents());
            }
            return account.statement;
        } finally {
            lock.unlock();
        }
    }

    /** 等待到期任务并在原单锁内领取该次发送，释放锁后可以发起 HTTP。
     * @return 含本次领取编号的原始通知
     * @throws InterruptedException 等待队列时收到停机中断
     */
    Delivery claim() throws InterruptedException {
        var due = pending.take();
        var lock = lock(due.paymentId());
        lock.lock();
        try {
            var account = requireAccount(due.paymentId());
            var a = account.attempts.get(due.attemptId());
            var d = a.delivery();
            var inFlight = new Delivery(d.notice(), d.sentCount() + 1, "IN_FLIGHT", null, null);
            account.attempts.put(due.attemptId(), new Attempt(a.result(), inFlight));
            deliveryCounts.get("PENDING").decrement();
            deliveryCounts.get("IN_FLIGHT").increment();
            sends.increment();
            return inFlight;
        } finally {
            lock.unlock();
        }
    }

    /** 记录本次发送的实际收悉或失败。只有当前领取者可改动通知状态。
     * @param claimed 本次领取的不可变通知状态
     * @param acknowledged 是否收到 HTTP 2xx
     * @param settings 重试预算与失败退避
     */
    void complete(Delivery claimed, boolean acknowledged, ChannelSettings.Callback settings) {
        var outcome = claimed.notice().statement();
        var p = UUID.fromString(outcome.paymentId());
        var a = outcome.attemptId();
        var lock = lock(p);
        lock.lock();
        try {
            var account = requireAccount(p);
            var attempt = account.attempts.get(a);
            if (attempt.delivery() != claimed) {
                return;
            }
            BigDecimal now = now();
            Delivery next;
            if (acknowledged) {
                next = new Delivery(claimed.notice(), claimed.sentCount(), "ACKNOWLEDGED", null, now);
            } else if (claimed.sentCount() >= settings.maxAttempts()) {
                next = new Delivery(claimed.notice(), claimed.sentCount(), "EXHAUSTED", null, null);
            } else {
                long wait = settings.retryDelays().get(claimed.sentCount() - 1).toNanos();
                next = new Delivery(claimed.notice(), claimed.sentCount(), "PENDING",
                        now.add(BigDecimal.valueOf(wait, 9)), null);
                pending.add(new ScheduledNotice(p, a, System.nanoTime() + wait));
            }
            account.attempts.put(a, new Attempt(attempt.result(), next));
            deliveryCounts.get("IN_FLIGHT").decrement();
            deliveryCounts.get(next.status()).increment();
            if (!"PENDING".equals(next.status())) {
                outstanding.decrementAndGet();
            }
        } finally {
            lock.unlock();
        }
    }

    /** 按固定顺序取得所有条带锁，复制不可变事实的引用，返回后可在锁外序列化。
     * @param runId 本次试验运行标识
     * @return 同一时点的整账
     */
    Snapshot snapshot(String runId) {
        for (var lock : stripes) {
            lock.lock();
        }
        try {
            var capturedAt = now();
            var originals = new ArrayList<Statement>(payments.size());
            var attempts = new ArrayList<Attempt>();
            for (var account : payments.values()) {
                originals.add(account.statement);
                attempts.addAll(account.attempts.values());
            }
            return new Snapshot(FORMAT, runId, bootId, startedAt, capturedAt, originals, attempts);
        } finally {
            for (int i = stripes.length - 1; i >= 0; i--) {
                stripes[i].unlock();
            }
        }
    }

    /** 返回无须遍历账本的实时计数。
     * @param runId 本次试验运行标识
     * @return 轻量过程指标和用于校时的渠道时间
     */
    Map<String, Object> status(String runId) {
        var runtime = Runtime.getRuntime();
        var result = new LinkedHashMap<String, Object>();
        result.put("format", FORMAT);
        result.put("runId", runId);
        result.put("bootId", bootId);
        result.put("startedAt", startedAt);
        result.put("now", now());
        result.put("payments", payments.size());
        result.put("attempts", attemptCount.sum());
        result.put("scheduled", pending.size());
        result.put("sends", sends.sum());
        result.put("outstanding", outstanding.get());
        var counts = new LinkedHashMap<String, Long>();
        deliveryCounts.forEach((state, count) -> counts.put(state, count.sum()));
        result.put("callbacks", counts);
        result.put("lastPaidAt", BigDecimal.valueOf(latestPaidMicros.get(), 6));
        result.put("heapUsedBytes", runtime.totalMemory() - runtime.freeMemory());
        return result;
    }

    /** 检查绑定或为首次请求保留原订单号，调用方须持有原支付号的锁。
     * @param p 原支付号
     * @param binding 原单绑定
     * @return 本进程内的原单
     */
    private Account bind(UUID p, Binding binding) {
        if (binding == null || !binding.valid()) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
        }
        var prior = payments.get(p);
        if (prior != null) {
            if (!prior.statement.matches(binding)) {
                throw new ResponseStatusException(HttpStatus.CONFLICT);
            }
            return prior;
        }
        UUID owner = orders.putIfAbsent(binding.orderId(), p);
        if (owner != null && !owner.equals(p)) {
            throw new ResponseStatusException(HttpStatus.CONFLICT);
        }
        var account = new Account(new Statement(p.toString(), binding.orderId(), binding.amountCents(),
                binding.deadline(), "OPEN", null, null, null, null, null, null, null, null));
        payments.put(p, account);
        return account;
    }

    /** 取得单条支付号的互斥锁。
     * @param p 原支付号
     * @return 固定条带锁
     */
    private ReentrantLock lock(UUID p) {
        return stripes[p.hashCode() & (stripes.length - 1)];
    }

    /** 读取原单，调用方须持有原支付号的锁。
     * @param p 原支付号
     * @return 已建立的原单
     */
    private Account requireAccount(UUID p) {
        var account = payments.get(p);
        if (account == null) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND);
        }
        return account;
    }

    /** 读取渠道独立裁决时钟。
     * @return 微秒精度 Unix 秒
     */
    private static BigDecimal now() {
        var instant = Instant.now().truncatedTo(ChronoUnit.MICROS);
        return BigDecimal.valueOf(instant.getEpochSecond()).add(BigDecimal.valueOf(instant.getNano() / 1000, 6));
    }

    /** 更新无收付款原单的整单和最新尝试状态。
     * @param s 现有原单绑定
     * @param status 整单状态
     * @param a 最近尝试号
     * @param result 最近尝试结果
     * @return 更新后整单事实
     */
    private static Statement withUnfundedStatus(Statement s, String status, String a, String result) {
        return new Statement(s.paymentId(), s.orderId(), s.amountCents(), s.deadline(), status, a, result,
                null, null, null, null, null, null);
    }

    /** 生成该次尝试对应的独立回执，既有实收后的新尝试复用原交易。
     * @param s 已裁决的原单
     * @param a 请求原尝试号
     * @param result 固化尝试结果
     * @return 该次付款回执和通知中的资金依据
     */
    private static Statement attempt(Statement s, String a, String result) {
        if ("PAID".equals(result) || "ALREADY_PAID".equals(result)) {
            return new Statement(s.paymentId(), s.orderId(), s.amountCents(), s.deadline(), "PAID", a, result,
                    s.transactionId(), s.paidAt(), null, null, s.receivedCents(), null);
        }
        return withUnfundedStatus(s, "CLOSED".equals(result) ? "CLOSED" : "OPEN", a, result);
    }
}
