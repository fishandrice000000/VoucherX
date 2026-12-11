package com.bethere.purchase;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mysql.MySQLContainer;

import com.bethere.BeThereApplication;
import com.bethere.session.SessionConfiguration;
import com.bethere.session.SessionPublicationService;
import com.bethere.session.PublishSessionCommand;
import com.bethere.session.PublishSessionResult.Published;
import com.bethere.session.StockBucketMapper;
import com.bethere.session.TimeWindow;
import com.bethere.purchase.PurchaseHandoff.Application;
import com.bethere.order.TicketOrderMapper;
import com.bethere.order.lock.OrderLockResult;
import com.bethere.order.lock.OrderLockResult.Failed;
import com.bethere.order.lock.OrderLockResult.Locked;
import com.bethere.order.lock.OrderLockResult.Retry;
import com.bethere.order.lock.OrderLockService;
import com.bethere.order.lock.OrderLockTransaction;
import com.bethere.observation.PurchaseProcessingMetrics;
import com.bethere.reservation.PurchaseReservation;
import com.bethere.testing.TransactionTestDataSource;
import com.bethere.testing.TransactionTestDataSource.Fault;
import com.zaxxer.hikari.HikariDataSource;

/**
 * 在隔离的真实 MySQL 上验证锁票事务、库存竞争和原号结果查回。
 */
@Testcontainers
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@SpringBootTest(classes = { BeThereApplication.class,
        OrderLockIT.Fixtures.class }, webEnvironment = SpringBootTest.WebEnvironment.NONE, properties = {
                "bethere.purchase.max-bucket-attempts=2",
                "bethere.purchase.lock-wait-seconds=6",
                "mybatis-plus.configuration.default-statement-timeout=8"
        })
final class OrderLockIT {

    /** 主库锁票夹具创建预占时对应的实例基线。 */
    private static final String REDIS_SERVER_ID = "1".repeat(40);

    /** 为锁票场景建立独立 InnoDB 数据库及池。 */
    @Container
    private static final MySQLContainer MYSQL = new MySQLContainer("mysql:8.0")
            .withDatabaseName("bethere_batch2_lock");

    /** 夹具场次可以接收该到达时刻的申请。 */
    private static final Instant WINDOW_START = Instant.parse("2020-01-01T00:00:00Z");

    /** 验证购票资格和锁票处理时刻来自各自的时间来源。 */
    private static final Instant ARRIVED_AT = Instant.parse("2026-01-01T00:00:00.000000123Z");

    /** 大多数场次使用远于本轮验证的截止。 */
    private static final Instant WINDOW_END = Instant.parse("2100-01-01T00:00:00Z");

    /** 在锁票服务之外读取已提交行与锁等待会话。 */
    @Autowired
    private JdbcTemplate jdbc;

    /** 在已有订单事务内归还来源桶。 */
    @Autowired
    private com.bethere.order.OrderInventoryReturn returns;

    /** 用于确认返桶与状态变化在一个事务中提交。 */
    @Autowired
    private org.springframework.transaction.support.TransactionTemplate writes;

    /** 建立首版库存的真实发布服务。 */
    @Autowired
    private SessionPublicationService publications;

    /** 测试模拟已经验签的消息，首次裁决前主库没有申请记录。 */
    private final java.util.Map<UUID, Application> messages = new java.util.concurrent.ConcurrentHashMap<>();

    /** 按号读取已提交的申请状态。 */
    @Autowired
    private PurchaseRequestMapper requests;

    /** 查询已提交的来源券。 */
    @Autowired
    private TicketOrderMapper tickets;

    /** 执行完整的选桶、锁票和原号重放。 */
    @Autowired
    private OrderLockService locks;

    /** 独立调用一次单桶事务，便于在两条库存行上制造真实竞争。 */
    @Autowired
    private OrderLockTransaction transactions;

    /** 查回本人持有的已提交终态。 */
    @Autowired
    private PurchaseQueryService queries;

    /** 核对首次终态和重放各自的计数。 */
    @Autowired
    private PurchaseProcessingMetrics metrics;

    /** 在真实提交点注入可观察的故障。 */
    @Autowired
    private TransactionTestDataSource dataSource;

    /** 在真实 Mapper 语句完成前后安排同步点。 */
    @Autowired
    private PurchaseSqlProbe probe;

    /**
     * 创建由 Spring 注入测试依赖的实例。
     */
    OrderLockIT() {
    }

    /**
     * 隔离每个用例的场次、状态和故障条件。
     */
    @BeforeEach
    void resetDatabase() {
        probe.clear();
        dataSource.faultOnNextTransaction(null);
        jdbc.update("DELETE FROM ticket_order");
        messages.clear();
        jdbc.update("DELETE FROM inventory_bucket");
        jdbc.update("DELETE FROM ticket_session");
        jdbc.update("DELETE FROM audience_account");
        jdbc.update("DELETE FROM organizer");
        jdbc.update("INSERT INTO organizer (id, name) VALUES (1001, '测试主办方')");
        jdbc.update(
                "INSERT INTO audience_account (id, nickname) VALUES (100, '小李'), (101, '小周'), (102, '小吴'), (103, '小郑')");
    }

    /**
     * 竞争同号的锁票调用只提交一次。重放及本人查询均返回同一张来源券。
     *
     * @throws Exception 同号并发未在测试时限内结束，或原号读取失败
     */
    @Test
    void locksConcurrentCopiesOnceAndReplaysOriginalTicket() throws Exception {
        long sessionId = publishOpen(10, 3, WINDOW_END);
        PurchaseReservation reservation = pending(sessionId, 100);
        UUID requestId = reservation.requestId();
        assertThat(requests.findById(requestId)).isEmpty();
        var before = metrics.totals();

        List<OrderLockResult> replies = race(() -> locks.lockTicket(messages.get(requestId)),
                () -> locks.lockTicket(messages.get(requestId)));
        Locked first = replies.stream().map(Locked.class::cast).filter(Locked::firstCompletion).findFirst()
                .orElseThrow();
        Locked replay = new Locked(reservation, first.orderId(), false);
        assertThat(replies).containsExactlyInAnyOrder(first, replay);
        assertThat(locks.lockTicket(messages.get(requestId))).isEqualTo(replay);
        assertThat(queries.findForUser(100, requestId).orElseThrow().order().id()).isEqualTo(first.orderId());
        assertThat(row(requestId).status()).isEqualTo(PurchaseStatus.SUCCEEDED);
        assertThat(row(requestId).arrivedAt()).isEqualTo(ARRIVED_AT);

        assertThat(metrics.totals().firstCompletions() - before.firstCompletions()).isEqualTo(1);
        assertThat(metrics.totals().firstLocks() - before.firstLocks()).isEqualTo(1);
        assertThat(metrics.totals().lockReplays() - before.lockReplays()).isEqualTo(2);
        assertThat(bucketBalances(sessionId)).containsExactly(4L, 2L, 3L);
        assertConservation(sessionId, 1);
    }

    /**
     * 原号记录成交金额、截止和来源桶。原桶只归还一次，资格随后可由新申请取得。
     * @throws Exception 主库原号查询或注册失败
     */
    @Test
    void returnsOriginalBucketOnceAndKeepsLoserBoundToWinner() throws Exception {
        long sessionId = publishOpen(2, 2, WINDOW_END);
        var original = pending(sessionId, 100);
        var loser = pending(sessionId, 100);
        var locked = (Locked) transact(original, 1);
        var order = queries.findForUser(100, original.requestId()).orElseThrow().order();
        assertThat(order.id()).isEqualTo(locked.orderId());
        assertThat(order.status()).isEqualTo("AWAITING_PAYMENT");
        assertThat(order.ticketId()).isNull();
        assertThat(order.sourceBucketNo()).isEqualTo(1);
        assertThat(order.priceCents()).isEqualTo(500);
        assertThat(order.paymentDeadline()).isEqualTo(order.lockedAt().plusSeconds(600));
        assertThat(transact(loser, 0)).isInstanceOf(Failed.class);
        assertThat(writes.execute(status -> returns.release(order.id(), "AWAITING_PAYMENT", "CLOSED")).booleanValue())
                .isTrue();
        assertThat(writes.execute(status -> returns.release(order.id(), "AWAITING_PAYMENT", "CLOSED")).booleanValue())
                .isFalse();
        assertThat(bucketBalances(sessionId)).containsExactly(1L, 1L);
        var next = pending(sessionId, 100);
        assertThat(transact(next, 0)).isInstanceOf(Locked.class);
        assertThat(queries.findForUser(100, loser.requestId()).orElseThrow().winningRequestId())
                .isEqualTo(original.requestId());
    }

    /**
     * 两个已受理原号均通过限领预查并扣到不同桶，败者命中真实限领键后撤回扣减。
     *
     * @throws Exception 并发事务或同步点超过时限
     */
    @Test
    void rollsBackDecrementOnRealPerUserUniqueConflict() throws Exception {
        proveDualLock(100, false);
    }

    /**
     * 对一百个独立账号重复真实限领键竞争，逐组保存尝试扣减及胜败原号。
     * @throws Exception 事务竞争或原件写入失败
     */
    @Test
    void finalDualLock() throws Exception {
        org.junit.jupiter.api.Assumptions.assumeTrue(System.getProperty("final.evidence") != null);
        for (long user = 1_001; user <= 1_100; user++) {
            jdbc.update("INSERT INTO audience_account(id,nickname) VALUES(?,?)", user, "final-" + user);
            proveDualLock(user, true);
        }
    }

    /**
     * 让同一账号的两份完整申请都先扣到库存，再等待主库唯一约束裁决。
     * @param user 参与竞争的账号
     * @param archive 是否追加本轮原件
     * @throws Exception 主库事务、屏障或原件写入失败
     */
    private void proveDualLock(long user, boolean archive) throws Exception {
        long sessionId = publishOpen(2, 2, WINDOW_END);
        PurchaseReservation left = pending(sessionId, user);
        PurchaseReservation right = pending(sessionId, user);
        CyclicBarrier bothChecked = new CyclicBarrier(2);
        AtomicInteger prechecks = new AtomicInteger();
        AtomicInteger successfulDebits = new AtomicInteger();
        AtomicInteger uniqueConflicts = new AtomicInteger();
        probe.on(TicketOrderMapper.class, "findForUser", operation -> {
            Object result = operation.proceed();
            if (prechecks.getAndIncrement() < 2) {
                assertThat((List<?>) result).isEmpty();
                bothChecked.await(5, TimeUnit.SECONDS);
            }
            return result;
        });
        probe.on(StockBucketMapper.class, "decrementIfAvailable", operation -> {
            Object result = operation.proceed();
            if (result.equals(1)) {
                successfulDebits.incrementAndGet();
            }
            return result;
        });
        probe.on(TicketOrderMapper.class, "insertIfPayable", operation -> {
            try {
                return operation.proceed();
            } catch (Throwable failure) {
                for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
                    if (cause instanceof SQLException sql && sql.getErrorCode() == 1062
                            && sql.getMessage().contains("uk_ticket_order_session_user")) {
                        uniqueConflicts.incrementAndGet();
                        break;
                    }
                }
                throw failure;
            }
        });
        var capturedWinner = new java.util.concurrent.atomic.AtomicReference<UUID>();
        probe.on(TicketOrderMapper.class, "winnerAtConflict", operation -> {
            Object result = operation.proceed();
            capturedWinner.set((UUID) ((List<?>) result).getFirst());
            return result;
        });
        try {
            List<OrderLockResult> replies = race(() -> transact(left, 0), () -> transact(right, 1));
            Locked winner = replies.stream().filter(Locked.class::isInstance).map(Locked.class::cast).findFirst()
                    .orElseThrow();
            PurchaseReservation loser = winner.reservation().equals(left) ? right : left;
            if (archive) {
                com.bethere.eval.FinalEvidence.append(java.util.Map.ofEntries(
                        java.util.Map.entry("hit", uniqueConflicts.get() == 1),
                        java.util.Map.entry("accountId", user), java.util.Map.entry("sessionId", sessionId),
                        java.util.Map.entry("left", left.requestId()), java.util.Map.entry("right", right.requestId()),
                        java.util.Map.entry("winner", winner.reservation().requestId()),
                        java.util.Map.entry("loser", loser.requestId()),
                        java.util.Map.entry("prechecks", prechecks.get()),
                        java.util.Map.entry("httpEntryAttempts", 0),
                        java.util.Map.entry("successfulDebitsBeforeRollback", successfulDebits.get()),
                        java.util.Map.entry("uniqueConflicts", uniqueConflicts.get()),
                        java.util.Map.entry("balancesBeforeReturn", bucketBalances(sessionId)),
                        java.util.Map.entry("loserDecision", row(loser.requestId()).failureReason())));
            }
            assertThat(replies).containsExactlyInAnyOrder(winner,
                    new Failed(loser, PurchaseFailureReason.ALREADY_ORDERED, true));
            assertThat(successfulDebits.get()).isEqualTo(2);
            assertThat(uniqueConflicts.get()).isEqualTo(1);
            assertThat(tickets.findByPurchaseRequest(loser.requestId())).isEmpty();
            assertThat(row(loser.requestId()).failureReason()).isEqualTo(PurchaseFailureReason.ALREADY_ORDERED);
            assertThat(bucketBalances(sessionId)).containsExactlyElementsOf(
                    winner.reservation().equals(left) ? List.of(0L, 1L) : List.of(1L, 0L));
            assertConservation(sessionId, 1);
            assertThat(capturedWinner.get()).isEqualTo(winner.reservation().requestId());
            assertThat(writes.execute(tx -> returns.release(winner.orderId(), "AWAITING_PAYMENT", "CLOSED"))
                    .booleanValue()).isTrue();
            var replacement = pending(sessionId, user);
            assertThat(transact(replacement, 0)).isInstanceOf(Locked.class);
            assertThat(queries.findForUser(user, loser.requestId()).orElseThrow().winningRequestId())
                    .isEqualTo(capturedWinner.get());

        } finally {
            probe.clear();
        }
    }

    /**
     * 两个账号的首桶都空，另一桶的最后一张只给一人，另一笔根据主库新快照写售罄。
     *
     * @throws Exception 并发锁票未能按时结束
     */
    @Test
    void usesAnotherBucketAndOnlyLocksTheLastTicketOnce() throws Exception {
        long sessionId = publishOpen(2, 2, WINDOW_END);
        assertThat(transact(pending(sessionId, 101), 0)).isInstanceOf(Locked.class);
        PurchaseReservation left = pending(sessionId, 100);
        PurchaseReservation right = pending(sessionId, 102);
        assertThat(bucketBalances(sessionId)).containsExactly(0L, 1L);

        List<OrderLockResult> replies = race(() -> locks.lockTicket(messages.get(left.requestId())),
                () -> locks.lockTicket(messages.get(right.requestId())));
        Locked winner = replies.stream().filter(Locked.class::isInstance).map(Locked.class::cast).findFirst()
                .orElseThrow();
        PurchaseReservation loser = winner.reservation().equals(left) ? right : left;
        assertThat(replies).containsExactlyInAnyOrder(winner, new Failed(loser, PurchaseFailureReason.SOLD_OUT, true));
        assertThat(locks.lockTicket(messages.get(loser.requestId())))
                .isEqualTo(new Failed(loser, PurchaseFailureReason.SOLD_OUT, false));
        assertThat(bucketBalances(sessionId)).containsExactly(0L, 0L);
        assertConservation(sessionId, 2);
    }

    /**
     * 正余额候选被其他事务抢先扣完，本次预算耗尽时保留待处理，下一次可领到别的桶。
     */
    @Test
    void leavesRequestPendingWhenBudgetEndsWithStockAvailable() {
        long sessionId = publishOpen(3, 3, WINDOW_END);
        assertThat(transact(pending(sessionId, 101), 0)).isInstanceOf(Locked.class);
        PurchaseReservation racing = pending(sessionId, 102);
        PurchaseReservation other = pending(sessionId, 103);
        AtomicBoolean firstSnapshot = new AtomicBoolean(true);
        probe.on(StockBucketMapper.class, "findPositiveBuckets", operation -> {
            Object result = operation.proceed();
            if (firstSnapshot.getAndSet(false)) {
                assertThat(transact(other, 1)).isInstanceOf(Locked.class);
            }
            return result;
        });
        try {
            assertThat(locks.lockTicket(messages.get(racing.requestId()))).isEqualTo(Retry.CONTENTION);
            assertThat(requests.findById(racing.requestId())).isEmpty();
            assertThat(bucketBalances(sessionId)).containsExactly(0L, 0L, 1L);
        } finally {
            probe.clear();
        }
        assertThat(locks.lockTicket(messages.get(racing.requestId()))).isInstanceOf(Locked.class);
        assertConservation(sessionId, 3);
    }

    /**
     * 使用只允许扣减一个候选桶的服务配置，校验首次选择和候选丢失后的裁决。
     */
    @Nested
    @TestPropertySource(properties = "bethere.purchase.max-bucket-attempts=1")
    final class WithOneBucketAttempt {

        /** 由预算为一的 Spring 应用配置装配的锁票服务。 */
        @Autowired
        private OrderLockService singleAttemptLocks;

        /** 核对本组用例实际生效的尝试预算。 */
        @Autowired
        private PurchaseProcessingProperties singleAttemptProperties;

        /** 作用于预算为一的应用上下文的 Mapper 探针。 */
        @Autowired
        private PurchaseSqlProbe singleAttemptProbe;

        /**
         * 由 JUnit 创建本组仅尝试一个桶的用例。
         */
        WithOneBucketAttempt() {
        }

        /**
         * 确认配置覆盖实际绑定到本组锁票服务。
         */
        @BeforeEach
        void usesSingleAttemptConfiguration() {
            assertThat(singleAttemptProperties.maxBucketAttempts()).isEqualTo(1);
        }

        /**
         * 在当前用例结束后移除该应用上下文的 SQL 探针。
         */
        @AfterEach
        void clearProbe() {
            singleAttemptProbe.clear();
        }

        /**
         * 首桶有货时优先从首桶锁票。它扣空后，另一申请的一次尝试发出末券并可原号查回。
         */
        @Test
        void locksLastTicketWithOneAttemptWhenFirstBucketIsEmpty() {
            long sessionId = publishOpen(2, 2, WINDOW_END);
            PurchaseReservation first = pending(sessionId, 100);
            PurchaseReservation last = pending(sessionId, 102);
            AtomicInteger debitAttempts = countDebitAttempts();

            assertThat(singleAttemptLocks.lockTicket(messages.get(first.requestId()))).isInstanceOf(Locked.class);
            assertThat(debitAttempts.get()).isEqualTo(1);
            assertThat(bucketBalances(sessionId)).containsExactly(0L, 1L);

            OrderLockResult result = singleAttemptLocks.lockTicket(messages.get(last.requestId()));
            assertThat(result).isInstanceOfSatisfying(Locked.class, lock -> {
                assertThat(lock.firstCompletion()).isTrue();
                assertThat(singleAttemptLocks.lockTicket(messages.get(last.requestId())))
                        .isEqualTo(new Locked(last, lock.orderId(), false));
                assertThat(tickets.findByPurchaseRequest(last.requestId()).orElseThrow().id())
                        .isEqualTo(lock.orderId());
            });
            assertThat(debitAttempts.get()).isEqualTo(2);
            assertThat(row(last.requestId()).status()).isEqualTo(PurchaseStatus.SUCCEEDED);
            assertThat(bucketBalances(sessionId)).containsExactly(0L, 0L);
            assertConservation(sessionId, 2);
        }

        /**
         * 让真实锁票事务抢先扣空初选候选，验证新快照区分整场售罄与仍有余额。
         *
         * @param bucketCount 桶数与总发行量，三桶时抢先扣减后还有另一桶
         */
        @ParameterizedTest
        @ValueSource(ints = { 2, 3 })
        void usesFreshSnapshotWhenSelectedBucketIsTaken(int bucketCount) {
            long sessionId = publishOpen(bucketCount, bucketCount, WINDOW_END);
            assertThat(transact(pending(sessionId, 101), 0)).isInstanceOf(Locked.class);
            PurchaseReservation request = pending(sessionId, 102);
            PurchaseReservation competitor = pending(sessionId, 103);
            AtomicInteger debitAttempts = countDebitAttempts();
            AtomicInteger snapshotReads = new AtomicInteger();
            OrderLockResult result;
            try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
                singleAttemptProbe.on(StockBucketMapper.class, "findPositiveBuckets", operation -> {
                    Object snapshot = operation.proceed();
                    if (snapshotReads.incrementAndGet() == 1) {
                        assertThat(workers.submit(() -> transact(competitor, 1)).get(5, TimeUnit.SECONDS))
                                .isInstanceOf(Locked.class);
                    }
                    return snapshot;
                });
                result = singleAttemptLocks.lockTicket(messages.get(request.requestId()));
            }
            assertThat(debitAttempts.get()).isEqualTo(1);
            assertThat(snapshotReads.get()).isEqualTo(2);
            assertConservation(sessionId, 2);
            if (bucketCount == 2) {
                assertThat(result).isEqualTo(new Failed(request, PurchaseFailureReason.SOLD_OUT, true));
                assertThat(row(request.requestId()).failureReason()).isEqualTo(PurchaseFailureReason.SOLD_OUT);
                assertThat(bucketBalances(sessionId)).containsExactly(0L, 0L);
            } else {
                assertThat(result).isEqualTo(Retry.CONTENTION);
                assertThat(requests.findById(request.requestId())).isEmpty();
                assertThat(bucketBalances(sessionId)).containsExactly(0L, 0L, 1L);
                assertThat(singleAttemptLocks.lockTicket(messages.get(request.requestId()))).isInstanceOf(Locked.class);
                assertThat(debitAttempts.get()).isEqualTo(2);
                assertConservation(sessionId, 3);
            }
        }

        /**
         * 只计当前调用线程实际执行的扣桶语句，独立竞争方的扣桶另行验证。
         *
         * @return 从登记探针起累计的扣桶尝试数
         */
        private AtomicInteger countDebitAttempts() {
            AtomicInteger attempts = new AtomicInteger();
            Thread caller = Thread.currentThread();
            singleAttemptProbe.on(StockBucketMapper.class, "decrementIfAvailable", operation -> {
                if (Thread.currentThread() == caller) {
                    attempts.incrementAndGet();
                }
                return operation.proceed();
            });
            return attempts;
        }
    }

    /**
     * 锁票线程先等场次行锁，取锁时 MySQL 时钟已跨过截止，库存保持未扣状态。
     *
     * @throws Exception 无法取得隔离连接、协调锁等待或读到锁票结果
     */
    @Test
    void rechecksTimeAfterWaitingForPurchaseLock() throws Exception {
        Instant cutoff = databaseTime().plusSeconds(4);
        long sessionId = publishOpen(1, 1, cutoff.plusSeconds(600));
        PurchaseReservation reservation = pending(sessionId, 100);
        try (var workers = Executors.newVirtualThreadPerTaskExecutor(); Connection holder = independentConnection()) {
            holder.setAutoCommit(false);
            lockSession(holder, sessionId);
            Future<OrderLockResult> result = workers
                    .submit(() -> locks.lockTicket(messages.get(reservation.requestId())));
            awaitStatement("ticket_session", "for share");
            assertThat(databaseTime()).isBefore(cutoff);
            awaitCutoff(cutoff);
            holder.rollback();
            assertThat(result.get(8, TimeUnit.SECONDS))
                    .isEqualTo(new Failed(reservation, PurchaseFailureReason.PAYMENT_WINDOW_TOO_SHORT, true));
        }
        assertThat(row(reservation.requestId()).failureReason())
                .isEqualTo(PurchaseFailureReason.PAYMENT_WINDOW_TOO_SHORT);
        assertThat(bucketBalances(sessionId)).containsExactly(1L);
        assertConservation(sessionId, 0);
    }

    /**
     * 等待库存锁跨过可建单时刻，回滚扣桶并保留同号失败结果。
     *
     * @throws Exception 无法取得隔离连接、协调库存锁或取到锁票结果
     */
    @Test
    void rollsBackWhenStockLockConsumesPaymentWindow() throws Exception {
        Instant cutoff = databaseTime().plusSeconds(4);
        long sessionId = publishOpen(1, 1, cutoff.plusSeconds(600));
        PurchaseReservation reservation = pending(sessionId, 100);
        try (var workers = Executors.newVirtualThreadPerTaskExecutor(); Connection holder = independentConnection()) {
            holder.setAutoCommit(false);
            lockBucket(holder, sessionId);
            Future<OrderLockResult> result = workers
                    .submit(() -> locks.lockTicket(messages.get(reservation.requestId())));
            awaitStatement("update inventory_bucket", "remaining_quantity");
            assertThat(databaseTime()).isBefore(cutoff);
            awaitCutoff(cutoff);
            holder.rollback();
            assertThat(result.get(8, TimeUnit.SECONDS))
                    .isEqualTo(new Failed(reservation, PurchaseFailureReason.PAYMENT_WINDOW_TOO_SHORT, true));
        }
        assertThat(tickets.findByPurchaseRequest(reservation.requestId())).isEmpty();
        assertThat(locks.lockTicket(messages.get(reservation.requestId())))
                .isEqualTo(new Failed(reservation, PurchaseFailureReason.PAYMENT_WINDOW_TOO_SHORT, false));
        assertThat(bucketBalances(sessionId)).containsExactly(1L);
        assertConservation(sessionId, 0);
    }

    /**
     * 已受理申请在领取结束到入场开始之间可发。已领与售罄同时发生时，优先保留已领原因。
     */
    @Test
    void issuesBeforeUseStartsAndChecksAlreadyPurchaseedBeforeSoldOut() {
        long sessionId = publishOpen(1, 1,
                new TimeWindow(WINDOW_START, Instant.parse("2026-02-01T00:00:00Z")),
                new TimeWindow(Instant.parse("2099-01-01T00:00:00Z"), WINDOW_END));
        assertThat(locks.lockTicket(messages.get(pending(sessionId, 100).requestId()))).isInstanceOf(Locked.class);
        PurchaseReservation repeatUser = pending(sessionId, 100);
        assertThat(locks.lockTicket(messages.get(repeatUser.requestId())))
                .isEqualTo(new Failed(repeatUser, PurchaseFailureReason.ALREADY_ORDERED, true));
        PurchaseReservation anotherUser = pending(sessionId, 101);
        assertThat(locks.lockTicket(messages.get(anotherUser.requestId())))
                .isEqualTo(new Failed(anotherUser, PurchaseFailureReason.SOLD_OUT, true));
        assertConservation(sessionId, 1);
    }

    /**
     * 查无、已关闭和已成功但无法核实来源券走各自的可重试结果。
     */
    @Test
    void keepsInvalidAndUnverifiableMessagesOutOfTicketWrites() {
        long sessionId = publishOpen(1, 1, WINDOW_END);
        var known = pending(sessionId, 100);
        assertThat(locks.lockTicket(messages.get(known.requestId()))).isInstanceOf(Locked.class);
        var wrong = new PurchaseReservation(sessionId, 1, 101, known.requestId());
        assertThat(locks.lockTicket(new Application(wrong, ARRIVED_AT, REDIS_SERVER_ID)))
                .isEqualTo(Retry.INVALID_REQUEST);
        var stale = pending(sessionId, 102);
        jdbc.update("UPDATE ticket_session SET reservation_version=2 WHERE id=?", sessionId);
        assertThat(locks.lockTicket(messages.get(stale.requestId()))).isEqualTo(Retry.INVALID_REQUEST);
        assertThat(requests.findById(stale.requestId())).isEmpty();
        assertConservation(sessionId, 1);
    }

    /**
     * 候选库存查询失败时保留待处理。恢复后重新取得空的场次级快照才写售罄。
     */
    @Test
    void neverWritesSoldOutWhenInventoryReadFails() {
        long sessionId = publishOpen(1, 1, WINDOW_END);
        assertThat(locks.lockTicket(messages.get(pending(sessionId, 100).requestId()))).isInstanceOf(Locked.class);
        PurchaseReservation pending = pending(sessionId, 101);
        probe.on(StockBucketMapper.class, "findPositiveBuckets", operation -> {
            throw new DataAccessResourceFailureException("test could not read inventory");
        });
        try {
            assertThat(locks.lockTicket(messages.get(pending.requestId()))).isEqualTo(Retry.PRIMARY_UNAVAILABLE);
            assertThat(requests.findById(pending.requestId())).isEmpty();
        } finally {
            probe.clear();
        }
        assertThat(locks.lockTicket(messages.get(pending.requestId())))
                .isEqualTo(new Failed(pending, PurchaseFailureReason.SOLD_OUT, true));
        assertConservation(sessionId, 1);
    }

    /**
     * 真正的库存桶锁等待超时先于语句时限，结束整笔尝试。库存锁仍未释放时可从另一连接取得场次锁。
     *
     * @throws Exception 独立连接或锁票等待出现测试故障
     */
    @Test
    void rollsBackWholeAttemptOnInnoDbLockTimeout() throws Exception {
        long sessionId = publishOpen(1, 1, WINDOW_END);
        PurchaseReservation pending = pending(sessionId, 100);
        try (var workers = Executors.newVirtualThreadPerTaskExecutor();
                Connection holder = independentConnection();
                Connection checker = independentConnection()) {
            holder.setAutoCommit(false);
            checker.setAutoCommit(false);
            lockBucket(holder, sessionId);
            Future<OrderLockResult> result = workers.submit(() -> locks.lockTicket(messages.get(pending.requestId())));
            awaitStatement("update inventory_bucket", "remaining_quantity");
            assertThat(result.get(10, TimeUnit.SECONDS)).isEqualTo(Retry.CONTENTION);
            lockSession(checker, sessionId);
            checker.rollback();
            assertThat(requests.findById(pending.requestId())).isEmpty();
            assertThat(bucketBalances(sessionId)).containsExactly(1L);
            assertConservation(sessionId, 0);
            holder.rollback();
        }
        assertThat(locks.lockTicket(messages.get(pending.requestId()))).isInstanceOf(Locked.class);
        assertConservation(sessionId, 1);
    }

    /**
     * 使用真实提交与回滚模拟相同的确认丢失。按同一申请号查回或重做后，库存和券均正确。
     */
    @Test
    void resolvesBothActualOutcomesAfterLostLockCommitConfirmation() {
        long sessionId = publishOpen(2, 1, WINDOW_END);
        PurchaseReservation committed = pending(sessionId, 100);
        PurchaseReservation rolledBack = pending(sessionId, 101);

        dataSource.faultOnNextTransaction(Fault.COMMITTED_WITHOUT_ACK);
        assertThat(locks.lockTicket(messages.get(committed.requestId()))).isEqualTo(Retry.COMMIT_UNKNOWN);
        long committedTicket = tickets.findByPurchaseRequest(committed.requestId()).orElseThrow().id();
        assertThat(locks.lockTicket(messages.get(committed.requestId())))
                .isEqualTo(new Locked(committed, committedTicket, false));
        assertConservation(sessionId, 1);

        dataSource.faultOnNextTransaction(Fault.ROLLED_BACK_WITHOUT_ACK);
        assertThat(locks.lockTicket(messages.get(rolledBack.requestId()))).isEqualTo(Retry.COMMIT_UNKNOWN);
        assertThat(requests.findById(rolledBack.requestId())).isEmpty();
        assertConservation(sessionId, 1);
        assertThat(((Locked) locks.lockTicket(messages.get(rolledBack.requestId()))).firstCompletion()).isTrue();
        assertConservation(sessionId, 2);
    }

    /**
     * 模拟插单后数据库请求异常，证明已经执行的扣桶与插券均不会提交。
     */
    @Test
    void rollsBackNewTicketAndStockOnInsertError() {
        long sessionId = publishOpen(1, 1, WINDOW_END);
        PurchaseReservation pending = pending(sessionId, 100);
        probe.on(TicketOrderMapper.class, "insertIfPayable", operation -> {
            operation.proceed();
            throw new org.springframework.dao.CannotAcquireLockException("插单后中断");
        });
        try {
            assertThat(locks.lockTicket(messages.get(pending.requestId()))).isEqualTo(Retry.CONTENTION);
            assertThat(requests.findById(pending.requestId())).isEmpty();
            assertThat(tickets.findByPurchaseRequest(pending.requestId())).isEmpty();
            assertThat(bucketBalances(sessionId)).containsExactly(1L);
        } finally {
            probe.clear();
        }
        assertThat(locks.lockTicket(messages.get(pending.requestId()))).isInstanceOf(Locked.class);
        assertConservation(sessionId, 1);
    }

    /**
     * 通过发布服务建立售票窗口相同的场次，再为本测试开启第一版。
     *
     * @param quantity 初始发行数量
     * @param bucketCount 场次桶数
     * @param cutoff 售票窗口的截止时刻
     * @return 已提交的场次编号
     */
    private long publishOpen(long quantity, int bucketCount, Instant cutoff) {
        TimeWindow window = new TimeWindow(WINDOW_START, cutoff);
        return publishOpen(quantity, bucketCount, window, window);
    }

    /**
     * 发布具备指定领取和入场窗口的场次。
     *
     * @param quantity 初始发行数量
     * @param bucketCount 场次桶数
     * @param saleWindow 领取资格窗口
     * @param admissionWindow 锁票复核时使用的有效期
     * @return 已提交并在测试中置为开放的场次编号
     */
    private long publishOpen(long quantity, int bucketCount, TimeWindow saleWindow, TimeWindow admissionWindow) {
        SessionConfiguration configuration = new SessionConfiguration("锁票测试", 500, quantity, bucketCount,
                saleWindow, admissionWindow);
        Published published = (Published) publications.publish(new PublishSessionCommand(1001,
                UUID.randomUUID().toString(), configuration, ARRIVED_AT));
        jdbc.update("UPDATE ticket_session SET entry_state = 'OPEN', redis_server_id = ? WHERE id = ?",
                REDIS_SERVER_ID, published.sessionId());
        return published.sessionId();
    }

    /**
     * 构造一笔带原始到达时间和实例的完整申请。
     *
     * @param sessionId 已开放场次编号
     * @param userId 本次受理对应的用户
     * @return 用于后续锁票及查回的原预占
     */
    private PurchaseReservation pending(long sessionId, long userId) {
        UUID requestId = UUID.randomUUID();
        PurchaseReservation reservation = new PurchaseReservation(sessionId, 1, userId, requestId);
        messages.put(requestId, new Application(reservation, ARRIVED_AT, REDIS_SERVER_ID));
        return reservation;
    }

    /**
     * 在独立事务尝试指定的桶，供测试准备合法库存变化及同步唯一键竞争。
     *
     * @param reservation 已接受的原预占
     * @param bucketNo 本轮指定的桶号
     * @return 实际事务返回的结果
     */
    private OrderLockResult transact(PurchaseReservation reservation, int bucketNo) {
        return transactions.tryBucket(messages.get(reservation.requestId()), bucketNo).orElseThrow();
    }

    /**
     * 在事务外按全局号读到已提交的申请。
     *
     * @param requestId 本用例已提交的申请号
     * @return 主库中的申请记录
     */
    private PurchaseRequest row(UUID requestId) {
        return requests.findById(requestId).orElseThrow();
    }

    /**
     * 从主库读取按桶号排列的实际余额。
     *
     * @param sessionId 已发布场次编号
     * @return 所有库存桶的余额
     */
    private List<Long> bucketBalances(long sessionId) {
        return jdbc.queryForList(
                "SELECT remaining_quantity FROM inventory_bucket WHERE session_id = ? ORDER BY bucket_no", Long.class,
                sessionId);
    }

    /**
     * 在同一一致性读中核对场次总量、余额及已锁票，统计被验票前后的券都适用。
     *
     * @param sessionId 需要核对的场次
     * @param expectedTickets 本用例预期的已发数量
     */
    private void assertConservation(long sessionId, long expectedTickets) {
        var snapshot = jdbc.queryForMap(
                """
                        SELECT a.total_quantity AS total,
                               (SELECT SUM(b.remaining_quantity) FROM inventory_bucket b WHERE b.session_id = a.id) AS remaining,
                               (SELECT COUNT(*) FROM ticket_order c WHERE c.session_id = a.id AND c.source_bucket_no IS NOT NULL) AS issued
                        FROM ticket_session a
                        WHERE a.id = ?
                        """,
                sessionId);
        long issued = ((Number) snapshot.get("issued")).longValue();
        assertThat(issued).isEqualTo(expectedTickets);
        assertThat(((Number) snapshot.get("remaining")).longValue() + issued)
                .isEqualTo(((Number) snapshot.get("total")).longValue());
    }

    /**
     * 对两个操作同时放行，在各自真实事务结束后收集结果。
     *
     * @param first 第一份锁票操作
     * @param second 第二份锁票操作
     * @return 依提交给执行器的次序返回两个结果
     * @throws Exception 开始同步、SQL 执行或收集结果失败
     */
    private List<OrderLockResult> race(Callable<OrderLockResult> first, Callable<OrderLockResult> second)
            throws Exception {
        CyclicBarrier start = new CyclicBarrier(2);
        try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<OrderLockResult> a = workers.submit(() -> {
                start.await(4, TimeUnit.SECONDS);
                return first.call();
            });
            Future<OrderLockResult> b = workers.submit(() -> {
                start.await(4, TimeUnit.SECONDS);
                return second.call();
            });
            return List.of(a.get(12, TimeUnit.SECONDS), b.get(12, TimeUnit.SECONDS));
        }
    }

    /**
     * 使用相同账号另开独立数据库会话。
     *
     * @return 需要测试释放的原生 JDBC 连接
     * @throws SQLException 隔离主库连接失败
     */
    private Connection independentConnection() throws SQLException {
        return DriverManager.getConnection(MYSQL.getJdbcUrl(), MYSQL.getUsername(), MYSQL.getPassword());
    }

    /**
     * 在独立事务持有场次排他锁，验证锁票的共享锁和超时回滚。
     * @param connection 独立会话
     * @param sessionId 待锁的场次
     * @throws SQLException 场次不存在或无法取得锁
     */
    private void lockSession(Connection connection, long sessionId) throws SQLException {
        try (var statement = connection.prepareStatement(
                "SELECT id FROM ticket_session WHERE id=? FOR UPDATE NOWAIT")) {
            statement.setLong(1, sessionId);
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
            }
        }
    }

    /**
     * 独立锁住场次的 0 号桶，直到持锁事务提交或回滚。
     *
     * @param connection 持锁方的独立事务连接
     * @param sessionId 库存桶所属场次
     * @throws SQLException 库存锁定查询失败
     */
    private void lockBucket(Connection connection, long sessionId) throws SQLException {
        try (var statement = connection.prepareStatement(
                "SELECT bucket_no FROM inventory_bucket WHERE session_id = ? AND bucket_no = 0 FOR UPDATE")) {
            statement.setLong(1, sessionId);
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
            }
        }
    }

    /**
     * 从独立会话读取 MySQL 的当前 UTC 时刻。
     *
     * @return 与库内锁票资格判定相同的时钟时刻
     */
    private Instant databaseTime() {
        return jdbc.queryForObject("SELECT UTC_TIMESTAMP(6)", LocalDateTime.class).toInstant(ZoneOffset.UTC);
    }

    /**
     * 保留持有的行锁，直到数据库时钟到达已设置的截止时刻。
     *
     * @param cutoff 本用例预先保存的入场截止时间
     */
    private void awaitCutoff(Instant cutoff) {
        await().atMost(Duration.ofSeconds(5)).until(() -> !databaseTime().isBefore(cutoff));
    }

    /**
     * 从独立连接观察真实 MySQL 已开始执行目标锁定语句。
     *
     * @param first SQL 的首个识别片段，小写
     * @param second SQL 的另一个识别片段，小写
     */
    private void awaitStatement(String first, String second) {
        await().atMost(Duration.ofSeconds(3)).until(() -> jdbc.queryForList(
                "SELECT INFO FROM information_schema.processlist WHERE ID <> CONNECTION_ID() AND DB = DATABASE() AND INFO IS NOT NULL",
                String.class).stream().map(sql -> sql.toLowerCase(Locale.ROOT))
                .anyMatch(sql -> sql.contains(first) && sql.contains(second)));
    }

    /**
     * 安装真实数据库连接池及测试所需的提交和竞争探针。
     */
    @TestConfiguration(proxyBeanMethods = false)
    static class Fixtures {

        /**
         * 由 Spring 创建当前测试类的数据库配置。
         */
        Fixtures() {
        }

        /**
         * 连接隔离主库并沿用项目对普通池的锁等待配置。
         *
         * @param environment Spring 应用配置
         * @return 带受控提交故障的普通池
         */
        @Bean
        TransactionTestDataSource testDataSource(Environment environment) {
            HikariDataSource pool = new HikariDataSource();
            pool.setJdbcUrl(MYSQL.getJdbcUrl());
            pool.setUsername(MYSQL.getUsername());
            pool.setPassword(MYSQL.getPassword());
            Binder.get(environment).bind("spring.datasource.hikari", Bindable.ofInstance(pool));
            return new TransactionTestDataSource(pool);
        }

        /**
         * 为真实的 SQL 执行设置测试同步点。
         *
         * @return 仅在当前测试配置内启用的探针
         */
        @Bean
        PurchaseSqlProbe purchaseSqlProbe() {
            return new PurchaseSqlProbe();
        }
    }
}
