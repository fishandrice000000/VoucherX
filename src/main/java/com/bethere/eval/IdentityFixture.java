package com.bethere.eval;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import com.bethere.checkin.CheckInCommand;
import com.bethere.common.ResultUnavailableException;
import com.bethere.purchase.PurchaseRequestMapper;
import com.bethere.reservation.PurchaseReservation;
import com.bethere.reservation.RedisReservationStore;
import com.bethere.reservation.RedisReservationVersionStore;
import com.bethere.session.SessionVersion;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.bind.annotation.*;

/** 两桶竞争与验票唯一键竞争使用的隔离夹具。所有同步均有等待上限，真实业务事务负责裁决。 */
@RestController
@Profile("test")
@ConditionalOnProperty(name = "bethere.eval.probes", havingValue = "true")
@RequestMapping("/internal/eval")
public final class IdentityFixture {
    /** 两个已登记原号定位同一组建单事务。 */
    private final ConcurrentHashMap<UUID, Race> races = new ConcurrentHashMap<>();
    /** 各验票请求号对应的组。 */
    private final ConcurrentHashMap<String, Gate> gates = new ConcurrentHashMap<>();
    /** 普通池主库的独立读取。 */
    private final JdbcClient db;
    /** 已受理购票的归属。 */
    private final PurchaseRequestMapper requests;
    /** 隔离试次的原版预占操作。 */
    private final RedisReservationStore reservations;
    /** 原单关闭后向 Redis 补回名额的幂等接口。 */
    private final RedisReservationVersionStore versions;
    /** 逐号证据。 */
    private final ExperimentProbe probe;

    /**
     * 装配与业务共用的原号主库、预占接口及证据采集。
     * @param db 独立主库查询入口
     * @param requests 购票申请读取
     * @param reservations 预占结清接口
     * @param versions 原版归还接口
     * @param probe 当前试次记录器
     */
    public IdentityFixture(JdbcClient db, PurchaseRequestMapper requests, RedisReservationStore reservations,
            RedisReservationVersionStore versions, ExperimentProbe probe) {
        this.db = db;
        this.requests = requests;
        this.reservations = reservations;
        this.versions = versions;
        this.probe = probe;
    }

    /**
     * 注册独立场次的两个原号，使其各选一桶。
     * @param pair 两个同账号原号，先受理的原号随后模拟失去 Redis 占用
     */
    @PostMapping("/dual")
    void pair(@RequestBody List<UUID> pair) {
        if (pair.size() != 2 || pair.getFirst().equals(pair.getLast())) {
            throw new IllegalArgumentException("双桶夹具需要两个不同原号");
        }
        var race = new Race(pair.getFirst(), new CountDownLatch(2), new CountDownLatch(1));
        for (UUID id : pair) {
            if (races.putIfAbsent(id, race) != null) {
                throw new IllegalArgumentException("该原号已登记");
            }
        }
    }

    /** 仅记录定向双扣用例实际抵达消费端的完整申请。 */
    private final java.util.concurrent.ConcurrentMap<UUID, PurchaseReservation> delivered = new java.util.concurrent.ConcurrentHashMap<>();

    /**
     * 在消费闸门前记录原占用，供定向请求模拟误释放。
     * @param hold 已验签的真实占用
     */
    public void observe(PurchaseReservation hold) {
        if (races.containsKey(hold.requestId())) {
            delivered.putIfAbsent(hold.requestId(), hold);
        }
    }

    /**
     * 在已受理但未建单的第一笔原号模拟丢失其入口占用，用相同账号实际再提交并受理第二笔。
     * @param id 已登记竞争组的第一笔原号
     * @return 原占用已真实结清时为真
     * @throws ResultUnavailableException Redis 未能确认释放
     */
    @PostMapping("/dual/{id}/retire")
    boolean retire(@PathVariable UUID id) throws ResultUnavailableException {
        Race race = races.get(id);
        var hold = delivered.get(id);
        if (race == null || !race.first().equals(id) || hold == null || requests.findById(id).isPresent()) {
            throw new IllegalStateException("未命中已登记的第一笔待锁原号");
        }
        boolean released = reservations.settleIfHeld(hold, RedisReservationStore.Settlement.CLOSED);
        probe.event("dual_retire", "requestId", id, "released", released);
        return released;
    }

    /**
     * 限定这两个原号分别从 0 桶和 1 桶尝试真实扣减。
     * @param id 购票原号
     * @param normal 正常路由的桶号
     * @return 将要尝试的桶号
     */
    public int firstBucket(UUID id, int normal) {
        Race race = races.get(id);
        return race == null ? normal : race.first().equals(id) ? 0 : 1;
    }

    /**
     * 两笔均完成条件扣桶后，让仍有真实 Redis 占用的第二笔先提交，第一笔随后实际碰撞限购唯一键。
     * @param id 已扣桶的原号
     * @param bucket 已扣桶号
     */
    public void debited(UUID id, int bucket) {
        Race race = races.get(id);
        if (race != null) {
            probe.event("dual_debit", "requestId", id, "bucket", bucket);
            race.debits().countDown();
            await(race.debits());
            if (race.first().equals(id)) {
                await(race.winner());
            }
        }
    }

    /**
     * 成功事务已提交时释放另一个建单者。
     * @param id 成功原号
     */
    public void committed(UUID id) {
        Race race = races.get(id);
        if (race != null && !race.first().equals(id)) {
            race.winner().countDown();
        }
    }

    /**
     * 用原关单保存的账号、场次、版本、实例与建单原号向 Redis 重放一次入口清理。
     * @param orderId 已关闭且曾安排同步的原单
     * @return 原归还脚本的答复
     * @throws ResultUnavailableException Redis 调用未获确认
     */
    @PostMapping("/replay-return/{orderId}")
    String replayReturn(@PathVariable long orderId) throws ResultUnavailableException {
        var original = db.sql("""
                SELECT BIN_TO_UUID(purchase_request_id) FROM ticket_order
                WHERE id=? AND status='CLOSED' AND returned_at IS NOT NULL AND return_sync_due IS NULL
                AND return_sync_server IS NOT NULL
                """).param(orderId).query(String.class).single();
        var details = db.sql("SELECT return_sync_version, return_sync_server FROM ticket_order WHERE id=?")
                .param(orderId).query().singleRow();
        var reservation = requests.findById(UUID.fromString(original)).orElseThrow().reservation();
        return versions.creditReturnedOrder(new SessionVersion(reservation.sessionId(),
                ((Number) details.get("return_sync_version")).longValue()), (String) details.get("return_sync_server"),
                reservation.userId(), reservation.requestId());
    }

    /**
     * 两个真实验票 HTTP 共用到达时刻，或者推进原验票号的重放时刻。
     * @param plan 凭证及本组业务时刻
     */
    @PostMapping("/checkin-clock")
    void checkInClock(@RequestBody CheckInPlan plan) {
        if (plan.ids().isEmpty() || plan.ids().size() > 2 || plan.time() == null) {
            throw new IllegalArgumentException("验票夹具需要一到两个验票号");
        }
        var gate = new Gate(plan.time(), new CountDownLatch(plan.waitForInsert() ? 2 : 0));
        plan.ids().forEach(id -> gates.put(id, gate));
    }

    /**
     * 只为登记过的定向验票号改用本组固定的业务时钟。
     * @param command 原 HTTP 输入
     * @return 替换测试时刻或保持原值的输入
     */
    public CheckInCommand clock(CheckInCommand command) {
        Gate gate = gates.get(command.requestNo());
        return gate == null ? command
                : new CheckInCommand(command.organizerId(), command.ticketId(),
                        command.requestNo(), gate.time());
    }

    /**
     * 在两笔事务都已通过前置验证后，于真实验票 INSERT 之前汇合。
     * @param command 本次实际验票请求
     */
    public void beforeInsert(CheckInCommand command) {
        Gate gate = gates.get(command.requestNo());
        if (gate != null && gate.insert().getCount() > 0) {
            probe.event("checkin_before_insert", "requestNo", command.requestNo(), "ticketId", command.ticketId());
            gate.insert().countDown();
            await(gate.insert());
        }
    }

    /**
     * 超过三秒的夹具不再占用事务，调用方保留失败原件。
     * @param latch 等待的同步点
     */
    private static void await(CountDownLatch latch) {
        try {
            if (!latch.await(3, TimeUnit.SECONDS)) {
                throw new IllegalStateException("定向事务未在三秒内汇合");
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("夹具事务等待中断", ex);
        }
    }

    /**
     * 同账号两桶竞争状态。
     * @param first 第一个获受理并被安排碰撞的原号
     * @param debits 两笔真实扣桶汇合点
     * @param winner 第二笔提交后放行第一笔
     */
    private record Race(UUID first, CountDownLatch debits, CountDownLatch winner) {
    }

    /**
     * 指定验票请求的测试时间和同步方式。
     * @param ids 同组验票请求号
     * @param time 业务时钟的时刻
     * @param waitForInsert 是否须于真实 INSERT 前汇合
     */
    record CheckInPlan(List<String> ids, Instant time, boolean waitForInsert) {
    }

    /**
     * 已绑定到本组验票原号的同步状态。
     * @param time 固定业务时刻
     * @param insert 到达真实 INSERT 的事务数
     */
    private record Gate(Instant time, CountDownLatch insert) {
    }
}
