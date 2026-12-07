package com.voucherx.reservation;

import com.voucherx.activity.ActivityVersion;
import com.voucherx.claim.ClaimRequestConflictException;
import com.voucherx.claim.SubmitClaimCommand;
import com.voucherx.common.ResultUnavailableException;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * 逐笔操作 Redis 名额的边界。适配器持有本进程各活动共用的 newReservationBreaker。只有可能新建占用的调用申请该许可。
 */
public interface RedisReservationStore {

    /**
     * 获准后一次 Lua 先核对主库期望版本及实例基线，再检查领取资格、已领及已有占用。仅在确需新占时检查放行条件、可抢数与令牌，再原子扣减并登记归属及巡检条目。明确业务答复均计入正常调用样本。
     *
     * @param command 核实标记为假的普通提交，携本次到达时刻
     * @param version 主库当前活动版本
     * @param redisServerId 主库为该版保存的实例基线
     * @param allowNewReservation 入口按当前时钟检查积压快照后得到的放行意见，原占用仍可沿用
     * @return 新占、沿用、其他在途号，或区分本地拒绝、明确业务拒绝、连接失败和未知的结果
     */
    ClaimReservationResult reserveOrReuse(SubmitClaimCommand command, ActivityVersion version, String redisServerId,
            boolean allowNewReservation);

    /**
     * 从可信版本只读核对本号原占用。新预占熔断时仍可查询，查询不扣令牌或名额，不写巡检时间。
     *
     * @param version 原号对应活动的主库当前版本
     * @param redisServerId 主库为该版保存的实例基线
     * @param userId 认证用户
     * @param requestId 待核实的原申请号
     * @return 匹配的占用及原版本，可信读取完成且查无匹配时为空
     * @throws ClaimRequestConflictException 可信的全局活跃映射已属于其他用户或活动
     * @throws ResultUnavailableException 读取超时或版本数据尚待核查
     */
    Optional<ClaimReservationResult.Held> findExistingReservation(ActivityVersion version, String redisServerId,
            long userId,
            UUID requestId)
            throws ClaimRequestConflictException, ResultUnavailableException;

    /**
     * 从仍有未结占用的活动版本分批取到期条目，覆盖已过领取期的活动。读取保留原成员，供进程重启或下一轮再发现。
     *
     * @param now 本轮巡检截止时刻，含该时刻
     * @param limit 本次读取的正整数上限
     * @return 可信到期占用及可定位的连续性异常
     * @throws ResultUnavailableException Redis 未返回可信的到期条目
     */
    InspectionBatch findDue(Instant now, int limit) throws ResultUnavailableException;

    /**
     * Redis 同一脚本校验的到期占用、原始时间和执行实例，供补受理事务复核。
     * @param reservation 到期成员对应的完整原占用
     * @param arrivedAt 原始到达时间，证据缺损时为空，只允许延期或按已有终态结清
     * @param redisServerId 脚本同时核实的 Redis 实例基线
     */
    record DueReservation(ClaimReservation reservation, Instant arrivedAt, String redisServerId) {
    }

    /**
     * 一轮有界轮转扫描的结果。
     * @param due 已核对持有关系的到期占用
     * @param untrustedVersions 已定位但数据互相矛盾的版本
     */
    record InspectionBatch(List<DueReservation> due, List<ActivityVersion> untrustedVersions) {
    }

    /**
     * 原子核对完整归属并调整既有巡检成员的分数，迟到的延期不能重建已经结清的成员。
     *
     * @param due 本轮读到的原占用和实例
     * @param nextCheckAt 该成员下次可检查的时刻
     * @return 匹配已有成员并完成延期时为真
     * @throws ResultUnavailableException 延期操作的执行结果待核实
     */
    boolean postponeIfHeld(DueReservation due, Instant nextCheckAt) throws ResultUnavailableException;

    /**
     * 按预占目录分段读取持续零名额的占用证据。仍有到期项待处理、已恢复额度或条目范围发生变化时返回空。
     * @param version 仍开放的目标版本
     * @param serverId 主库保存的该版实例基线
     * @param offset 已核对的条数
     * @param limit 本页允许检查的条数
     * @param revision 首次读取为空字符串，续读时要求保持的 Redis 目录修订号
     * @return 对应零名额下的可信页面，当前不满足核查条件时为空
     * @throws ResultUnavailableException Redis 不可读或数据不可信
     */
    Optional<ZeroQuotaPage> readZeroQuota(ActivityVersion version, String serverId, int offset, int limit,
            String revision) throws ResultUnavailableException;

    /**
     * 同一次 Redis 读取的零名额和在途占用分页证据。
     * @param revision 占用和巡检索引的修订号
     * @param total 该时刻的总占用数
     * @param held 本页核实的原占用
     */
    record ZeroQuotaPage(String revision, long total, List<ClaimReservation> held) {
    }

    /**
     * 在原活动原版本的一次 Lua 中核对四项归属再处理。在途条目已消失或持有人改变时跳过。重复调用最多返还一个名额。
     *
     * @param reservation 已经与主库事实核对的原占用
     * @param action 由已提交事实决定的名额及标记变更
     * @return 匹配原占用并执行指定操作时为真
     * @throws ResultUnavailableException Redis 没有确认操作，保留巡检恢复依据
     */
    boolean settleIfHeld(ClaimReservation reservation, Settlement action) throws ResultUnavailableException;

    /**
     * 一条已确认主库事实对应的原版本操作。
     */
    public enum Settlement {
        /**
         * 清原占用与巡检条目，保留扣过的名额，在领取期内记已领。
         */
        GRANTED,

        /**
         * 清原占用与巡检条目并返还一个名额。
         */
        CLOSED,

        /**
         * 清原占用、返还名额，在原版补存或保留已领标记。
         */
        ALREADY_CLAIMED,

        /**
         * 清原占用并返还一个名额。
         */
        USE_WINDOW_ENDED,

        /**
         * 暂停原版本的新预占，保留原占用和可再次发现的差异条目，交活动核查。
         */
        SOLD_OUT
    }
}
