package com.voucherx.claim;

import com.voucherx.common.ResultUnavailableException;
import com.voucherx.reservation.ClaimReservation;
import java.util.Optional;

/**
 * 申请主库首行的两个事务入口。各自在普通池事务中对活动行加共享锁，与换版互斥，再以全局申请号竞争唯一键。
 */
public interface ClaimRegistrationService {

    /**
     * 核对命令与预占归属，在活动仍开放、版本和 Redis 实例基线均匹配且到达时刻符合领取条件时插入待处理行。唯一键冲突退出原事务后核对主库胜者。
     *
     * @param command 当前调用及其到达时刻
     * @param reservation 普通提交取得或只读核实命中的原占用
     * @param redisServerId 获得该预占时由 Lua 核实的实例基线
     * @return 首次提交、匹配的原记录或本次无法受理的原因
     */
    Acceptance accept(SubmitClaimCommand command, ClaimReservation reservation, String redisServerId);

    /**
     * 巡检持活动共享锁核实原版及实例基线后，尝试插入永久关闭行，遇到重复键后在新事务读取胜者。调用方须核对返回行的完整归属，才可结清原预占。
     *
     * @param reservation 到期条目携带的活动、原版本、用户及申请号
     * @param redisServerId 与占用在同一次 Redis 读取中核实的实例基线
     * @return 已提交的关闭行或同号胜者，关闭资格已失效且无原行时为空
     * @throws ResultUnavailableException 主库锁等待、提交或复查未能给出确定结果，此时保留占用
     */
    Optional<ClaimRequest> closeIfAbsent(ClaimReservation reservation, String redisServerId)
            throws ResultUnavailableException;

    /**
     * 登记事务结束后交给提交服务的结果。
     */
    public sealed interface Acceptance {

    }

    /**
     * 首次受理或查回原号时返回的已提交事实。
     *
     * @param claim 归属匹配的详情，查回时也可能已关闭或发券结束
     * @param firstAcceptance 只有本调用首次提交待处理行时为真，此时才安排首投
     */
    public record Registered(ClaimDetails claim, boolean firstAcceptance) implements Acceptance {
    }

    /**
     * 登记失败或仍需查原号的原因。
     */
    public enum Problem implements Acceptance {
        /**
         * 全局号已绑定不同用户或活动。
         */
        REQUEST_CONFLICT,

        /**
         * 状态或版本校验未通过，已先核实同号记录，旧预占不能用于当前版本。
         */
        ENTRY_CHANGED,

        /**
         * 本次使用的 Redis 实例基线在登记时已经缺失或不一致，保留原预占待核实。
         */
        RESERVATION_UNVERIFIED,

        /**
         * 本次到达时刻不满足活动领取窗口。
         */
        OUTSIDE_CLAIM_WINDOW,

        /**
         * 已确认本次未提交，主库暂不可用，或同号竞争后暂未取得胜者。调用方保留原号和预占。
         */
        UNAVAILABLE,

        /**
         * 本次受理事务可能已提交，保留原号和预占等待查回。
         */
        OUTCOME_UNKNOWN
    }
}
