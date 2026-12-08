package com.bethere.purchase;

import com.bethere.reservation.PurchaseReservation;

/**
 * 前台和巡检共用申请首行登记。在普通池事务中对场次行加共享锁，与换版互斥，再以全局申请号竞争唯一键。
 */
public interface PurchaseRegistrationService {

    /**
     * 核对命令与预占归属，在场次开放或原占用所属版本可信暂停、版本和 Redis 实例基线均匹配且到达时刻符合领取条件时插入待处理行。唯一键冲突退出原事务后核对主库胜者。
     *
     * @param command 当前调用及其到达时刻
     * @param reservation 普通提交取得或只读核实命中的原占用
     * @param redisServerId 获得该预占时由 Lua 核实的实例基线
     * @return 首次提交、匹配的原记录或本次无法受理的原因
     */
    Acceptance accept(SubmitPurchaseCommand command, PurchaseReservation reservation, String redisServerId);

    /**
     * 登记事务结束后交给提交服务的结果。
     */
    public sealed interface Acceptance {

    }

    /**
     * 首次受理或查回原号时返回的已提交事实。
     *
     * @param purchase 归属匹配的详情，查回时也可能已关闭或锁票结束
     * @param firstAcceptance 只有本调用首次提交待处理行时为真，此时才安排首投
     */
    public record Registered(PurchaseDetails purchase, boolean firstAcceptance) implements Acceptance {
    }

    /**
     * 登记失败或仍需查原号的原因。
     */
    public enum Problem implements Acceptance {
        /**
         * 全局号已绑定不同用户或场次。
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
         * 本次到达时刻不满足场次售票窗口。
         */
        OUTSIDE_PURCHASE_WINDOW,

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
