package com.bethere.messaging;

/** 根据 RocketMQ 消息类型定位原业务记录，处理进入共用后台并发预算。 */
public interface BusinessHandler {
    /**
     * 返回处理器订阅的标签。
     * @return 该处理器的唯一业务类型
     */
    String kind();

    /**
     * 核实或提交业务裁决。
     * @param id 消息携带的原业务号
     * @return 已确认业务结果时为真，仍需恢复时为假
     */
    boolean handle(String id);
}
