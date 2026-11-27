package com.voucherx.common;

/**
 * 依赖没有给出可确认的读取或维护结果。查主库失败、Redis 占用数据不可信等情况通过此异常告知上层。调用方保留原号，不能把它当作查无记录或已完成维护。
 */
@SuppressWarnings("serial")
public final class ResultUnavailableException extends Exception {

    /**
     * 保留本次依赖调用无法确认结果的原因供服务端诊断。
     *
     * @param cause 底层读写失败或数据可信性检查失败的原因
     */
    public ResultUnavailableException(Throwable cause) {
        super(cause);
    }
}
