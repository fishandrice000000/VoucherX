package com.bethere.identity;

/** 购票、取票或操作原订单的观众的 HTTP 身份契约。认证拦截器在读取业务正文前写入可信编号。 */
public interface AuthenticatedAudience {

    /** 当前认证主体在票务主库中的编号。 */
    String USER_ID = "bethere.userId";
}
