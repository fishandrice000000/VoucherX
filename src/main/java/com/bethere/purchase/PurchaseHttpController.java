package com.bethere.purchase;

import java.beans.PropertyEditorSupport;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.TimeoutException;

import org.springframework.http.CacheControl;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.WebDataBinder;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.InitBinder;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import com.bethere.common.ResultUnavailableException;
import com.bethere.reservation.PurchaseEntryIndex;
import com.bethere.http.ApiProblem;
import com.bethere.http.ApiProblemException;

/** 将可信入口参数交给购票服务，将申请结果写成已约定的 HTTP 答复。 */
@RestController
final class PurchaseHttpController implements PurchaseController {
    /** 本场显式开启才注入的隔离实验探针。 */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.bethere.eval.ExperimentProbe experiment;

    /** 受理回执签发与原号验签。 */
    private final PurchaseHandoff handoff;
    /** 负责原号查询与登记编排的提交服务。 */
    private final PurchaseSubmissionService submissions;
    /** 按本人从主库读取原申请。 */
    private final PurchaseQueryService queries;

    /** GET 以可信阴性快速答复，可能存在时再核对本人详情。 */
    private final PurchaseEntryIndex index;
    /** 本人待锁票快照直接答复的次数。 */
    private final Counter pendingHits;
    /** GET 实际调用主库查询的次数，包含故障回查。 */
    private final Counter databaseReads;
    /** 主库已确认待锁票而 Redis 回填通信失败的次数。 */
    private final Counter fillFailures;
    /** GET 独立预留的故障查回预算。 */
    private final PurchaseEntryReads reads;

    /**
     * 初始化两个用户入口。
     * @param submissions 购票提交服务
     * @param queries 主库查询服务
     * @param index 全局原号过滤器
     * @param reads GET 故障回查额度
     * @param handoff 受理承诺模式及凭证服务
     * @param meters 原号 GET 的缓存命中与主库读取计数
     */
    PurchaseHttpController(PurchaseSubmissionService submissions, PurchaseQueryService queries,
            PurchaseEntryIndex index,
            PurchaseEntryReads reads, MeterRegistry meters, PurchaseHandoff handoff) {
        this.handoff = handoff;
        this.pendingHits = meters.counter("bethere.purchase.get.pending.hits");
        this.databaseReads = meters.counter("bethere.purchase.get.database.reads");
        this.fillFailures = meters.counter("bethere.purchase.get.pending.fill.failures");
        this.submissions = submissions;
        this.queries = queries;
        this.index = index;
        this.reads = reads;
    }

    /**
     * 严格转换 GET 的原申请号路径文本。
     * @param binder Spring 当前请求的参数绑定器
     */
    @InitBinder
    void uuidBinding(WebDataBinder binder) {
        binder.registerCustomEditor(UUID.class, new PropertyEditorSupport() {
            /**
             * 将完整 UUIDv4 写入绑定结果。
             * @param text 路径中传入的原号
             */
            @Override
            public void setAsText(String text) {
                setValue(PurchaseSubmitRequestDeserializer.parseId(text));
            }
        });
    }

    /**
     * 根据主库申请或当前预占裁决返回成功状态，也允许返回本人另一在途号。
     * @param userId 认证层绑定的用户
     * @param sessionId 用户申领的场次
     * @param arrivedAt 服务端捕获的入口到达时刻
     * @param request 原号和本次提交意图
     * @return 已确认的申请详情
     * @throws ApiProblemException 请求与场次或者已知业务结果不符
     */
    @Override
    public ResponseEntity<PurchaseDetails> submit(long userId, long sessionId, Instant arrivedAt,
            SubmitRequest request) {
        if (sessionId < 1) {
            throw new ApiProblemException(HttpStatus.BAD_REQUEST, ApiProblem.Code.INVALID_REQUEST);
        }
        return switch (submissions.submit(new SubmitPurchaseCommand(userId, sessionId, request.requestId(),
                arrivedAt, request.verifyExistingReservation()))) {
            case PurchaseSubmissionResult.Recorded recorded -> {
                var purchase = recorded.purchase();
                boolean pending = purchase.status() == PurchaseStatus.PENDING;
                var response = ResponseEntity.status(pending ? HttpStatus.ACCEPTED : HttpStatus.OK);
                if (pending && handoff.broker()) {
                    response.header(PurchaseHandoff.RECEIPT,
                            handoff.receipt(userId, purchase.requestId(), purchase.sessionId()));
                }
                yield response.body(purchase);
            }
            case PurchaseSubmissionResult.OtherRequestInProgress other ->
                throw new InProgress(other.existingRequestId());
            case PurchaseSubmissionResult.Problem problem -> throw map(problem);
        };
    }

    /**
     * 按原号读取本人结果。短期快照来自持久化确认，主库已有结果时凭证不能覆盖业务裁决。
     * @param userId 服务端认证的用户
     * @param requestId 需要查回的全局申请号
     * @param receipt 可选的签名受理回执
     * @return 已核实的本人申请详情
     * @throws ApiProblemException 未查到本人记录或主库无法核实
     */
    @Override
    public ResponseEntity<PurchaseDetails> find(long userId, UUID requestId, String receipt) {
        Long promised = handoff.verifiedSession(userId, requestId, receipt);
        PurchaseEntryReads.Permit fallback = null;
        UUID fillToken = null;
        try {
            var probe = index.lookupPending(userId, requestId);
            if (probe.session() != null) {
                pendingHits.increment();
                var pending = new PurchaseDetails(requestId, probe.session(), PurchaseStatus.PENDING, null, null, null);
                return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(pending);
            }
            fillToken = probe.token();
            if (!probe.maybe() && promised == null) {
                throw new ApiProblemException(HttpStatus.NOT_FOUND, ApiProblem.Code.PURCHASE_NOT_FOUND);
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new ApiProblemException(HttpStatus.SERVICE_UNAVAILABLE, ApiProblem.Code.TEMPORARILY_UNAVAILABLE);
        } catch (TimeoutException rebuilding) {
            throw new ApiProblemException(HttpStatus.SERVICE_UNAVAILABLE, ApiProblem.Code.TEMPORARILY_UNAVAILABLE);
        } catch (ResultUnavailableException unavailable) {
            fallback = reads.acquire(true, requestId);
            if (fallback == null) {
                throw new ApiProblemException(HttpStatus.SERVICE_UNAVAILABLE, ApiProblem.Code.TEMPORARILY_UNAVAILABLE);
            }
        }
        try (var permit = fallback) {
            databaseReads.increment();
            var found = experiment == null || permit == null ? queries.findForUser(userId, requestId)
                    : experiment.read(requestId, "fallback_get", () -> queries.findForUser(userId, requestId));
            if (found.isEmpty() && handoff.broker()) {
                // 缓存失效后先查库。签名和原预占标记只在消费者尚未完成登记时兜底。
                Long session = promised != null ? promised : index.confirmedSession(userId, requestId);
                if (session != null) {
                    return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(
                            new PurchaseDetails(requestId, session, PurchaseStatus.PENDING, null, null, null));
                }
            }
            PurchaseDetails purchase = found.orElseThrow(
                    () -> new ApiProblemException(HttpStatus.NOT_FOUND, ApiProblem.Code.PURCHASE_NOT_FOUND));
            if (fillToken != null && purchase.status() == PurchaseStatus.PENDING) {
                try {
                    index.cachePending(userId, requestId, purchase.sessionId(), fillToken);
                } catch (ResultUnavailableException unavailable) {
                    // 主库快照已提交，回填故障不改变本次答复。
                    fillFailures.increment();
                }
            }
            return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(purchase);
        } catch (ResultUnavailableException failure) {
            throw new ApiProblemException(HttpStatus.SERVICE_UNAVAILABLE, ApiProblem.Code.TEMPORARILY_UNAVAILABLE);
        }
    }

    /**
     * 转换提交拒绝，保证依赖故障、预占未知和业务冲突保持原口径。
     * @param problem 提交服务的裁决
     * @return 公开的 HTTP 问题
     */
    private static ApiProblemException map(PurchaseSubmissionResult.Problem problem) {
        HttpStatus status = switch (problem) {
            case SESSION_NOT_FOUND -> HttpStatus.NOT_FOUND;
            case BUSY, ENTRY_NOT_READY, UNAVAILABLE, OUTCOME_UNKNOWN -> HttpStatus.SERVICE_UNAVAILABLE;
            default -> HttpStatus.CONFLICT;
        };
        ApiProblem.Code code = problem == PurchaseSubmissionResult.Problem.UNAVAILABLE
                ? ApiProblem.Code.TEMPORARILY_UNAVAILABLE
                : ApiProblem.Code.valueOf(problem.name());
        return new ApiProblemException(status, code);
    }

    /**
     * 返回认证、业务拒绝及依赖失败的统一响应。
     * @param problem 公开错误状态及错误码
     * @return 适用于提交及查询的错误体
     */
    @ExceptionHandler(ApiProblemException.class)
    ResponseEntity<ApiProblem> replyProblem(ApiProblemException problem) {
        var response = ResponseEntity.status(problem.status()).cacheControl(CacheControl.noStore());
        if (problem.status() == HttpStatus.UNAUTHORIZED) {
            response.header(HttpHeaders.WWW_AUTHENTICATE, "Bearer");
        }
        return response.body(new ApiProblem(problem.code(), null));
    }

    /**
     * 处理正文或者路径解析错误。
     * @return HTTP 400 和统一错误体
     */
    @ExceptionHandler({ HttpMessageNotReadableException.class, MethodArgumentTypeMismatchException.class })
    ResponseEntity<ApiProblem> invalidRequest() {
        return replyProblem(new ApiProblemException(HttpStatus.BAD_REQUEST, ApiProblem.Code.INVALID_REQUEST));
    }

    /**
     * 同账号在途时携带已核实归属的另一申请号。
     * @param conflict 同一场次另一笔在途事实
     * @return HTTP 409 及可继续查询的号
     */
    @ExceptionHandler(InProgress.class)
    ResponseEntity<ApiProblem> replyInProgress(InProgress conflict) {
        return ResponseEntity.status(HttpStatus.CONFLICT)
                .body(new ApiProblem(ApiProblem.Code.OTHER_REQUEST_IN_PROGRESS, conflict.requestId));
    }

    /** 只在已证实为本人的另一在途号时构造的 HTTP 答复依据。 */
    @SuppressWarnings("serial")
    private static final class InProgress extends RuntimeException {
        /** 可以告知用户的本人另一号。 */
        private final UUID requestId;

        /**
         * 保存经 Redis 验证的本人另一号。
         * @param requestId 同账号同场次持有预占的其他号
         */
        private InProgress(UUID requestId) {
            this.requestId = requestId;
        }
    }
}
