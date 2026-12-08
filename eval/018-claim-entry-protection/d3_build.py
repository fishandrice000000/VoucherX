"""从当前应用源码构建 D3 临时制品，观察真实预算或旁路模式的故障回查。"""
from pathlib import Path
import shutil
import subprocess
import tarfile
from tempfile import TemporaryDirectory

from d1_build import HERE, digest, replace_once


def build(out, bounded=False):
    root = HERE.parents[1]
    commit = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=root, text=True).strip()
    with TemporaryDirectory() as temp:
        stage = Path(temp)
        archive = stage / "source.tar"
        with archive.open("wb") as stream:
            subprocess.run(["git", "archive", commit, "pom.xml", "src/main"], cwd=root, stdout=stream, check=True)
        with tarfile.open(archive) as source:
            source.extractall(stage, filter="data")
        java = stage / "src/main/java/com/voucherx"
        probe = java / "claim/D1ReadProbe.java"
        shutil.copy(HERE / probe.name, probe)
        replace_once(probe, 'default -> {', 'case "com.voucherx.coupon.UserCouponMapper.findByClaimRequest"'
                     ' -> mark("coupon_sql");\n                default -> {')
        auth = java / "identity/PublicationAuthenticationConfig.java"
        replace_once(auth, "available = developmentCredentials.credentials();",
                     "available = com.voucherx.claim.D1ReadProbe.accounts(developmentCredentials.credentials());")
        post = java / "claim/DefaultClaimSubmissionService.java"
        ref = "com.voucherx.common.PoolLeaseProbe.withRequest(command.requestId(), () -> submitObserved(command, true))"
        replace_once(post, ref, f"D1ReadProbe.observe(command.requestId(), () -> {ref})")
        get = java / "claim/ClaimHttpController.java"
        replace_once(get, "ClaimEntryReads.Permit fallback = null;", """return D1ReadProbe.observe(requestId, () -> observedFind(userId, requestId));
    }

    /**
     * 执行原有过滤器判定与本人原号查回，外层按申请号记录 SQL。
     * @param userId 认证用户编号
     * @param requestId 客户端原申请号
     * @return 主库查回的本人申请
     * @throws ApiProblemException 主库查无本人记录或当前查回不可用
     */
    private ResponseEntity<ClaimDetails> observedFind(long userId, UUID requestId) {
        ClaimEntryReads.Permit fallback = null;""")
        budget = java / "claim/ClaimEntryReads.java"
        acquire = "return (queryOnly ? get : post).acquire();"
        actual = acquire if bounded else "return () -> {};"
        replace_once(budget, acquire, 'D1ReadProbe.mark(queryOnly ? "fallback_get" : "fallback_post");\n        ' + actual)
        if bounded:
            reject = "if (tokens < 1 || running >= parallel) {"
            replace_once(budget, reject, reject + '\n                D1ReadProbe.mark(tokens < 1'
                         ' ? (running >= parallel ? "deny_both" : "deny_rate") : "deny_parallel");')
            replace_once(budget, "running++;", 'running++;\n            D1ReadProbe.mark("inflight_" + running);')
        index = java / "reservation/ClaimEntryIndex.java"
        for anchor, event in [('throw new ResultUnavailableException(new IllegalStateException("过滤器查询熔断"));',
                               "short_circuit"), ("permit.complete(false);", "redis_failure")]:
            replace_once(index, anchor, f'com.voucherx.claim.D1ReadProbe.mark("{event}");\n                {anchor}')
        subprocess.run(["mvn", "-B", "-Dmaven.test.skip=true", "package"], cwd=stage, check=True)
        shutil.copyfile(stage / "target/voucherx-0.1.0-SNAPSHOT.jar", out)
        return dict(commit=commit, bounded=bounded, application_source_sha256=digest(archive), jar_sha256=digest(out),
                    instrumentation_sha256=digest(Path(__file__)), read_probe_sha256=digest(HERE / probe.name))
