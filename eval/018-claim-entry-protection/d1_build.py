"""在 WSL 临时目录构建两版 D1 实验制品，不切换工作树。"""
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import tarfile
from tempfile import TemporaryDirectory

HERE = Path(__file__).resolve().parent
VERSIONS = {
    "old": ("30181adae9e1a9df3172cd4d447e1626c65d2ac2", "d697335e28e995cdff2772a133afc96941538e8451fffb038bcef178bfb95e6f"),
    "current": ("eefa5bd7235ecae409fad1d9062a812bc43f9bf6", "906a0443cff99d68100fa6267d53e4ccb647747788984c7d4602d2dbdf9e0a12"),
}


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def replace_once(path, anchor, replacement):
    text = path.read_text()
    if text.count(anchor) != 1:
        raise ValueError(f"{path.name} 的实验插入点不唯一: {anchor}")
    path.write_text(text.replace(anchor, replacement))


def instrument(root, arm):
    java = root / "src/main/java/com/voucherx"
    probe = "com.voucherx.claim.D1ReadProbe"
    shutil.copy(HERE / "D1ReadProbe.java", java / "claim")
    service = java / "claim/DefaultClaimSubmissionService.java"
    method = "submitObserved(command, true)" if arm == "current" else "submitObserved(command)"
    original = f"com.voucherx.common.PoolLeaseProbe.withRequest(command.requestId(), () -> {method})"
    replace_once(service, original, f"D1ReadProbe.observe(command.requestId(), () -> {original})")
    anchor = "return switch (registration.accept("
    replace_once(service, anchor, "D1ReadProbe.endReads();\n        " + anchor)
    if arm == "current":
        anchor = "if (probe.maybe()) {"
        replace_once(service, anchor, 'D1ReadProbe.mark(probe.maybe() ? "maybe" : "negative");\n'
                     '        D1ReadProbe.mark(probe.route() == null ? "cold" : "hot");\n        ' + anchor)
    token = "if credit < 1000 then\n    return 'OVERLOADED'"
    lua = root / "src/main/resources/redis/reservations.lua"
    replace_once(lua, token, token.replace("'OVERLOADED'", "'D1_TOKEN'"))
    no_rate = "if not rate then\n    return 'OVERLOADED'"
    replace_once(lua, no_rate, no_rate.replace("'OVERLOADED'", "'D1_NO_RATE'"))
    store = java / "reservation/LuaReservationStore.java"
    anchor = 'return switch (result.split(":", 2)[0]) {'
    # 仅 reserve 的解析分支有 NEW 结果。令牌和硬保护仍返回同一个业务错误。
    anchor += '\n                    case "NEW"'
    replace_once(store, anchor, 'if ("D1_TOKEN".equals(result)) {\n'
                 f'                    {probe}.mark("token");\n                    result = "OVERLOADED";\n'
                 '                } else if ("D1_NO_RATE".equals(result)) {\n'
                 f'                    {probe}.mark("no_rate");\n                    result = "OVERLOADED";\n'
                 '                } else if ("OVERLOADED".equals(result)) {\n'
                 f'                    {probe}.mark("guard");\n                }}\n                ' + anchor)
    auth = java / "identity/PublicationAuthenticationConfig.java"
    anchor = "available = developmentCredentials.credentials();"
    replace_once(auth, anchor, f"available = {probe}.accounts(developmentCredentials.credentials());")


def build(sources, out):
    out.mkdir(parents=True, exist_ok=False)
    manifest = {}
    for arm, (commit, expected) in VERSIONS.items():
        archive = sources / (commit + ".tar")
        if digest(archive) != expected:
            raise ValueError(f"{arm} 源码归档摘要不符")
        with TemporaryDirectory() as temp:
            root = Path(temp)
            with tarfile.open(archive) as tar:
                tar.extractall(root, filter="data")
            instrument(root, arm)
            subprocess.run(["mvn", "-B", "-Dmaven.test.skip=true", "package"], cwd=root, check=True)
            jar = out / (arm + ".jar")
            shutil.copyfile(root / "target/voucherx-0.1.0-SNAPSHOT.jar", jar)
            manifest[arm] = {"commit": commit, "archive_sha256": expected, "jar_sha256": digest(jar)}
    manifest["probe_sha256"] = digest(HERE / "D1ReadProbe.java")
    manifest["build_script_sha256"] = digest(Path(__file__))
    (out / "build.json").write_text(json.dumps(manifest, indent=2) + "\n")


def check_build(out):
    manifest = json.loads((out / "build.json").read_text())
    for arm, (commit, archive) in VERSIONS.items():
        if manifest[arm] != dict(commit=commit, archive_sha256=archive, jar_sha256=digest(out / (arm + ".jar"))):
            raise ValueError(f"{arm} 制品与构建回执不符")
    if (manifest["probe_sha256"] != digest(HERE / "D1ReadProbe.java")
            or manifest["build_script_sha256"] != digest(Path(__file__))):
        raise ValueError("制品与本次探针代码不符")
    return manifest
