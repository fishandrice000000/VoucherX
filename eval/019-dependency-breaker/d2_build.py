"""在临时目录构建 D2 专用制品，实验注入点不进入生产源码。"""
import json
from pathlib import Path
import shutil
import subprocess
import tarfile
from tempfile import TemporaryDirectory

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
JAR = "voucherx-0.1.0-SNAPSHOT.jar"


def replace(path, old, new):
    source = path.read_text()
    if source.count(old) != 1:
        raise ValueError(f"{path.name} 实验插入点应恰好出现一次")
    path.write_text(source.replace(old, new))


def build(out):
    out.mkdir(parents=True, exist_ok=False)
    commit = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    with TemporaryDirectory() as temp:
        root = Path(temp)
        archive = root / "source.tar"
        with archive.open("wb") as stream:
            subprocess.run(["git", "archive", commit, "pom.xml", "src/main"], cwd=ROOT, stdout=stream, check=True)
        with tarfile.open(archive) as source:
            source.extractall(root, filter="data")
        directory = root / "src/main/java/com/voucherx/reservation"
        shutil.copyfile(HERE / "D2ReserveProbe.java", directory / "D2ReserveProbe.java")
        store = directory / "LuaReservationStore.java"
        replace(store, "    private final CircuitBreaker breaker;",
                "    private final CircuitBreaker breaker;\n    private final D2ReserveProbe d2;")
        replace(store, "properties.breakerMinimum(), properties.breakerFailurePercent(), properties.breakerProbes());",
                'Boolean.getBoolean("voucherx.d2.bypass") ? Integer.MAX_VALUE : properties.breakerMinimum(),\n'
                "                properties.breakerFailurePercent(), properties.breakerProbes());\n"
                "        d2 = new D2ReserveProbe(properties.timeout(), breaker);")
        replace(store, "                commands = commands();",
                "                commands = d2.route(command.requestId(), permit.phaseAtAcquisition());\n"
                "                if (commands == null) {\n                    commands = commands();\n                }")
        replace(store, "    void shutdown() {", "    void shutdown() {\n        d2.close();")
        subprocess.run(["mvn", "-B", "-Dmaven.test.skip=true", "package"], cwd=root, check=True)
        shutil.copyfile(root / "target" / JAR, out / "d2.jar")
    (out / "source.json").write_text(json.dumps({"commit": commit}) + "\n")
