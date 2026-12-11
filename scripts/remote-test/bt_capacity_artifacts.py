"""构建并核验同一 BeThere 容量系列的私有制品。"""

import fcntl
import json
import os
from pathlib import Path
import re
import shutil
from tempfile import TemporaryDirectory

from bt_archive import FileHashes, measure, raw_files, regular_file
import bt_job


def require_source_lock(path):
    """使用 start-job.sh 继承的描述符确认本进程持有同步与构建共用的锁。"""
    try:
        original = path.lstat()
        if not os.path.samestat(original, os.fstat(9)):
            raise ValueError("容量制品准备缺少继承的源码锁")
        regular_file(original, path)
        fcntl.flock(9, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as error:
        raise ValueError("容量制品准备缺少继承的源码锁") from error


def check_artifact_files(folder, platform, mock):
    """核对平台和 Mock JAR 及实际 Broker 取证类路径的文件内容。"""
    files = raw_files(folder)
    jars = {platform.name, mock.name}
    classes = {name.removeprefix("classes/"): file for name, file in files.items() if name.startswith("classes/")}
    if (set(files) != jars | {"classes/" + name for name in classes}
            or "BtTopicEvidence.class" not in classes or not any(name.endswith(".jar") for name in classes)):
        raise ValueError("容量制品目录与实际 JAR 或 Broker 取证类路径不符")
    hashes = FileHashes()
    return dict(artifacts={name: hashes.digest(files[name]) for name in sorted(jars)},
                classes={name: hashes.digest(file) for name, file in sorted(classes.items())})


def image_id(tag):
    value = bt_job.output("docker", "image", "inspect", "--format", "{{.Id}}", tag)
    if not re.fullmatch(r"sha256:[a-f0-9]{64}", value):
        raise ValueError(f"容量镜像没有有效内容标识 {tag}")
    return value


def build_mock_image(stage, mock, tag, mock_sha):
    """在私有 Docker 上下文使用冻结 Dockerfile 和 JAR，回读镜像内实际 JAR。"""
    context = stage / "mock-context"
    target = context / "target"
    target.mkdir(parents=True)
    shutil.copyfile(bt_job.MOCK.parent.parent / "Dockerfile", context / "Dockerfile")
    shutil.copyfile(mock, target / mock.name)
    bt_job.run("docker", "build", "--tag", tag, context)
    immutable = image_id(tag)
    result = bt_job.output("docker", "run", "--rm", "--network", "none", "--entrypoint", "sha256sum",
                           immutable, "/srv/channel.jar", timeout=20)
    if result.split() != [mock_sha, "/srv/channel.jar"]:
        raise ValueError("容量 Mock 镜像内的 JAR 与冻结制品不同")
    return immutable


def prepare_broker(series, descriptor, write):
    """在 Compose 项目外构建一次 Broker，后续按首场的镜像内容标识部署。"""
    tag = f"bethere-eval-broker:experiment-b-{descriptor['series']}-{descriptor['revision']}"
    pin = series / "broker-image.json"
    if pin.exists() or pin.is_symlink():
        regular_file(pin.lstat(), pin)
        proof = dict(tag=tag, id=image_id(tag))
        if json.loads(pin.read_text()) != proof:
            raise ValueError("健康实验 B 的 Broker 镜像与首场冻结值不符")
        return proof
    bt_job.run("docker", "build", "--tag", tag, bt_job.ROOT / "docker/rocketmq")
    proof = dict(tag=tag, id=image_id(tag))
    write(pin, proof)
    return proof


def prepare(series, descriptor, review, write, metrics):
    """首次构建后原子公布制品目录，同版本复用时逐文件核对并回读镜像内容标识。"""
    revision = descriptor["revision"]
    timestamp = review["buildTimestamp"] if review else int(bt_job.output("git", "show", "-s", "--format=%ct", revision))
    key = dict(series=descriptor["series"], revision=revision, buildTimestamp=timestamp,
               artifactSourceRevision=review["revision"] if review else revision)
    parent = series / ("build-" + revision)
    tag = f"bethere-eval-mock:capacity-{descriptor['series']}-{revision}"
    build = parent / "files"
    manifest = parent / "manifest.json"
    pin = series / "artifacts.json"
    platform, mock = build / bt_job.JAR.name, build / bt_job.MOCK.name
    reused = parent.exists()
    if parent.is_symlink() or pin.is_symlink() or manifest.is_symlink() or (not reused and pin.exists()):
        raise ValueError("容量制品缓存缺少已固定的目录或含链接")

    if reused:
        regular_file(manifest.lstat(), manifest)
        sealed = json.loads(manifest.read_text())
        with measure(metrics, "artifact"):
            actual = check_artifact_files(build, platform, mock)
        with measure(metrics, "mockImage"):
            immutable = image_id(tag)
        proof = dict(key=key, **actual, mockImage=dict(tag=tag, id=immutable))
        if proof != sealed:
            raise ValueError("容量系列已固定的缓存制品或实际 Mock 镜像发生变化")
    else:
        with TemporaryDirectory(dir=series) as tmp:
            stage = Path(tmp)
            capsule = stage / "build"
            staged_files = capsule / "files"
            classes = staged_files / "classes"
            classes.mkdir(parents=True)
            with measure(metrics, "artifact"):
                fresh = bt_job.freeze_build(classes, build_timestamp=timestamp)
                shutil.copyfile(fresh, staged_files / platform.name)
                shutil.copyfile(bt_job.MOCK, staged_files / mock.name)
                actual = check_artifact_files(staged_files, platform, mock)
                if review and actual["artifacts"] != review["artifacts"]:
                    raise ValueError("重建的平台或 Mock JAR 摘要与复核参照不同，尚未部署")
            with measure(metrics, "mockImage"):
                immutable = build_mock_image(stage, staged_files / mock.name, tag, actual["artifacts"][mock.name])
            proof = dict(key=key, **actual, mockImage=dict(tag=tag, id=immutable))
            write(capsule / manifest.name, proof)
            capsule.rename(parent)

    if review and proof["artifacts"] != review["artifacts"]:
        raise ValueError("冻结的平台或 Mock JAR 摘要与复核参照不同，尚未部署")
    if pin.exists():
        regular_file(pin.lstat(), pin)
        if json.loads(pin.read_text()) != proof:
            raise ValueError("缓存制品与本容量系列首场构建摘要不一致")
    else:
        write(pin, proof)
    return platform, mock, build / "classes", proof, "reused" if reused else "built"
