import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from bt_capacity import MOCK, PLATFORM, prepared_artifacts_match, write
from bt_capacity_artifacts import build_mock_image, prepare, prepare_broker
from bt_job import digest


class CapacityArtifactsTest(unittest.TestCase):
    def test_broker_uses_one_series_image_and_rejects_a_changed_tag(self):
        descriptor = dict(series="a" * 12, revision="b" * 40)
        tag = "bethere-eval-broker:experiment-b-" + "a" * 12 + "-" + "b" * 40
        image = "sha256:" + "c" * 64
        with tempfile.TemporaryDirectory() as tmp:
            series = Path(tmp)
            with (patch("bt_capacity_artifacts.bt_job.run") as build,
                  patch("bt_capacity_artifacts.image_id", return_value=image) as inspect):
                expected = dict(tag=tag, id=image)
                self.assertEqual(expected, prepare_broker(series, descriptor, write))
                self.assertEqual(expected, json.loads((series / "broker-image.json").read_text()))
                self.assertEqual(expected, prepare_broker(series, descriptor, write))
                build.assert_called_once()
                self.assertEqual(("docker", "build", "--tag", tag), build.call_args.args[:-1])
                inspect.return_value = "sha256:" + "d" * 64
                with self.assertRaisesRegex(ValueError, "Broker 镜像与首场冻结值不符"):
                    prepare_broker(series, descriptor, write)

    def test_fresh_cached_and_drifted_artifacts_are_distinguished(self):
        frozen = dict(series="a" * 12, revision="b" * 40)
        image = "sha256:" + "c" * 64
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            series = root / frozen["series"]
            series.mkdir()
            platform_input, mock_input = root / PLATFORM, root / MOCK

            def build(classes, build_timestamp):
                self.assertEqual(1796938714, build_timestamp)
                platform_input.write_bytes(b"platform")
                mock_input.write_bytes(b"mock")
                (classes / "BtTopicEvidence.class").write_bytes(b"compiled evidence reader")
                (classes / "rocketmq.jar").write_bytes(b"runtime dependency")
                return platform_input

            with (patch("bt_capacity_artifacts.bt_job.JAR", platform_input),
                  patch("bt_capacity_artifacts.bt_job.MOCK", mock_input),
                  patch("bt_capacity_artifacts.bt_job.freeze_build", side_effect=build) as mvn,
                  patch("bt_capacity_artifacts.bt_job.output", return_value="1796938714"),
                  patch("bt_capacity_artifacts.build_mock_image", return_value=image) as docker_build,
                  patch("bt_capacity_artifacts.image_id", return_value=image) as inspect):
                first_timing = {}
                platform, mock, classes, proof, mode = prepare(series, frozen, None, write, first_timing)
                self.assertEqual("built", mode)
                self.assertEqual({"artifact", "mockImage"}, first_timing.keys())
                self.assertEqual(proof, json.loads((series / "artifacts.json").read_text()))
                self.assertEqual({"BtTopicEvidence.class", "rocketmq.jar"}, set(proof["classes"]))
                self.assertEqual(digest(platform), proof["artifacts"][PLATFORM])
                self.assertEqual(digest(mock), proof["artifacts"][MOCK])
                self.assertEqual(image, proof["mockImage"]["id"])
                platform_input.unlink()
                mock_input.unlink()
                later_timing = {}
                self.assertEqual((platform, mock, classes, proof, "reused"),
                                 prepare(series, frozen, None, write, later_timing))
                self.assertEqual({"artifact", "mockImage"}, later_timing.keys())
                mvn.assert_called_once()
                docker_build.assert_called_once()
                inspect.assert_called_once_with(proof["mockImage"]["tag"])
                inspect.return_value = "sha256:" + "d" * 64
                with self.assertRaisesRegex(ValueError, "实际 Mock 镜像"):
                    prepare(series, frozen, None, write, {})
                inspect.return_value = image
                (classes / "rocketmq.jar").write_bytes(b"other dependency")
                with self.assertRaisesRegex(ValueError, "缓存制品"):
                    prepare(series, frozen, None, write, {})
                with self.assertRaisesRegex(ValueError, "缺少已固定"):
                    prepare(series, dict(frozen, revision="d" * 40), None, write, {})

                fresh = dict(artifacts=proof["artifacts"], buildMode="reused", buildTimestamp=1796938714,
                             artifactSourceRevision=frozen["revision"], preparedArtifacts=proof)
                runtime = dict(containers={"mock-channel": {"image": image}},
                               deployedMockJarSha256=proof["artifacts"][MOCK])
                self.assertTrue(prepared_artifacts_match(fresh, runtime, frozen))
                self.assertFalse(prepared_artifacts_match(
                    fresh, dict(runtime, deployedMockJarSha256="d" * 64), frozen,
                ))
                self.assertFalse(prepared_artifacts_match(
                    fresh, dict(runtime, containers={"mock-channel": {"image": "sha256:" + "d" * 64}}), frozen,
                ))

    def test_first_mock_image_uses_real_dockerfile_and_cached_jar_in_private_context(self):
        image = "sha256:" + "e" * 64
        tag = "bethere-eval-mock:capacity-frozen"
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            source = root / "mock-channel"
            source.mkdir()
            dockerfile = b"FROM test-image\nCOPY target/" + MOCK.encode() + b" /srv/channel.jar\n"
            (source / "Dockerfile").write_bytes(dockerfile)
            frozen_jar = root / MOCK
            frozen_jar.write_bytes(b"frozen mock content")
            sha = digest(frozen_jar)

            def build(*args):
                self.assertEqual(("docker", "build", "--tag", tag), args[:-1])
                context = args[-1]
                self.assertEqual(dockerfile, (context / "Dockerfile").read_bytes())
                self.assertEqual(sha, digest(context / "target" / MOCK))

            with (patch("bt_capacity_artifacts.bt_job.MOCK", source / "target" / MOCK),
                  patch("bt_capacity_artifacts.bt_job.run", side_effect=build),
                  patch("bt_capacity_artifacts.image_id", return_value=image),
                  patch("bt_capacity_artifacts.bt_job.output", return_value=sha + "  /srv/channel.jar") as output):
                self.assertEqual(image, build_mock_image(root, frozen_jar, tag, sha))
                output.assert_called_once_with("docker", "run", "--rm", "--network", "none", "--entrypoint",
                                               "sha256sum", image, "/srv/channel.jar", timeout=20)


if __name__ == "__main__":
    unittest.main()
