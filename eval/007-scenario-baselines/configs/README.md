# 007 实测配置

实测文件逐字复制对应批次实际使用的 TOML。007-3 与 007-4 正式轮统一评分配置记录按最终通过线复核时使用的输入。核销固定 10/s。部署 JAR 与 Agent 的 SHA-256 见 [执行验证](../validation.md)。在 WSL 仓库根目录，可使用通用入口预览配置。

```bash
scripts/remote-test/run-capacity.sh eval/007-scenario-baselines/configs/007-2-exploration-h260.toml --dry-run
```

| 编号 | 用途 | 抢券速率 | 配置重复数 | 文件 | SHA-256 |
| --- | --- | --- | --- | --- | --- |
| 007-1 | 探索 | L100 | 1 | [007-1-exploration-l100.toml](007-1-exploration-l100.toml) | 82b5eb0ce31ce6fdfede1de2e280077cf2272156e5c8f9a5af530ce87c8bb651 |
| 007-1 | 确认 | L100 | 5 | [007-1-confirmation-l100.toml](007-1-confirmation-l100.toml) | 7603cfbe6b8d45895af56dc79357443a720fa4a6a44832eea166c215eeb681b8 |
| 007-2 | 探索 | H250 | 1 | [007-2-exploration-h250.toml](007-2-exploration-h250.toml) | b856ebf799b7dfc61896f036ebd84891a92a977ed78cc869e95e5063d94687b0 |
| 007-2 | 探索 | H255 | 1 | [007-2-exploration-h255.toml](007-2-exploration-h255.toml) | 826fd86fea6c4e92f70751fea7cfde056d99094efadad103c26c6743f96c9c4a |
| 007-2 | 探索 | H260 | 1 | [007-2-exploration-h260.toml](007-2-exploration-h260.toml) | 1a6b8973560468bc93997223e12eee4217d6ad3beb29e5f7a9b6ec03efcc0dca |
| 007-2 | 探索 | H275 | 1 | [007-2-exploration-h275.toml](007-2-exploration-h275.toml) | d1601092a133724d20349919db4f715f62e1cffa608e1c08c4eb9d23b141d818 |
| 007-2 | 探索 | H300 | 1 | [007-2-exploration-h300.toml](007-2-exploration-h300.toml) | eee2bef75b2d7002242da0e57cf6f6cd46dcc3dfa228dae6c9d47fc6df21e221 |
| 007-2 | 确认 | H250 | 4 | [007-2-confirmation-h250-part2.toml](007-2-confirmation-h250-part2.toml) | 7e12e20cb534312e007e0a32f9bf36390210b6432ef3815bf06ea4e3d85659d6 |
| 007-2 | 确认 | H250 | 5 | [007-2-confirmation-h250.toml](007-2-confirmation-h250.toml) | 8065a45a6f991b65a0af6e2f773b62fe27099fef8ad485d0793c6c458fd9327d |
| 007-2 | 确认 | H255 | 5 | [007-2-confirmation-h255.toml](007-2-confirmation-h255.toml) | d0d72a1a30cac51743fc13e6138cf5d3eda5a2b566c1f2533d16615595346cfd |
| 007-3 | 10% 容差探索 | H245 | 1 | [007-3-exploration-h245-tolerance10.toml](007-3-exploration-h245-tolerance10.toml) | 8da0cba6d303365505e616dbaed0358ddcc5f3b6214685613b34d57e39edcbe2 |
| 007-3 | 10% 容差正式 | H245 | 5 | [007-3-confirmation-h245-tolerance10.toml](007-3-confirmation-h245-tolerance10.toml) | c4629fa572e8e8d4b2160e27e843b6082082ad54a878bf6d3064c5a561e930ac |
| 007-3 | 原门槛探索 | H205 | 1 | [007-3-exploration-h205.toml](007-3-exploration-h205.toml) | 5a11fe7f3b09129bda60dce94f38f14f330cae58a069535efcdd7c8e3d7dc36c |
| 007-3 | 原门槛探索 | H245 | 1 | [007-3-exploration-h245.toml](007-3-exploration-h245.toml) | afd3c48267ef22df6cf0c42766b039af0af2282345864dd1c93967318372b308 |
| 007-3 | 原门槛探索 | H250 | 1 | [007-3-exploration-h250.toml](007-3-exploration-h250.toml) | 2358a0c14da84fcbffadbf29619408a9352c44ce0eeb9d7b9ce3b7550c205184 |
| 007-3 | 原门槛探索 | H255 | 1 | [007-3-exploration-h255.toml](007-3-exploration-h255.toml) | 62d6346745a5e7c6d7d74670207838e804d109b5816a65d324ff1594fa9ad38f |
| 007-3 | 原门槛正式 | H250 | 5 | [007-3-confirmation-h250.toml](007-3-confirmation-h250.toml) | 12f9f5b289e3ca434e837fa0254b6772f0310b73e9ef6a0487b31225d3c3f100 |
| 007-3 | 正式轮统一评分 | H245 | 5 | [007-3-confirmation-h245-pending8.toml](007-3-confirmation-h245-pending8.toml) | a5e0851692725e2c7e2405dd4cfecaf607ccfea5116642836052d7f26d887e4e |
| 007-4 | 双活动校准 | L100 | 3 | [007-4-calibration-l100.toml](007-4-calibration-l100.toml) | 92a7e3bdccd02d17b77d4fb491b0d93b826cd68c12957eca36a6c73af57b359f |
| 007-4 | 探索 | H250 | 1 | [007-4-exploration-h250.toml](007-4-exploration-h250.toml) | 7532768601175ab665bde6b8280259b68ebc29ff1d82b6e3ba210f657a523cd1 |
| 007-4 | 探索 | H255 | 1 | [007-4-exploration-h255.toml](007-4-exploration-h255.toml) | 25faab3f736c0028ab969cfbf196d2d39b75d08fe3c13caac879388175e216c9 |
| 007-4 | 正式轮统一评分 | H255 | 5 | [007-4-confirmation-h255-pending8.toml](007-4-confirmation-h255-pending8.toml) | 597cbf2bd77b2450824ff877afc21588b34de3f3d5ea539a00bb7b319cb69bf2 |
| 007-4 | 确认 | H255 | 5 | [007-4-confirmation-h255.toml](007-4-confirmation-h255.toml) | 3990c595c7989e3b9ae65c00f733f03281ef653632d1db5401dce418252f3f06 |
