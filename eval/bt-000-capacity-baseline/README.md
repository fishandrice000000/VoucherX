# bt-000 BeThere 性能基线

[256 MiB 基线 021–031](bt-000-021-031.md)从 150/s 独立摸底，180 秒探查边界为 190/200。190/s、180/s 的 300 秒长稳态各一次有效失败。按补充条件独立补测 029–031，三场均通过，确定 180 笔新购票/s、正式 180 秒的实验基线。长稳态容量 C、工作点 W 和过载结果未产生。

[020 redo 容量对照](bt-000-020.md)按 018 的 130/s、300 秒条件单场复跑。256 MiB 下锁票提交空档 ≥500 ms 从 34 次降至 2 次，正式验票 P99 为 329.39 ms，按原门槛通过。后续 BeThere 压测采用 256 MiB，仍按 500 ms 判定验票 P99。报告附 015 的 180 秒 HTTP 实发复算。

[付款改造后 013–019 结果](bt-000-013-019.md)记录从 150/s 恒定输入独立启动的新系列。7 场计量和业务通过。180 秒短窗最高通过 130/s，300 秒长稳态在 130/s、120/s 均触发持续积压且验票超限。该系列到达 `no-stable-floor`，未确认稳定容量及工作点。

[首轮 001–012 结果与停止原因](bt-000-001-012.md)记录突发参照、校准、短窗边界与五分钟长稳态。180 秒通过档最高为 130/s。012 因付款异常进入 `safety-stop`，稳定容量、日常负载和过载验证尚未完成。[基线操作手册](../../scripts/eval/bethere-capacity-baseline.md)

每个尝试分配 `bt-000-NNN`，成功、有效失败、无效以及中断均保留 `raw/bt-000-NNN/`。回执链接随收集更新。目录包含冻结输入、远端作业与逐场 SHA-256、实际退出状态、环境实效、HTTP 与服务端证据、账本、采样、当场评分和离线复算入口。

参照使用 [bt-002-36](../bt-002-admission-rate/bt-002-36.md) 的同场预热、分阶段四取三及固定 150/s。下列 reference 的 150/s 是令牌补充速率，正式平均输入为 162.59/s。其余行列出正式新购票输入。原记录保存当时的 150 ms 验票 P99 门槛，本基线各场使用 500 ms。

## 原件索引

- [bt-000-001](raw/bt-000-001/archive-receipt.json)　reference 150/s · invalid · `btc-90ecfdbc2ff5-0001-442e232b408961f2-20261210T211946Z-wQ5wvi`

- [bt-000-002](raw/bt-000-002/archive-receipt.json)　reference 150/s · safety-fail · `btc-2ae3927789a4-0002-c5f51b424d78b4bb-20261210T213851Z-rOeOYn`

- [bt-000-003](raw/bt-000-003/archive-receipt.json)　reference 150/s · safety-fail · `btc-af6a8292feb0-0003-cf6bff95680d2e36-20261210T215627Z-TVYELl`

- [bt-000-004](raw/bt-000-004/archive-receipt.json)　calibration 300/s · invalid · `btc-5b32ebddca5c-0004-748a1fc9ca670bef-20261210T222235Z-U9ZT9y`

- [bt-000-005](raw/bt-000-005/archive-receipt.json)　calibration 300/s · invalid · `btc-7a04768592f8-0005-ac433f0d4e76d942-20261210T223816Z-tNgKwv`

- [bt-000-006](raw/bt-000-006/archive-receipt.json)　calibration 300/s · payment-overload · `btc-d76fda7ee359-0006-daab0a88b02884d0-20261210T225744Z-Pcbeoc`

- [bt-000-007](raw/bt-000-007/archive-receipt.json)　coarse 150/s · payment-overload · `btc-d76fda7ee359-0007-7820584905d1f017-20261210T230843Z-EbkkIi`

- [bt-000-008](raw/bt-000-008/archive-receipt.json)　coarse 120/s · pass · `btc-d76fda7ee359-0008-e692f3addbe6291c-20261210T232407Z-XEN4jn`

- [bt-000-009](raw/bt-000-009/archive-receipt.json)　fine 130/s · pass · `btc-d76fda7ee359-0009-1c7163d6daad81f0-20261210T233947Z-OENkNd`

- [bt-000-010](raw/bt-000-010/archive-receipt.json)　fine 140/s · payment-overload · `btc-d76fda7ee359-0010-d3bb8d3bbbe7b383-20261210T235445Z-JUfgIV`

- [bt-000-011](raw/bt-000-011/archive-receipt.json)　boundary 140/s · performance-fail · `btc-d76fda7ee359-0011-c7dbadfb56141069-20261211T001048Z-yztg8M`

- [bt-000-012](raw/bt-000-012/archive-receipt.json)　stable 130/s · safety-fail · `btc-d76fda7ee359-0012-88ff8ee57fe9cc50-20261211T002600Z-kpmvrH`

- [bt-000-013](raw/bt-000-013/archive-receipt.json)　coarse 150/s · performance-fail · `btc-4d7d2b8cd13a-0013-e684c438cda34dc5-20261211T022511Z-uSImVx`

- [bt-000-014](raw/bt-000-014/archive-receipt.json)　coarse 120/s · pass · `btc-4d7d2b8cd13a-0014-72e94730d878ce5b-20261211T024041Z-mJW71t`

- [bt-000-015](raw/bt-000-015/archive-receipt.json)　fine 130/s · pass · `btc-4d7d2b8cd13a-0015-75ac6a34f8e8d683-20261211T025610Z-MiEI59`

- [bt-000-016](raw/bt-000-016/archive-receipt.json)　fine 140/s · performance-fail · `btc-4d7d2b8cd13a-0016-f69642e40258d528-20261211T031129Z-q2bAWP`

- [bt-000-017](raw/bt-000-017/archive-receipt.json)　boundary 140/s · performance-fail · `btc-4d7d2b8cd13a-0017-7844170e05da430c-20261211T032734Z-sOr39D`

- [bt-000-018](raw/bt-000-018/archive-receipt.json)　stable 130/s · performance-fail · `btc-4d7d2b8cd13a-0018-147a4d84d7ca42a4-20261211T034240Z-UPVsYb`

- [bt-000-019](raw/bt-000-019/archive-receipt.json)　stable 120/s · performance-fail · `btc-4d7d2b8cd13a-0019-92a1469628bda790-20261211T040129Z-6wvMQ6`

- [bt-000-020](raw/bt-000-020/archive-receipt.json)　stable 130/s · 复现 018 · redo 256 MiB · pass · `btc-replay-0020-10d74dfbf70e5d2d-20261211T061124Z-G082lO`

- [bt-000-021](raw/bt-000-021/archive-receipt.json)　coarse 150/s · pass · `btc-67dc7afa8fb3-0021-67b9b24f2b7b0198-20261211T064214Z-xlZ7vF`

- [bt-000-022](raw/bt-000-022/archive-receipt.json)　coarse 180/s · pass · `btc-67dc7afa8fb3-0022-e249fd0e3fe6373f-20261211T065817Z-CP3IFS`

- [bt-000-023](raw/bt-000-023/archive-receipt.json)　coarse 210/s · performance-fail · `btc-67dc7afa8fb3-0023-506af4f629e58828-20261211T071557Z-pQR4pH`

- [bt-000-024](raw/bt-000-024/archive-receipt.json)　fine 190/s · pass · `btc-67dc7afa8fb3-0024-ec1746c4580206f9-20261211T073243Z-pDk5FD`

- [bt-000-025](raw/bt-000-025/archive-receipt.json)　fine 200/s · performance-fail · `btc-67dc7afa8fb3-0025-c5aac91039e662c7-20261211T075011Z-OjjVKR`

- [bt-000-026](raw/bt-000-026/archive-receipt.json)　boundary 200/s · performance-fail · `btc-67dc7afa8fb3-0026-c31eb02209b0ac8d-20261211T080631Z-3wk413`

- [bt-000-027](raw/bt-000-027/archive-receipt.json)　stable 190/s · payment-overload · `btc-67dc7afa8fb3-0027-f7a0af09c3502471-20261211T082340Z-Szj62t`

- [bt-000-028](raw/bt-000-028/archive-receipt.json)　stable 180/s · payment-overload · `btc-67dc7afa8fb3-0028-2ece70ee78264f3b-20261211T084421Z-jowqry`

- [bt-000-029](raw/bt-000-029/archive-receipt.json)　补测短窗 180/s × 180 秒 · pass · `btc-67dc7afa8fb3-0029-99f5d909dcc7f1a3-20261211T090515Z-vLOtc8`

- [bt-000-030](raw/bt-000-030/archive-receipt.json)　补测短窗 180/s × 180 秒 · pass · `btc-67dc7afa8fb3-0030-dd321f485ee56ff6-20261211T092134Z-4wGhUQ`

- [bt-000-031](raw/bt-000-031/archive-receipt.json)　补测短窗 180/s × 180 秒 · pass · `btc-67dc7afa8fb3-0031-c81600e5e43e9302-20261211T093900Z-4FZSsr`
