# bt-000 BeThere 性能基线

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
