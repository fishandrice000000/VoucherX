# bt-002-admission-rate 票务实验记录

运行配置、版本及原始证据按子批次保存。按[票务实验说明](../../scripts/eval/bethere-experiments.md)离线复算。

[健康实验 B](bt-002-37-40.md)对照固定 180/s 与 AIMD，AIMD 初始 180/s、上限 200/s。两侧各项性能门槛均通过，AIMD 正式窗少锁票 340 笔、全局未结预占面积减小 29.99%。

[健康 B 新默认值复测](bt-002-41.md)使用 AIMD 初始 180/s、上限 240/s、升速加 20/s、降速乘 0.70，计量、业务和性能均通过。正式起发原号最终出票 31,022 笔，较固定多 24 笔，较旧 AIMD 多 391 笔。

[健康随机长窗正反序两对](bt-002-42-46.md)按 131701、131702 两种子各完成一对，四场计量有效。两场 AIMD 合计无硬保护，固定共 8 次。AIMD 的正式原号最终出票合计少 2,049 张，保留三场付款执行前过载和一场首次验票 P99 越线的证据。

[AIMD 降速新窗首对摸底](bt-002-47-48.md)按种子 131701 完成固定 → 方案 A 一对。两场计量和业务通过，方案 A 通过原性能判定，其 30 次乘性降速均核对了新的完整窗口。

[AIMD 方案 B 摸底停试](bt-002-49.md)按种子 131701 运行固定侧。CPU 9 发生器在收尾超时，计量无效。保留服务端逐号收件、付款排队超时、独立账本和进程栈证据。

[AIMD 方案 B 单场复测](bt-002-50.md)按种子 131701 独立运行。正式 52 次升速中有 20 次仅由两窗合计条件放行，其中 2 次于 2 秒内积压越过 120 并再降速。计量通过，付款排队超时与验票 P99 未达标。

- [bt-002-1](raw/bt-002-1/archive-receipt.json)　prerun，WSL 作业 `btm-a68ec75dee84-009-a1-20261209T035931Z-pwEuCC`。

- [bt-002-2](raw/bt-002-2/archive-receipt.json)　prerun，WSL 作业 `btm-a68ec75dee84-009-a2-20261209T053620Z-NTkexF`。

- [bt-002-3](raw/bt-002-3/archive-receipt.json)　prerun，WSL 作业 `btm-fc6ef7c1b3ef-009-a1-20261209T073153Z-B1mgB6`。

- [bt-002-4](raw/bt-002-4/archive-receipt.json)　prerun，WSL 作业 `btm-4907fbdf2d57-007-a2-20261209T092702Z-FlGSSU`。

- [bt-002-5](raw/bt-002-5/archive-receipt.json)　formal，WSL 作业 `btm-4907fbdf2d57-008-a1-20261209T094018Z-iX3ekB`。

- [bt-002-6](raw/bt-002-6/archive-receipt.json)　formal，WSL 作业 `bt-experiment-20261209T105505Z-6SWGpt`。

- [bt-002-7](raw/bt-002-7/archive-receipt.json)　formal，WSL 作业 `bt-experiment-20261209T110018Z-6KOtlo`。

- [bt-002-8](raw/bt-002-8/archive-receipt.json)　formal，WSL 作业 `bt-experiment-20261209T112422Z-0Mwwgs`。

- [bt-002-9](raw/bt-002-9/archive-receipt.json)　formal，WSL 作业 `bt-experiment-20261209T123506Z-K4cKPz`。

- [bt-002-10](raw/bt-002-10/archive-receipt.json)　formal，WSL 作业 `bt-experiment-20261209T125615Z-y1WEDJ`。[首桶事务合并第二场与三场对照](bt-002-10.md)

- [bt-002-11](raw/bt-002-11/archive-receipt.json)　formal，WSL 作业 `bt-experiment-20261209T140552Z-WF6LL8`。发生器在发压前校验冻结计划失败，退出码 1。

- [bt-002-12](raw/bt-002-12/archive-receipt.json)　formal，WSL 作业 `bt-experiment-20261209T141023Z-bTV22u`。共享 18/40 完整发压，Mock 采集覆盖不足，计量无效。

- [bt-002-13](raw/bt-002-13/archive-receipt.json)　formal，WSL 作业 `bt-experiment-20261209T142809Z-W35fxw`。隔离 16/8/8 完整发压，购票及付款起发迟到、平台采样不足，计量无效。[历史对照及逐单核账](bt-002-13.md)

- [bt-002-14](raw/bt-002-14/archive-receipt.json)　formal，WSL 作业 `bt-experiment-20261209T151104Z-6kLxRl`。代理 96、普通池 48，完整发压，计量无效。[逐笔核账与前场对照](bt-002-14.md)

- [bt-002-15](raw/bt-002-15/archive-receipt.json)　formal，WSL 作业 `bt-experiment-20261209T154749Z-0i7iQk`。[扩容单场、代理文件描述符耗尽与跨窗复算](bt-002-15.md)

- [bt-002-16](raw/bt-002-16/archive-receipt.json)　formal，WSL 作业 `bt-experiment-20261209T162454Z-kDZlou`。[双向直连、校时和逐原号核账](bt-002-16.md)

- [bt-002-17](raw/bt-002-17/archive-receipt.json)　formal，WSL 作业 `bt-experiment-20261209T171005Z-FiPEMy`。[平台组 4/8 逻辑 CPU 对照](bt-002-17.md)

- [bt-002-18](raw/bt-002-18/archive-receipt.json)　formal，WSL 作业 `bt-experiment-20261209T185427Z-6v50xl`。[三个普通业务池的等待与首次回调结果](bt-002-18.md)

- [bt-002-19](raw/bt-002-19/archive-receipt.json)　formal，WSL 作业 `bt-experiment-20261209T191634Z-26yMsQ`。[前台连接池翻倍与确认收款积压](bt-002-19.md)

- [bt-002-20](raw/bt-002-20/archive-receipt.json)　formal，WSL 作业 `bt-experiment-20261209T194956Z-ks5qn4`。[收款并发翻倍后的出票排队](bt-002-20.md)

- [bt-002-21](raw/bt-002-21/archive-receipt.json)　formal，WSL 作业 `bt-experiment-20261209T201605Z-unnd99`。[收款与出票各 24/24 的同预算对照](bt-002-21.md)

- [bt-002-22](raw/bt-002-22/archive-receipt.json)　formal，WSL 作业 `bt-experiment-20261209T203410Z-LUqlrj`。[收款与出票双 36 第 1 场](bt-002-22-24.md)

- [bt-002-23](raw/bt-002-23/archive-receipt.json)　formal，WSL 作业 `bt-experiment-20261209T204635Z-VnjQcs`。[收款与出票双 36 第 2 场](bt-002-22-24.md)

- [bt-002-24](raw/bt-002-24/archive-receipt.json)　formal，WSL 作业 `bt-experiment-20261209T205905Z-bIirYE`。[收款与出票双 36 第 3 场](bt-002-22-24.md)

- [bt-002-25](raw/bt-002-25/archive-receipt.json)　formal，WSL 作业 `bt-experiment-20261210T051546Z-wgHwmR`。[三个消费组各 48/48 单场复测](bt-002-25.md)

- [bt-002-26](raw/bt-002-26/archive-receipt.json)　formal，WSL 作业 `bt-experiment-20261210T055042Z-KcAmUq`。[三组 48/48 固定入口 150/s 对照](bt-002-26.md)

- [bt-002-27](raw/bt-002-27/archive-receipt.json)　formal，WSL 作业 `bt-experiment-20261210T061212Z-6alGow`。[三组 48/48 固定入口 120/s 对照](bt-002-27.md)

- [bt-002-28](raw/bt-002-28/archive-receipt.json)　formal，WSL 作业 `bt-experiment-20261210T065001Z-Z0JlLU`。[新购票折半、三组 32/32、固定入口 120/s](bt-002-28.md)

- [bt-002-29](raw/bt-002-29/archive-receipt.json)　formal，WSL 作业 `bt-experiment-20261210T083218Z-nj7kZv`。[购票受理自适应批量提交](bt-002-29.md)

- [bt-002-30](raw/bt-002-30/archive-receipt.json)　formal，WSL 作业 `bt-experiment-20261210T085527Z-SiWuxZ`。[购票合批写线程从 2 增至 4](bt-002-30.md)

- [bt-002-31](raw/bt-002-31/archive-receipt.json)　formal，WSL 作业 `bt-experiment-20261210T092446Z-rMsGzw`。[购票合批写线程从 4 增至 8](bt-002-31.md)

- [bt-002-32](raw/bt-002-32/archive-receipt.json)　formal，WSL 作业 `bt-experiment-20261210T110146Z-5BUUzp`。[RocketMQ 同步持久受理与消费端合批登记](bt-002-32.md)

- [bt-002-33](raw/bt-002-33/archive-receipt.json)　formal，WSL 作业 `bt-experiment-20261210T132446Z-Eo4nhj`。[RocketMQ 同步受理与订单终态裁决](bt-002-33.md)

- [bt-002-34](raw/bt-002-34/archive-receipt.json)　formal，WSL 作业 `bt-experiment-20261210T164511Z-xWoO12`。[付款事务精简与 Mock 内存账本](bt-002-34.md)

- [bt-002-35](raw/bt-002-35/archive-receipt.json)　formal，WSL 作业 `bt-experiment-20261210T182937Z-q8t9PM`。[冻结购票凭据错配](bt-002-35.md)，计量无效。

- [bt-002-36](raw/bt-002-36/archive-receipt.json)　formal，WSL 作业 `bt-experiment-20261210T184400Z-DjdRHl`。[统一收款与 75% 购票负载](bt-002-36.md)，计量、业务通过，验票 P99 未达标。

- [bt-002-37](raw/bt-002-37/archive-receipt.json)　健康 B 固定首试。驱动尾部证据不齐，计量无效，逐号业务核账通过。

- [bt-002-38](raw/bt-002-38/archive-receipt.json)　健康 B 固定 180/s。计量、业务和性能通过。

- [bt-002-39](raw/bt-002-39/archive-receipt.json)　健康 B AIMD 首试。Broker 镜像资格检查在驱动启动前退出，零发流。

- [bt-002-40](raw/bt-002-40/archive-receipt.json)　健康 B，AIMD 初始 180/s、上限 200/s。与 38 同制品复测，计量、业务和性能通过。

- [bt-002-41](raw/bt-002-41/archive-receipt.json)　[健康 B 新 AIMD 单场复测](bt-002-41.md)，计量、业务和性能通过。

- [bt-002-42](raw/bt-002-42/archive-receipt.json)　健康随机长窗，131701 固定。三次硬保护，付款执行前过载。

- [bt-002-43](raw/bt-002-43/archive-receipt.json)　131701 AIMD 启动尝试。采集器端口占用，零发流。

- [bt-002-44](raw/bt-002-44/archive-receipt.json)　健康随机长窗，131701 AIMD。无硬保护，付款执行前过载。

- [bt-002-45](raw/bt-002-45/archive-receipt.json)　健康随机长窗，131702 AIMD。无硬保护，首次验票 P99 为 514.82 ms。

- [bt-002-46](raw/bt-002-46/archive-receipt.json)　健康随机长窗，131702 固定。五次硬保护，付款执行前过载。

- [bt-002-47](raw/bt-002-47/archive-receipt.json)　健康随机长窗，131701 固定。五次硬保护，付款拒绝为零。

- [bt-002-48](raw/bt-002-48/archive-receipt.json)　健康随机长窗，131701 方案 A。计量、业务和性能通过。

- [bt-002-49](raw/bt-002-49/archive-receipt.json)　健康随机长窗，131701 固定。已实发，发生器收尾缺证据，计量无效并停试。[详见故障复核](bt-002-49.md)

- [bt-002-50](raw/bt-002-50/archive-receipt.json)　健康随机长窗，131701 方案 B 单场。计量有效，付款执行前过载，硬保护为零。[详见单场复测](bt-002-50.md)
