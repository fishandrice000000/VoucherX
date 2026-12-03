# 012-1 三号场景抢券 HTTP 入口尾延迟诊断

普通池上限 **40** 时，三峰里每轮最慢的 1% 共 441 笔。**204 笔最长的一段在预占成功前**，平均 57.25 ms。采到完整 trace 的 9 笔中，平均 35.44 ms 发生在首个 MySQL 调用前，21.37 ms 落在 MySQL 和 Redis 客户端调用内。普通请求的首调用前耗时随凭据排位增加，符合顺序鉴权的实现。慢请求额外花在鉴权计算、等待调度和其他应用处理上的毫秒数仍待逐笔计量。

**另外 237 笔最长的一段在受理 INSERT 取时后、应用确认前**，平均 74.81 ms。采到完整 trace 的 11 笔中，JDBC 写事务提交平均占 60.96 / 74.71 ms。同峰普通请求的提交平均 24.80 ms。结合独立的长持有连接明细，可以把这类慢请求累计至少 **2,676 ms** 定位到具体申请的 JDBC 提交区间。六轮均缺少逐会话的 MySQL COMMIT、阶段、等待事件和相应校时记录，数据库内部原因仍待确认。

后续三号场景采用普通池最低空闲 32、上限 40，接受每实例最多多用 8 条连接。本文用三轮同期 32 档作对照。012-1 原始实验按业务 P99 推荐 32，两档六轮的业务评分、对账和最终排空均通过，补跑为零。[原始实验结论](012-1-analysis.md) · [实测回执](012-1.md) · [40 档输入](raw/012-1/inputs/pool-40.toml)

## 三对六轮覆盖了哪些请求

按客户端实际起发时间取每轮三个 20 秒高峰，每峰 4,900 笔，共 88,200 笔抢券。逐笔用申请号核对 HTTP 202、应用入口时刻、唯一的 `NEW_RESERVATION`、主库 `accepted_at` 和首次受理确认。终点取客户端收到 HTTP 回执。每轮把 14,700 笔的客户端耗时合在一起，按最近秩取 P99，严格超过门槛的有 147 笔。把每笔分为起发至过滤器、过滤器至预占日志、预占日志至 INSERT 取时、INSERT 取时至确认、确认至回执五段，取耗时最长的一段归类。[六轮原始目录索引](raw/012-1/offline-verification.json) · [高峰筛选口径](../011-ordinary-pool/evidence_011.py)

每笔慢请求配一个同轮、同峰、同抢券账号十分位的普通请求。普通请求取该峰 HTTP 耗时的 P25–P75，按慢请求起发顺序选起发时间最近的候选，同一对照组内每笔只用一次。分解 trace 时，在有 trace 的普通请求中单独用同一规则配对。再按同一配对、同一申请号查另一档，882 笔的账号和峰号全部一致。其中只有第 1 对的 3 个申请号在两档都超过各自 P99。表中三个毫秒数依次为**慢请求 / 同峰普通请求 / 另一档同号**，分别对同一段取均值。[882 笔逐笔对照 CSV](raw/012-1/entry-controls.csv)

| 配对 | 池上限 | HTTP P99（ms） | 预占前最长笔数 | 预占前（ms） | INSERT 后最长笔数 | INSERT 后至确认（ms） | 有 trace 的两类笔数，预占前 / INSERT 后 |
| --- | ---: | ---: | ---: | --- | ---: | --- | ---: |
| 1 | 32 | 83.31 | 53 | 47.92 / 13.59 / 16.97 | 93 | 63.62 / 28.60 / 31.91 | 1 / 7 |
| 1 | 40 | 85.10 | 45 | 49.45 / 14.95 / 19.85 | 102 | 75.39 / 27.60 / 30.10 | 2 / 2 |
| 2 | 40 | 88.19 | 73 | 52.25 / 15.48 / 15.51 | 74 | 61.83 / 28.26 / 28.27 | 2 / 4 |
| 2 | 32 | 88.01 | 73 | 57.23 / 13.17 / 12.65 | 70 | 71.10 / 26.40 / 25.38 | 6 / 7 |
| 3 | 32 | 89.03 | 48 | 54.56 / 14.87 / 21.40 | 98 | 71.94 / 27.58 / 32.18 | 4 / 4 |
| 3 | 40 | 100.63 | 86 | 65.58 / 17.74 / 16.78 | 61 | 89.59 / 27.08 / 27.02 | 5 / 5 |

32 档还有 6 笔最长的一段在预占日志至 INSERT 取时之间，三对分别为 1、4、1 笔。按各档全部 441 笔计算，32 → 40 的预占前均值为 33.81 → 37.30 ms，INSERT 后为 54.32 → 55.75 ms。第 3 对最明显的变化在预占前，该对全部 147 笔慢请求的均值从 31.09 增至 47.30 ms，预占前最长的笔数从 48 增至 86。前两对的预占前均值分别从 30.03 降至 26.59 ms、从 40.31 降至 38.00 ms。三对的变化方向不同。[原报告的入口分段](012-1-analysis.md#累计省下的时间与入口慢请求)

六轮 OTel 采样设置均为 5%。32 / 40 档各有 2,159 / 2,290 笔高峰抢券能沿 HTTP 父子关系唯一找到受理 INSERT 和随后的写事务 Commit，其中 29 / 20 笔进入各自的慢请求集合。下文的驱动操作时间按区间并集计算，JDBC 与 Connector/J 嵌套只计一次。预占日志只有毫秒精度，用其显示时刻作分界。穿过边界的 span 只计落在段内的部分。各表使用未舍入时长计算均值、差值及比例。[OTel 归档查询](../otel-analysis/README.md)

## 过滤器到预占成功

`RequestArrivalFilter` 在 Tomcat 请求线程内写入到达时刻。MVC 拦截器 `PublicationAuthentication` 逐项把候选令牌编码成 UTF-8 字节，用 `MessageDigest.isEqual` 比较，命中后绑定用户。解析请求后，应用在新只读事务中查原申请，查无后读取活动入口、检查开放状态和准入快照，调用 Redis 预占，随后记录 `NEW_RESERVATION`。因此第一次可见的 MySQL 调用往往是设置只读事务，早于查原号的 SELECT。首调用前的区间包括 MVC、鉴权、首次借连接和请求线程等待。[入口过滤器](../../src/main/java/com/voucherx/http/RequestArrivalFilter.java) · [鉴权实现](../../src/main/java/com/voucherx/identity/PublicationAuthentication.java) · [只读事务](../../src/main/java/com/voucherx/claim/MySqlClaimQueryService.java) · [预占流程](../../src/main/java/com/voucherx/claim/DefaultClaimSubmissionService.java)

下表只取**预占前最长且有 trace**的慢请求。全量 174 / 204 笔中，该段平均为 53.66 / 57.25 ms，同峰普通请求为 13.77 / 16.32 ms，另一档同号为 16.38 / 17.00 ms。

| 单笔均值（ms） | 32 慢，11 笔 | 32 同峰普通，11 笔 | 40 慢，9 笔 | 40 同峰普通，9 笔 |
| --- | ---: | ---: | ---: | ---: |
| 过滤器 → 首个 MySQL 或 Redis span | 35.43 | 5.66 | 35.44 | 7.52 |
| 查原申请 SELECT | 2.81 | 0.66 | 1.31 | 0.77 |
| 查活动 SELECT | 1.86 | 0.87 | 1.86 | 0.69 |
| 其余 MySQL 调用，包括只读事务设置、提交、还原 | 11.60 | 4.26 | 16.20 | 3.95 |
| Redis span 在本段内的时间 | 0.73 | 0.51 | 1.99 | 0.40 |
| 首调用之后、未被上述 span 覆盖 | 4.54 | 0.43 | 1.01 | 0.42 |
| 整段 | 56.97 | 12.38 | 57.82 | 13.75 |

40 档这组比普通请求多 44.07 ms，其中 **27.92 ms** 在首调用前，约占超额的 63%。余下主要差在 MySQL 客户端调用，尤其是事务设置和还原。32 档相应为多 44.59 ms，其中 **29.77 ms** 在首调用前。逐笔比较首调用前、MySQL 并集、Redis 和其余间隙，32 档 7/11、40 档 7/9 以首调用前最长，另外的 4/11、2/9 均以 MySQL 调用最长。第 1、2、3 对的首调用前均值（32 → 40）分别为 23.42 → 31.05、44.32 → 23.77、25.10 → 41.87 ms。例如第 3 对 40 档 `6dad3364-73c4-4f57-a04f-96740075f75d` 的预占前共 58.62 ms，其中 MySQL 覆盖 38.44 ms，设置 autocommit 用去 11.13 ms，还原读写模式用去 18.85 ms。两条 SELECT 合计 2.72 ms。这些数值定位到驱动调用边界。[第 3 对 40 档原始报告][p3-40]

### 第一峰的 119.22 ms 请求

第 3 对 40 档第一峰，申请 `71f56ee5-0a70-440f-bf09-87c6bde95bb7`，账号 67,454。北京时间 20:25:16.557959 起发，16.559095 进入过滤器，16.618865 才开始设置只读事务，16.677177 收到 HTTP 回执。按这笔申请对齐的时间线如下。[业务日志][p3-log] · [原始 trace][p3-traces]

| 客户端起发至回执 | 耗时（ms） | 可复核的边界 |
| --- | ---: | --- |
| 起发 → 过滤器 | 1.14 | 客户端与应用到达时刻 |
| 过滤器 → 首次设置只读事务 | **59.77** | 到 OTel 第一个驱动 span |
| 到首个 span 后的 MySQL 操作 | 13.91 | 查原号 0.66、查活动 3.17、其余 10.07（含只读事务 Commit 2.62） |
| Redis 预占在本段内的时间 | 0.95 | 完整 EVALSHA 为 1.56，日志时间显示到 16.634，Redis span 结束于 16.634612 |
| 首个 span 后其余间隙 | 0.28 | 至预占日志累计 74.90 |
| 预占日志 → INSERT 取时 | 7.13 | 主库受理时间为 16.641125 |
| INSERT 取时 → 应用确认 | 32.60 | 其中受理写事务 Commit 为 31.50 |
| 应用确认 → HTTP 回执 | 3.45 | 确认为 16.673729 |

**账号越靠后，普通请求的首调用前耗时通常越长。** 夹具把商家放在首位，再按用户号升序排列。这笔申请命中第 67,455 项。按池档汇总有 trace 的非慢请求，32 档 2,130 笔，首十分位与末十分位的首调用前中位数为 **0.55 / 7.50 ms**。40 档 2,270 笔，为 **0.57 / 7.52 ms**。在六轮各自三个峰内比较，18/18 个峰均为末十分位较慢。全量高峰按相同的账号分母统计，40 档首、末十分位成为“预占前最长的慢请求”各为 3/4,332、63/4,428 笔，32 档为 3/4,332、35/4,428 笔。[夹具生成顺序](../../scripts/eval/run.py) · [逐项凭据比较](../../src/main/java/com/voucherx/identity/PublicationAuthentication.java)

**排位相同或更靠后，59.77 ms 也没有重现。** 该轮同峰末十分位有 27 笔非慢请求带 trace，首调用前中位数 8.66 ms，P90 为 18.57 ms，最大 25.84 ms。同峰配到的普通请求 `2e9e93cd-0db4-496d-9a3c-bc6390c68738` 命中更靠后的第 68,681 项，早发 0.853 秒，首调用前 5.45 ms、预占前 11.12 ms、HTTP 40.59 ms。同期 32 档的同号、同账号、同峰请求预占前总共 14.31 ms、HTTP 45.96 ms，该次未采到 trace。第 3 对 62,550 次鉴权累计从 178.39 增至 223.79 秒，含 57,450 次抢券和 5,100 次核销，计时器只给整轮差值。[40 档整轮计数][p3-meters] · [32 档同号证据][p3-32]

**这笔空白至少有 55.54 ms 在 Hikari 取连接计时和 JVM 安全点之外。** 该区间无安全点重叠。完全包围它的两次池采样之间，整个普通池 283 次取连接累计仅 4.23 ms。即使全部分给这一笔，也只覆盖 59.77 ms 中的 4.23 ms。包围该区间的约 1 秒内，共用的服务核 4–7 平均忙 93.25%，Java 进程使用 2.25 核秒。归档的 CPU 计数只到进程和核，缺少这个 HTTP 线程的 CPU 时间和可运行队列等待时间。[池读数][p3-pools] · [安全点日志][p3-pauses] · [CPU 采样][p3-cpu]

六轮按同一方法求上界。安全点用 JVM 每条 `Safepoint Total` 的区间，毫秒日志时刻两端各放宽 1 ms，单事件最多计自身时长，预占日志也允许到显示毫秒末。GC 与对应安全点只计一次。全量预占前最长的 174 / 204 笔中，114 / 126 笔与至少一个可能的安全点相交，平均最多可覆盖 **5.68 / 5.39 ms**。仅看有 trace 的首调用前空白，上界均值为 **2.06 / 0.49 ms**。按每笔取完整包围它的池采样差，把整个池的耗时和安全点上界都扣掉，40 档 **9/9 笔仍有余额，平均至少 32.87 ms**。32 档有 2/11 笔能得出正下界，另 9 笔同期的全池累计量过大。第 2 对 32 档就有 5 笔在第一峰的 82 ms 内起发，首调用前耗时 28.69–70.15 ms。包围这 5 笔的同一池采样间累计取连接 1,525.30 ms，两端等待人数均为 0。这一档在该短窗内确有大量取连接耗时，缺少这 5 笔各自的读租约计时。安全点 Total 包含线程抵达安全点的过程，也可能与正在等待的 I/O 重叠。能单独归给鉴权计算或线程调度的毫秒数仍未知。

## 受理 INSERT 取时到应用确认

`accepted_at` 由受理 INSERT 中的 MySQL `UTC_TIMESTAMP(6)` 生成。观察窗从这个时刻开始，覆盖 INSERT 剩余执行及返回、事务模板提交、连接状态还原和应用确认。只选 HTTP 子树里受理 INSERT 之后、首次确认之前的唯一 Connector/J Commit。这样能区分查原号的只读提交和异步发券的提交。[受理 INSERT](../../src/main/resources/mapper/claim/ClaimRequestMapper.xml) · [受理事务及确认顺序](../../src/main/java/com/voucherx/claim/MySqlClaimRegistrationService.java)

| 单笔均值（ms） | 32 慢，18 笔 | 32 同峰普通，18 笔 | 40 慢，11 笔 | 40 同峰普通，11 笔 |
| --- | ---: | ---: | ---: | ---: |
| INSERT 库内时间戳 → JDBC INSERT 返回 | 4.81 | 0.59 | 8.89 | 0.53 |
| INSERT 返回 → 开始提交 | 0.01 | 0.01 | 0.01 | 0.01 |
| 写事务 JDBC Commit | **58.44** | **26.91** | **60.96** | **24.80** |
| 提交返回 → 应用确认 | 1.67 | 0.82 | 4.84 | 0.82 |
| 整段 | 64.93 | 28.33 | 74.71 | 26.17 |

表中只取 **INSERT 后最长且有 trace** 的请求。32 档提交占这段的 90.0%，与普通请求相比多出的 36.60 ms 中，31.53 ms 落在提交内。40 档提交占 81.6%，比普通请求多出的 48.54 ms 中，**36.16 ms** 落在提交内，约占超额的 74.5%。改看所有有 trace 的慢请求，32 档 29 笔的提交平均 47.30 ms、整段 52.16 ms，40 档 20 笔相应为 49.67 / 58.46 ms。只看表中的 INSERT 后最长样本，第 1、2、3 对的写提交均值（32 → 40）分别为 63.26 → 57.83、58.50 → 39.72、49.90 → 79.21 ms。

32 档 18/18 笔、40 档 9/11 笔以提交为本段最长子段。40 档两笔例外也能定位。第 2 对 `86f65850-b8f8-46c2-bc25-7c0ad3d2a3ca` 的 78.30 ms 中，**INSERT 剩余 46.71 ms**、Commit 30.86 ms，INSERT 剩余区间与安全点约重叠 10.99 ms。第 3 对 `60ceec20-dfa6-41c3-bf06-e846e2940a06` 的 59.82 ms 中，Commit 22.41 ms，**提交返回至确认 36.89 ms**。后段中恢复 autocommit 的 span 为 0.74 ms，安全点约重叠 5.47 ms。其余应用侧空白缺少线程证据。两笔在另一档的同号 INSERT 后时间分别为 23.59、23.06 ms。[逐笔对照与申请号](raw/012-1/entry-controls.csv)

### 第三峰的 131.48 ms 请求

第 3 对 40 档申请 `76ed6f0a-9db7-47f4-ad5e-76131c26b7c4` 在第三峰第 7.355 秒起发。下表使用北京时间。OTel 和连接探针各自闭合计算，两个探针的绝对时刻在这笔上相差约 0.1 ms。[业务日志][p3-log] · [主库快照][p3-db] · [逐笔借还与提交][p3-lease]

| 边界 | 时刻 | 本段耗时（ms） |
| --- | --- | ---: |
| 客户端起发 → 过滤器 | 20:27:59.933489 → 59.934187 | 0.70 |
| 过滤器 → 预占日志 | 59.934187 → 59.941 | 6.81 |
| 预占日志 → INSERT 库内取时 | 59.941 → 59.942847 | 1.85 |
| INSERT 取时 → JDBC INSERT 返回 | 59.942847 → 59.943154 | 0.307 |
| INSERT 返回 → 驱动开始提交 | 59.943154 → 59.943165 | 0.011 |
| 驱动 Commit | 20:27:59.943165 → 20:28:00.061103 | **117.938** |
| 驱动提交返回 → 应用确认 | 00.061103 → 00.062694 | 1.591 |
| 应用确认 → 客户端收到回执 | 00.062694 → 00.064966 | 2.27 |

INSERT 后至确认为 **119.85 ms**。提交返回后的 1.59 ms 中，驱动还原 autocommit 覆盖 1.52 ms。独立的 `CLAIM_WRITE` 租约 **156775** 带同一申请号和物理 MySQL 会话 **24**。取得连接用时 **1.002 µs**，同一连接的提交从 20:27:59.943066444 至 20:28:00.061014036，共 **117.947592 ms**，占 INSERT 后阶段的 **98.42%**、整笔 HTTP 的 **89.71%**。用租约时钟拆分，INSERT 取时至提交开始 0.219 ms、提交结束至应用确认 1.680 ms。该提交全程与 JVM 安全点重叠 0 ms。[原始 trace][p3-traces] · [安全点日志][p3-pauses]

同峰普通请求 `551ef88c-16f8-4f64-93f4-92de1b3aab42` 早发 0.208 秒，HTTP 56.67 ms，INSERT 后至确认 24.46 ms，写事务提交 23.16 ms。同期 32 档同号的 HTTP 为 40.26 ms，INSERT 后 24.14 ms，该次只有业务边界。40 档慢窗内有 12 个物理会话的 ≥70 ms 提交与会话 24 的提交重叠，包含 10 个抢券受理写和 2 个发券写，其中 11 个在约 0.72 ms 内相继返回。多会话聚集支持追查共同等待，具体资源需要服务端事件。[同号 32 档][p3-32] · [40 档逐会话区间][p3-lease]

### 能解释到多少笔，能追到数据库哪一层

常规连接探针独立于 OTel，按归还秒保留持有 ≥100 ms 的连接，每秒最多 12 条。在 32 / 40 档慢请求中各找到 **17 / 20** 笔带申请号、会话和唯一提交的受理写租约，均属于 INSERT 后最长的一类。每档各有 2 笔也命中 trace。两种证据去重后，在所有慢请求中有 **44/441、38/441** 笔可直接量出受理写提交，在 INSERT 后最长的一类中分别为 **33/261、29/237** 笔。[租约记录和保留规则](../../src/main/java/com/voucherx/common/PoolLeaseProbe.java) · [逐笔对照 CSV](raw/012-1/entry-controls.csv)

逐笔取提交区间与本申请 INSERT 后阶段的交集，有 trace 时用驱动边界，只有租约时用连接探针边界。这样也扣除了少数租约起点比库内时间戳早不足 0.5 ms 的钟差。32 档直接覆盖 **2,547.65 / 17,942.85 ms（14.20%）**，40 档覆盖 **2,676.37 / 17,730.23 ms（15.09%）**。分母含该类所有 261 / 237 笔，只把有证据的提交计入分子。这是现有记录对全体的覆盖下限。长租约倾向于留下特别慢的事务。据此求出的均值不代表整批请求，更不能直接从 P99 上扣减。

逐会话数据库匹配停在归档边界。六轮运行配置均为 `commit_details=false`、`sql_details=false`，六份 `pool-leases.json` 只有常规长租约，归档也没有 `mysql-commits.jsonl` 及 STATEMENT / WAIT 时钟标记。每轮 511 条 `mysql-waits.jsonl` 记录提供全库文件等待累计量及抽到的行锁边，`database-counters.json` 保存全轮 SQL 摘要。本批 37 笔受理写长租约即使按整个采样起止窗放宽求交，也没有同会话命中等待方或阻塞方的行锁边。[40 档采集开关](raw/012-1/inputs/pool-40.toml) · [MySQL 等待采样][p3-waits] · [提交配对与时钟规则](../005-grant-latency/commit-review.py)

对会话 24，前一笔 MySQL 采样在 **20:27:59.554690** 已结束，后一笔到 **20:28:00.275006** 才开始，整次 117.95 ms 提交处在两者之间。同轮 SQL 摘要合计有 234,719 次 COMMIT 增量，无法挑出这次提交。**六轮可严格匹配的服务端 COMMIT 为 0 笔**。服务端提交、组提交等待、redo 目录同步以及 JDBC 发送前或回包后的等待，各自占多少仍未知。009 曾把另一批会话追到 redo 文件回收后的父目录同步。本批没有可归给目录同步的逐笔毫秒数。[第 3 对数据库摘要][p3-counter] · [009 的事件链](../009-commit-latency/README.md)

## 007-3 冻结基线五轮回查

**两类慢请求在确定五类场景基线时就已出现，三号场景五轮每轮都有。** 按基线清单的 `repeated-burst.evidence` 取 245 抢券/s 的五个正式确认轮，均通过冻结评分。各轮实测普通池最低空闲和上限都是 32，库存 64 桶，发券消费并发 16，独立核销池 0/4。012-1 两档各测三轮，均使用 128 桶和并发 18。两批都是三次 20 秒 × 245 抢券/s、全程 10 核销/s。这次回查能确定现象出现的时间，单独改变池上限的效果仍应看 012-1 的同期配对。[基线清单和原始目录](../007-scenario-baselines/baselines.json) · [007-3 正式回执](../007-scenario-baselines/007-3.md)

沿用本文的起发时间、五段边界和普通请求匹配规则。每轮每峰 4,900 笔，三峰合并取客户端 HTTP P99，严格超过门槛的每轮 147 笔。逐峰复算的 15 个 P99 均与基线回执相符。下表末列只计提交区间覆盖本笔写后耗时一半以上、且提交耗时超过同轮同峰非尾部采样提交 P95 的申请。[735 笔慢请求与同峰对照](../011-ordinary-pool/raw/007-3-entry-controls.csv)

| 基线轮次 | 三峰合并 HTTP P99（ms） | 预占前最长 | INSERT 取时至确认最长 | 其他段最长 | 写后类中有逐笔长提交证据 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 93.56 | 73 | 74 | 0 | 9 |
| 2 | 89.49 | 73 | 73 | 1 | 5 |
| 3 | 97.76 | 65 | 81 | 1 | 10 |
| 4 | 86.78 | 95 | 52 | 0 | 1 |
| 5 | 86.24 | 50 | 97 | 0 | 2 |
| **合计** | | **356** | **377** | **2** | **27** |

**预占前最长的 356 笔**，过滤器到预占日志平均 **53.06 ms**，对应的 356 笔普通请求为 **15.48 ms**，平均多 **37.58 ms**。**写后最长的 377 笔**，INSERT 取时到应用确认平均 **66.23 ms**，对应的 377 笔普通请求为 **28.20 ms**，平均多 **38.02 ms**。差额使用舍入前的逐笔数据。另 2 笔分别慢在起发至过滤器、预占日志至 INSERT 取时。

**首个 MySQL 调用前的空白。** 73,500 笔高峰抢券中有 3,562 笔保留了入口 trace，735 笔慢请求中有 20 笔。预占前最长的 356 笔只采到 8 笔，首调用前平均 **27.84 ms**，普通 trace 对照为 **6.40 ms**。其中 6 笔的首调用前空白在该段各部分中最大，来自第 4 轮 1 笔、第 5 轮 5 笔。4 笔的空白既超过预占前耗时的一半，也超过同轮同峰、同账号十分位的非尾部采样请求 P95。第 1 轮唯一的这类 trace 首调用前为 25.94 ms，MySQL 客户端区间合计 41.68 ms。第 2、3 轮这类 HTTP 尾部均未采到 trace，但各有 HTTP 未过门槛的申请在首调用前花了 34.62、35.22 ms。五轮采到的首调用前最大值为 43.63 ms，012-1 的 59.77 ms 仍是更长的一次。这些边界能量出调用前的耗时，逐笔鉴权 CPU 和线程等待仍待分解。

第 5 轮第三峰的 `a25c902c-5f10-4b98-a470-af063c5e6eb9`，HTTP **92.51 ms**，预占前 **60.49 ms**。过滤器到首次设置只读事务 **43.63 ms**，随后 MySQL 调用合计 14.37 ms，Redis 预占 0.57 ms，其余间隔 1.92 ms。同轮同峰同账号十分位的普通申请 `cdd18beb-d810-4c36-8f3f-99b1643cf50b`，HTTP 38.02 ms，首调用前 6.21 ms。这一段就多了 **37.42 ms**。两笔预占与确认在原始应用日志第 148894 / 148922、146922 / 146955 行。[第 5 轮原始目录][h5-raw]

**受理写事务提交。** 377 笔中有 12 笔采到同一抢券 HTTP 下、受理 INSERT 之后的 Connector/J Commit，平均 **65.63 ms**，普通 trace 对照为 **26.32 ms**。另从带申请号的受理写长租约找到 17 笔，两种证据重合 2 笔。去重后 27 笔均满足表中条件，五轮都有。提交与对应申请写后窗口的交集累计 **2,319.58 ms**，分母为 377 笔写后总计 **24,966.87 ms**。这 27 笔最长提交为 114.99 ms，和 012-1 的 117.95 ms 接近。长租约偏向保留重尾事务，27 笔的耗时分布只描述留有明细的申请。基线同样关闭了逐会话 MySQL 提交明细，归档无法给出 redo 目录同步所占的毫秒数。

第 3 轮第三峰的 `6ad97e02-092a-4c07-9aad-2953061b22fa`，HTTP **137.83 ms**，写后 **116.71 ms**。受理写租约 158846 对应物理会话 36，借连接 **1.17 µs**。从库内取时到这次提交开始约 1.52 ms，提交 **113.86 ms**，返回至应用确认约 1.34 ms。同峰同账号十分位的普通申请 `8d6f8076-3e6d-4307-af15-c45c4117c929`，HTTP 45.29 ms，写事务提交 26.99 ms。提交一项多了 **86.86 ms**。[第 3 轮逐会话租约][h3-lease] · [第 3 轮原始目录][h3-raw]

012-1 两个起点申请号也出现在历史五轮。`71f56ee5…` 的 HTTP 为 63.26–87.48 ms，`76ed6f0a…` 为 30.03–60.81 ms，两者各有 0/5 笔超过所在轮 P99。复核时用申请号找业务回执，用同一 HTTP 的父子 span 区分抢券读、受理写和异步发券。对慢请求、对照和上述同号等共 1,515 个“轮次 + 入口 trace ID”核对了归档 gzip，其中 85 个有原始 span，5,610 条的 ID、父 ID、名称和起止时刻与 DuckDB 全部相符。两个同时命中 trace 与租约的提交，独立测得的时长相差 0.0050 和 0.0029 ms。[基线逐笔对照与日志行号](../011-ordinary-pool/raw/007-3-entry-controls.csv) · [按申请号查 trace](../otel-analysis/README.md#查一笔请求)

基线的离线库为 `tmp/otel-analysis/007-3-entry-history/entry.duckdb`，五轮的 `--run` 为 `007-3-h245-formal-1` 至 `007-3-h245-formal-5`，`--round` 均为 `repeated-burst`。逐笔表的 `pre_ms` 和 `post_ms` 为两个业务段，`control_` 为匹配的全量普通请求，`trace_control_` 为匹配的普通 trace。`commit_source` 指明采用驱动 span 或受理写租约，未采到的计时留空。

[h5-raw]: ../007-scenario-baselines/raw/tolerance-10-245/007-3/confirmation/frozen/segment-001/report/scenarios/repeated-burst/attempts/005-fixed-repeated-burst-configured/report/repeated-burst/
[h3-raw]: ../007-scenario-baselines/raw/tolerance-10-245/007-3/confirmation/frozen/segment-001/report/scenarios/repeated-burst/attempts/003-fixed-repeated-burst-configured/report/repeated-burst/
[h3-lease]: ../007-scenario-baselines/raw/tolerance-10-245/007-3/confirmation/frozen/segment-001/report/scenarios/repeated-burst/attempts/003-fixed-repeated-burst-configured/report/repeated-burst/pool-leases.json

## 最小补证与判定

若确认开展补证，参照轮沿用现有观测，诊断轮开启新增探针，两轮普通池均为 `minimum-idle=32`、`maximum-pool-size=40`。32 是每实例普通池在总量允许时尽量维持的空闲连接数。连接借出后，空闲数可以低于 32，在用和空闲合计上限为 40。两轮均使用 128 个库存桶、发券消费并发 18 和 012-1 的三峰负载。[40 档实测输入](raw/012-1/inputs/pool-40.toml)

1. **区分凭据扫描计算和请求线程等待。** 在同一采样 HTTP 请求的过滤器、凭据循环入口与出口、首次抢券读的借连接前后、首次 JDBC 操作记录单调时刻和当前线程 CPU 时间。鉴权时先保存在请求属性，取得申请号后合为一条记录，附账号位置和线程标识。与同轮、同峰、同账号位置段的普通请求比较。如果慢请求多出的墙钟时间落在凭据循环里，线程 CPU 也相应增加且随比较次数增加，可把对应的 CPU 毫秒归给扫描。如果墙钟增长而 CPU 很少增加，再看同一原生线程的可运行队列等待增量（`schedstat` 或短窗调度事件）和已有安全点。只有可运行等待与空白对上，才把相应毫秒归给调度。借连接和鉴权前后其余间隙分别保留，按实际边界归因。
2. **区分 MySQL 内部提交等待和 JDBC 调用两端等待。** 固定普通池最低空闲 32、上限 40，复用 `commit_details` 采集目标高峰的 JDBC 和服务端提交。现有慢提交的保留门槛为 80 ms，本批写后最长的 trace 中有 16/18、8/11 笔低于门槛。对现有 5% 采样 HTTP 的受理写额外保留一次申请号、物理会话和提交起止，即可与普通样本配对。按同一会话和 STATEMENT 校时窗找唯一的 COMMIT，检查历史覆盖水位，在校时误差内拆分服务端、送达前和返回后耗时。服务端 COMMIT 若覆盖长调用的大部，按同线程父子事件号追到 stage。需要将 WAIT 定位到墙钟时，复用 009 的独立 WAIT 标记和水位。服务端很短且调用两端差额超过误差，就沿该端查客户端线程或传输。仅见 `waiting for handler commit` 时可判到该阶段。要判成 009 的目录同步，还需在重现窗口补齐提交会话到日志线程、redo 文件管理线程的等待与唤醒关系，以及对应目录 `fsync` 的起止，再计算同一链上的重叠毫秒。[逐提交采集](../005-grant-latency/mysql_commit.py) · [009 的阶段配对](../009-commit-latency/009-1.md) · [009 的目录同步取证](../009-commit-latency/009-2.md)

## 离线复核入口

[逐笔对照 CSV](raw/012-1/entry-controls.csv) 每行对应一笔慢请求。`control_` 为全量同峰对照，`traced_control_` 为有 trace 的同峰对照，`other_` 为同期另一档同号。`hikari_total_upper_ms` 是两次完整包围首调用前区间的池读数之差，`first_outside_pool_and_safepoint_min_ms` 是逐笔扣除两项上界后的非负余额。未采到的单笔计时留空。时间戳为 Unix 纳秒，耗时列标明毫秒或微秒。六轮 49 笔慢样本、49 笔普通 trace 对照与 49 笔对档同号合计查了 147 个“轮次 + trace ID”，其中 100 个有原始 span，共 6,600 条。逐条核对原始 gzip 与 DuckDB 的 trace ID、span ID、父 ID、名称及起止时刻均一致。六轮 Collector 计数与文件条数均相符。

在仓库根目录可按申请号复核任一样本。SQL 与 Redis 要沿同一次抢券 HTTP span 的后代查找，写事务以受理 INSERT 为界。CSV 的 `confirm_log_line` 指向该轮原始应用日志。所有统计使用本地六轮归档。[OTel 查询入口](../otel-analysis/README.md#查一笔请求)

```bash
~/.venvs/voucherx-otel-analysis/bin/python -B eval/otel-analysis/analyze.py trace \
  tmp/otel-analysis/011-1-entry.duckdb --run pair-03-trial-2-pool-40 --round repeated-burst \
  --request-id 76ed6f0a-9db7-47f4-ad5e-76131c26b7c4
```

[p3-40]: raw/012-1/pair-03-attempt-1/trial-2-pool-40/report/scenarios/repeated-burst/attempts/001-fixed-repeated-burst-configured/report/repeated-burst/
[p3-32]: raw/012-1/pair-03-attempt-1/trial-1-pool-32/report/scenarios/repeated-burst/attempts/001-fixed-repeated-burst-configured/report/repeated-burst/
[p3-log]: raw/012-1/pair-03-attempt-1/trial-2-pool-40/report/scenarios/repeated-burst/attempts/001-fixed-repeated-burst-configured/report/repeated-burst/app.log
[p3-db]: raw/012-1/pair-03-attempt-1/trial-2-pool-40/report/scenarios/repeated-burst/attempts/001-fixed-repeated-burst-configured/report/repeated-burst/database.json
[p3-lease]: raw/012-1/pair-03-attempt-1/trial-2-pool-40/report/scenarios/repeated-burst/attempts/001-fixed-repeated-burst-configured/report/repeated-burst/pool-leases.json
[p3-meters]: raw/012-1/pair-03-attempt-1/trial-2-pool-40/report/scenarios/repeated-burst/attempts/001-fixed-repeated-burst-configured/report/repeated-burst/meters.json
[p3-waits]: raw/012-1/pair-03-attempt-1/trial-2-pool-40/report/scenarios/repeated-burst/attempts/001-fixed-repeated-burst-configured/report/repeated-burst/mysql-waits.jsonl
[p3-counter]: raw/012-1/pair-03-attempt-1/trial-2-pool-40/report/scenarios/repeated-burst/attempts/001-fixed-repeated-burst-configured/report/repeated-burst/database-counters.json
[p3-pools]: raw/012-1/pair-03-attempt-1/trial-2-pool-40/report/scenarios/repeated-burst/attempts/001-fixed-repeated-burst-configured/report/repeated-burst/grant-diagnostics.jsonl
[p3-pauses]: raw/012-1/pair-03-attempt-1/trial-2-pool-40/report/scenarios/repeated-burst/attempts/001-fixed-repeated-burst-configured/report/repeated-burst/jvm-pauses.log
[p3-cpu]: raw/012-1/pair-03-attempt-1/trial-2-pool-40/report/scenarios/repeated-burst/attempts/001-fixed-repeated-burst-configured/report/repeated-burst/cpu.jsonl
[p3-traces]: raw/012-1/pair-03-attempt-1/trial-2-pool-40/report/scenarios/repeated-burst/attempts/001-fixed-repeated-burst-configured/report/collector/repeated-burst/traces.jsonl.gz
