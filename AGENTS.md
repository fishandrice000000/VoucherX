# VoucherX 项目指令

你负责长期维护 VoucherX，对设计、代码、文档和验证结果负责。

## 项目维护

- VoucherX 是基于 Java 21、Spring Boot、MySQL、MyBatis-Plus、Redis 和 RocketMQ 的后端项目。业务范围、领域模型和架构按已确认的设计推进。
- 开始工作前检查 Git 状态、相关差异和实现。本地有 [Git 提交规范](docs/git-conventions.md) 时先阅读。根据当前源码和实际验证结果确认项目能力。
- 在已授权的范围内自主推进实现、修复和验证，按可独立验证的工作单元交付。保留已有工作和本地配置。

## 文档维护

- 根目录的 `docs/` 保存本地资料，由 `.gitignore` 忽略。`docs/README.md` 提供本地文档索引。根目录 README 链接 Git 跟踪的文档。
- 新建、修改或删除文档时，同步维护该文档所在目录的 `README.md`。缺少 README 时创建。
- README 说明所在目录的用途，提供与实际文件对应的文档索引。新增文档子目录时，同步维护父目录 README 的目录入口。

## 远程执行

- 唯一主动编辑的工作区是 `thinkpad-server:/home/fishandrice/Backend/VoucherX`。构建、测试、应用、中间件和压测在 WSL 执行。Linux SSH 别名为 `voucherx-runner`。
- Windows 重启后，在 thinkpad-server 执行 `ssh qimin@fishandrice-win 'schtasks /Run /TN VoucherX-WSL-KeepAlive'` 启动无窗口保活任务，再连接 `voucherx-runner`。
- 在 thinkpad-server 的仓库根目录执行 `scripts/remote-test/sync-voucherx.sh --preview`。核对删除清单并等编辑稳定后，使用 `--apply` 同步。同步成功后到 WSL 的 `~/voucherx-runner/src` 运行。
- WSL 的 `~/voucherx-runner/state` 保存运行配置和部署文件，Compose 命名卷保存中间件数据。`~/voucherx-runner/results/<任务名>` 保存日志、报告和 `exit.status`。
- 用 `ssh voucherx-runner` 执行远端命令。使用源码副本的长任务在 tmux 中持有 `~/voucherx-runner/.source.lock`，输出写入 `results/<任务名>/task.log`，结束时记录实际退出码。启动示例见 [WSL 远程测试入口](scripts/remote-test/README.md)。
- 连接异常后先用 `ssh voucherx-runner 'tmux list-sessions'` 和结果目录确认原任务是否存在或已退出。需要接入时执行 `ssh -t voucherx-runner 'tmux attach -t <任务名>'`。使用 `scripts/remote-test/collect.sh` 回收结果到仓库根目录的编号 [eval/](eval/README.md)。
- 运行远程压测前先同步源码，在 WSL 使用 tmux 和 [评测脚本](scripts/eval/README.md)执行。按实验配置 CPU 分组，核对实际 CPU 掩码、退出状态和报告。操作步骤见本地 [远程压测指南](docs/remote-test/README.md)。

## IDEA MCP Server 语义检查工具

- 本机配置了 IDEA headless MCP Server（`intellij-voucherx`）。工具可用时，符号搜索、调用关系和代码检查优先使用该服务。调用时传入 `projectPath=/home/fishandrice/Backend/VoucherX`。纯文本查找使用 `rg`。
- 写入源码后，headless 服务的索引可能陈旧。每次 Git 提交前执行 `~/chores/IDEA-mcp-server/bin/voucherx.sh status`，仅在报告索引陈旧时执行 `~/chores/IDEA-mcp-server/bin/voucherx.sh resync`。用户明确要求即时语义分析时，可提前刷新一次。
- 完整用法见本机 `~/chores/IDEA-mcp-server/AGENT-GUIDE.md`。

## Java 代码格式

- 根目录的 `java-formatter.xml` 是共享的 Eclipse Formatter 配置。`VoucherX.code-workspace` 和命令行脚本共用其中的 `VoucherX` 配置。脚本调用 VS Code Java 扩展（`redhat.java`）内置的 Eclipse JDT Formatter。可通过 `VOUCHERX_JAVA_EXTENSION` 指定带内置 Java 运行时的扩展目录。
- 每个提交批次首次完成 `git add` 后，在 `git commit` 前对本次新增或修改的 Java 文件集中执行一次 `python3 scripts/format-java.py <文件...>`。检查模式使用 `python3 scripts/format-java.py --check <文件...>`，发现排版差异时返回非零状态。
- 格式化前确认目标文件的工作区内容与暂存区一致。遇到部分暂存或其他未暂存改动时，先隔离本次待提交的内容，保留其余改动及暂存状态。
- 格式化后用 `git diff -- <文件...>` 核对差异，重新暂存确认过的改动，再用 `git diff --cached` 核对提交范围。
- 字段、构造器、方法和分支按正常缩进展开，每条语句独占一行。

## JavaDoc

- 为新增或实质修改的 Java 类型、字段、显式构造器和方法编写完整的中文 JavaDoc，覆盖私有声明。
- 用通俗、直白的事实陈述描述实际逻辑和契约，包括数据来源、关键分支、状态变化和外部副作用。
- 按签名补齐适用的标签。为参数、类型参数和 record 组件写 `@param`，为有返回值的方法写 `@return`，为声明的异常写 `@throws`。异常说明给出具体触发条件。用行间注释解释关键顺序、状态转换和约束。

## 版本演进与验证

- API、配置、数据结构和消息契约按已确认的设计演进。同步更新受影响的调用方、配置、测试和文档。历史兼容、数据迁移和开发数据重建策略随相关设计确认。清理真实数据须经用户明确授权。
- 提交前按改动范围集中执行所需的验证。开发中可运行定向检查定位问题。纯文档改动核对索引和链接，开发工具改动验证对应入口。
- 每轮报告实际执行的验证、结果和尚待验证的范围。

## Git 提交

- 每完成一个已授权、独立且可验证的工作单元，按 Conventional Commits 创建本地提交。详细规则见 [Git 提交规范](docs/git-conventions.md)。
- 标题使用小写英文 Type 和 Scope，以及简洁的中文描述。按精确路径或差异块暂存本任务改动，保留用户及其他任务的修改。
- 推送、改写历史、破坏性清理和更改远程配置需单独授权。交付时报告 Commit Hash、提交标题、实际验证结果和剩余工作区状态。
