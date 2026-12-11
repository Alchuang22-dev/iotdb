<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements. See the NOTICE file
distributed with this work for additional information
regarding copyright ownership. The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License. You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied. See the License for the
specific language governing permissions and limitations
under the License.
-->

# 从开发 trace 到 FS 语法树

范围是 Table 与 Tree 两种 dsh 只读查询入口。登记的是仓库中启用全部查询能力的配置。实验臂另行冻结实际开关。原生 CLI 的写操作、交互 Shell、SQL 工具和独立的题库上下文工具保留各自契约。此树由实验端读取，不进入学生模型的提示词。

TigerFS 将 PostgreSQL 数据和元数据映射成可寻址的资源，行与表属性可以通过已有文件操作读取。Plan 9 的 9P 协议让不同资源共享一组文件操作。这两项工作支持把“操作哪个对象”和“执行哪种操作”分开设计。下文的语法合并、成本预算和验收规则是本项目的设计。[TigerFS 数据访问示例](https://tigerfs.io/data-first/) · [Plan 9 from Bell Labs](https://9p.io/sys/doc/9.html)

## 语法树与已有状态

一次调用先绑定数据模型与对象，再按产生式选择参数，最后按该节点的契约返回对象或结果页。生产操作的标识只供评测端使用。表中斜线后的名字是现有公开参数的取值。完整的机器可读树登记各个绑定的字段、类型、枚举、规范语义和兼容拼写。[独立语法树](../../fs-grammar/grammar.json) · [四类语法审查](../../fs-grammar/README.md)

| 语法分支 | 核心功能 | Table 入口 | Tree 入口 |
|---|---|---|---|
| contract / namespace | 获取契约、列举或搜索路径 | help、裸 segments 目录、ls | help、ls、tree、find |
| inspect | 对象类型、文件属性、底层元数据、列定义、采样间隔 | file、stat、meta、schema、stats(timeline=cadence) | file、stat、meta、schema |
| read | 取样本，选取首部、尾部、时间范围或已返回候选 | cat、head、tail，cat(from, positions) | cat、head、tail，设备 cat(where) |
| aggregate | 计数、按范围统计、按组归约 | count、stats，window=fixed/explicit，stats(from, positions, parts) | count、stats(windows)、reduce(metrics, group_by, rank_by) |
| window | 形成网格、滑窗、条件段、变差段、会话 | stats(window=sliding/condition/variation/session) | windows 生成网格，sessions 按间隔分段 |
| locate / analyze | 定位极值、相邻变化、形状匹配，估计周期或观察间隔 | segments(function=min_by/max_by/lag/match/periodicity) | extreme(mode=min/max)、gaps |
| interval | 从已知核心得到包含该核心的事件区间 | expand(coreStartMs, coreEndMs, reversalPolicy, flatEndpoint) | — |
| text | 按行搜索、投影、并排读取、连接或统计字节 | — | grep、cut、paste、join、wc |

作用域、投影、窗口形成、统计量、排序、分页、详情属于各自产生式的参数。比如窗口统计中，滑窗的统计量与显式窗口的统计量按模式登记，先排再分页；候选引用已绑定字段和实体，不能自由叠加新的范围。Table 的 startMs 支持 UTC 或 epoch ms，Tree 的 start_ms 采用整数。共享语义轴允许追踪这两种拼写，类型与执行契约分别校验。Tree 的 min_time 是首个非空观测时刻，Table 的 min_at 是最小值对应的最早时刻。两者不可按名称相似度归并。

采样间隔归并保留相同的时间轴算子和分页回执。历史 `cadence` 可直接回放，`stats(timeline=cadence)` 按需触发。滑窗的 `cadenceMs` 是调用者指定的网格间隔。旧 boundary 对应已知核心扩展的 bridge_short + exclude，旧 expand 默认 stop + include；两者的默认回包不同。旧 rolling、runs、segments/variation 和 segments/session 各自归入 Table 的窗口模式。回放历史调用时沿用当时的参数、产物和排序。无法从一次调用中判断语义等价时，记录未知并保留原始版本。

## 合并与决定

1. 从此前保留的接口开始。冻结代码、配置、父树摘要及开发题清单，定位真实调用与受阻状态。同时回看相同产生式上已保留、回退或仅供组合验证的轮次；重复提案须说明这次改变了哪条证据。
2. 用输入对象、结果粒度、时间与实体边界、空值与并列规则判断是否为同一功能。先列出等价的单调用或已有调用链，并将往返、回读和固定 schema 成本分别记账。已有语义足够时选用 `reuse`；即使最终答错，也可以作出零接口改动的决定。
3. 确认缺口后，一次提案定位到一个产生式及其公开绑定。`add_option` 仅允许挂载已登记语义轴的可选字段，已有同义拼写时强制复用；`extend_choice` 仅允许在该分支独占的枚举上补一个值。保留旧默认语义。所有提案都必须与父树摘要一致，先输出候选树，再实现。已审核的 `fold_command` 可重挂叶节点并登记旧拼写兼容。未知语义轴、共享枚举变更、输出 schema 变更、新根命令或预算不足转人工设计评审。同义的新枚举值也由人工结合调用反例判断。
4. 独立评测端将实际 dsh 注册的工具、参数类型、必填标记、选择器、枚举及输出 schema 与候选树比对。执行侧同时核对 Tree 各命令的字段归属，以及 Table 各窗口的形成参数、必填字段和可执行聚合。冻结的行为检查器还须覆盖新增能力的正例、跨模式反例、已有默认行为、输出语义与分页。旧选择器上改算法、自然语言帮助或回包文本时也要登记归因和行为检查。
5. 契约通过后才能启动原开发题及预登记负例的配对。晋级另按整题质量、成本和拓展验证决定，失败保留父版本及被拒反例。下一轮从所选保留版本继承同一套累计预算，封存题不参与合并。

初始预算是本轮的工程选择。每个配置的根命令数封顶于现状；在独立设计复核前，每个配置累计最多额外使用两个可见参数名、两个分支参数绑定、两个枚举取值。沿用参数名挂到多个分支也消耗绑定预算。实际 schema 的字节/token、每种模式合法组合的增加量和负例表现仍需分别登记。这些计数限制扩大选项的速度，无法自动判断两个算法的语义等价性。

## 执行与示例

在仓库根目录运行。第一条读取两个实际注册入口与适配器，不连接 IoTDB 或模型。第二条为历史调用定位父节点。

```sh
G=benchmark/tqtsbench/interface_loop
node "$G/fs_grammar.mjs" verify
node "$G/fs_grammar.mjs" review table '{"command":"cadence"}'
node "$G/fs_grammar.mjs" locate table '{"command":"boundary"}'
```

以 438 为例，历史采样回执已能通过同一已知核心和两条独立策略解释端点差异。以下是一次可重放的零增长提案。用 verify 输出的 base 填入摘要，trace 中的题号与本轮开发清单一致。

```json
{
  "base": "<父树摘要>",
  "profile": "table",
  "production": "interval.expand",
  "selector": "expand",
  "trace": ["438#call-b72e00761f1b22d2"],
  "existing": "stop/bridge_short 与 include/exclude 可以独立组合",
  "gap": "该调用未显示第五种边界语义，重复建立 verify_boundary 没有增量能力",
  "preserve": "固定同一核心；分别复核端点、样本数及两侧停止原因",
  "action": "reuse"
}
```

```sh
node "$G/fs_grammar.mjs" merge "$G/fs_grammar.json" proposal.json > candidate-grammar.json
python3 "$G/gate.py" ROUND freeze PROFILE PARENT_CODE EVALUATOR DEV_SELECTION SEALED_IDS SCORE_REVIEW --proposal proposal.json
python3 "$G/gate.py" ROUND check CANDIDATE_CODE
python3 "$G/gate.py" ROUND dispatch PASSING_ATTEMPT_NUMBER
```

PROFILE 中用 `fs_grammar: {"profile":"tree","plugin":"fs-discovery-tools.mjs"}` 或相应的 Table 插件文件名登记入口；快照同时包含适配器及运行依赖。第二轮起可在 freeze 上用 `--grammar-parent-round RETAINED_ROUND` 指向之前决定保留的轮次。该目录的协议与通过验收的候选须通过哈希核验。每轮的 protocol 中保存 base-grammar、proposal 和 merged-grammar，state.json 保存候选验收结果。题号属于开发集由 gate 检查，调用号的内容由原始 trace 或已有 discovery card 核实。普通 BM 脚本仍可独立做基线采样；只有经 gate 冻结、校验、分发的记录可用于新接口晋级。既有 prepare-only 历史回放单独保留。

## 已保留函数目录的主线整合（2026-12-11）

`registered-functions-merge.json` 将已通过人工审核的注册函数绑定纳入 Tree 树；历史父树保存于 `history/pre-registered-functions.json`。新树声明实际 feature 集、`stats.where` 和注册函数名称类型，并登记 `/@functions` 与 SQL `/functions` 的同源目录。根命令数仍为 23，没有为每个 UDF 新建命令。此合并登记已有实现，不作为新的模型收益实验。

快照必须同时包含 `function_catalog.py` 与 `function-catalog.json`，不能只复制工具适配器。门禁按树声明的实际 features 检查参数绑定、共享目录和调用模板；错误参数反例必须确实改变源代码，禁止无效字符串替换形成假通过。冻结的 `function_names` 决定当前实例可展示的共同绑定，函数定义仍只来自共享目录。TERN 已验证 AVG、INTEGRALAVG；TQTS 32867 尚未注册 INTEGRALAVG，当前仅展示经四个只读账户核验的 AVG。

强 SQL 的 `multiStatement=true` 保留原 S+ 每次 1..8 条语句、共享时限与回执预算。共享目录按该入口生成 `statements` 模板；单语句模式仍生成 `sql` 模板。函数含义不因输入封装而改变。TQTS 原八题的整合回归由 `tqts-retained-mainline-20261211/gate` 完成 freeze/check/dispatch，不能与单项消融混记。
