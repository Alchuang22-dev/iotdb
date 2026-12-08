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

# FS 语法审查

初审父版本为 `9269a1d9e016e228a796db55b9887fd2406d3879f3ed7fd721d1cfb7a965eff1`。Table 和 Tree 的公开查询语法共用一份可独立传递的对象。旧路径通过符号链接读取同一文件。设计意见另存为按父版本、数据模型、公开拼写索引的记录，每项包含观察、处理意见、验收反例和来源。[生效语法](grammar.json) · [完整审核记录](review.json)

审查覆盖 28 个核心操作、Table 的 27 个命令或模式绑定、Tree 的 23 个绑定。考察范围是本地 dsh 两种配置启用全部查询能力时的接口。对照的是实际注册 schema、公开 help、适配器、原生实现和已有开发 trace。下表记录该父版本的审核意见。采样间隔已完成首例归并，match 已继承 segments 页长，高低平台和时长排序已完成本地验收。

| 审查维度 | 优先处理 | 建议与验收条件 |
|---|---|---|
| 冗余 | `cadence` 是范围及实体上的时间轴统计，在初审版本中只能随滑窗功能开启；`min_by/max_by` 是同一种极值定位的两个方向。 | 优先将 cadence 作为 `stats` 的可选时间轴统计，保留有限值数和等距成立条件。极值定位须先用并列值验证返回时刻和关联行。 |
| 隐含预设 | `match` 默认首页 5 行；排名滑窗默认每实体只保留 1 个；`periodicity` 的自相关版只让正局部峰进入候选。 | 分别登记页长、分页前保留数和生成候选的方法。后两种约束会让某些候选翻页也取不到；用户可显式增大滑窗的 `top`。 |
| 分支不完备 | `low_plateau` 缺少高背景镜像；Table 的 variation/session 只允许按时长降序。同样返回端点的页中，只有部分来源可生成 `candidate_ref`。 | 平台先做信号取负的镜像测试，将输出形态与相对背景方向拆开。时长排序用同一组窗口核对升降序。引用以字段、实体和完整端点能否无损重建为准。 |
| 名称混淆 | `segments(function=lag)` 返回按差值排名的相邻样本对；`periodicity` 返回周期；实际的条件段、变差段、会话却在 `stats.window`。Tree 的 `min_time/max_time` 和 Table 的 `min_at/max_at` 回答不同问题。 | 根据输入和返回对象审查名字。区分注册工具名 `iotdb_fs` 与 `command` 的取值；时间字段区分观测首末时刻和极值发生时刻。 |

**初审版本的五行首页。** 合成参考样本为 `[0,1]`，搜索段为九个等距样本 `[0..8]`，形成八个等长候选。将合成行送入本地原生匹配器，用受控运行器处理分页。当时默认首屏返回 5 行、游标 5；续读返回 3 行、游标为空；直接指定 `limit=8` 一页取全，顺序一致。服务器原八题的历史报告中，七题标注在首位，595 在全量排名中列第 12，618 曾把候选扩大到 20。历史实验同时改变了匹配能力，无法从其成绩分离页长效应。若单测默认值，应冻结距离与搜索范围，只改变首页长度。[页长实现](../llm-sql-fs-comparison/dsh_tool_runner.py#L237) · [原生候选保留](../../iotdb-client/cli/src/main/java/org/apache/iotdb/cli/fs/provider/TableMatch.java#L181)

**初审时的不对称。** 当时通过实际参数校验重放，`low_plateau` 可执行，`high_plateau` 被拒；`variation/session` 的 `order=asc` 被拒而 `desc` 可执行；`condition` 两个方向均可执行。滑窗的 `min` 与 `max` **同时**被拒，属滑窗统计量覆盖范围问题。不要为形式对称一次性开放全部统计量。438 的形态回读和 730 跨模式聚合已有调用证据；上涨峰题 489 不等于高平台的验证题。[开发 trace 归因](../result/fs-command-errors-complete8-audit-v1/REPORT.md) · [窗口抽样记录](../result/fs-window-contract-sample-v1/REPORT.md)

**哪些表面相似的语法应保留？** `count` 的回包还区分行数和空值计数；Tree `wc` 实际执行 `wc -c`。Tree `windows` 可在不读取数据时生成日历网格，`reduce` 还支持跨实体合并原始观测。Tree `cat(where)` 有三题重复实验支持，精简读取入口时要保住过滤顺序。上述各组的计量单位、资源消耗、输出对象或分组语义有实际差异。[Tree 契约与参数校验](../tqtsbench/fs_tool_runner.py) · [cat(where) 重复实验](../result/tqts-cat-numeric-repeat3-20261206/README.md)

**采样间隔归并。** Table 的公开调用为 `{"command":"stats","timeline":"cadence","measurement":"value"}`。可传时间范围、TAG 和分页，旧 `command="cadence"` 继续执行。每个实体至少有三个时间戳且相邻差相等才返回 `cadence_ms`。调用者为滑窗指定的毫秒网格仍由 `cadenceMs` 传入。普通统计和滑窗均按原规则执行。[父树](history/pre-cadence.json) · [合并提案](cadence-merge.json) · [开发集复测](../result/stats-timeline-cadence-v1/REPORT.md)

**匹配分页。** 在采样间隔归并后的树上，`segments(function=match)` 继承 `segments` 的受控分页规则。省略 `limit` 时默认一行，显式 `limit` 可选 1–500 行，在同一范围内传 `offset=next_offset` 继续读取。显式 `limit=5` 可复现旧首页。原生 CLI 保持自己的切片约定，未指定行数时返回全部匹配结果。新旧受控接口的排名距离、并列顺序和可访问候选一致。[合并提案](match-page-merge.json) · [八题开发回放](../result/match-page-limit-v1/REPORT.md)

**平台方向与时长排序。** Table `stats(window="variation")` 的 `form` 增加 `high_plateau`，与 `low_plateau` 共用严格的双侧背景中位数筛选。普通 `plateau` 继续允许两侧独立确定方向。对于 `variation` 和 `session`，`sortBy="duration_ms"` 支持 `order="asc"`（最短优先）和默认的 `desc`（最长优先）。两种方向沿用较长核心、较早起点的同分顺序，均在全局排序之后取 `top` 和分页。438 的旧低平台回执与新版三行逐字段相同，原值与取负序列的高低平台逐段互换。[形态提案](plateau-form-merge.json) · [排序提案](duration-order-merge.json) · [核验记录](../result/plateau-duration-contract-v1/REPORT.md)

**相邻变化的公开命名。** Table 统一入口公开 `iotdb_fs(command="segments", function="adjacent_change", direction="rise"|"fall")`，返回两个相邻观测构成的候选核心。旧 `lag` 映射到同一语法叶节点和原生算子。原八题中两版严格通过均为 1/8，保留为命名澄清。[合并提案](adjacent-change-merge.json) · [配对报告](../result/shape-syntax-names-v1/REPORT.md)

**长回执索引（实验配置，默认关闭）。** Table 结构化回执大于 8192 字节时，dsh 可用已有的 cat(from, offset, limit) 在当前会话内选读缓存结果。源查询游标与缓存页游标独立。开启 EXP_FS_INDEXED_RESULTS=true 后使用该约定。四题配对中，严格通过均为 2/4；新版调用 44→58，已上报 token 增加 15.7%，常规入口沿用父版。[语法提案](indexed-result-merge.json) · [开发回执重放](../result/fs-indexed-response-dev-v1/REPORT.md) · [自主配对复测](../result/fs-indexed-response-pair-v1/REPORT.md)

**Agent Loop 用法。** 先查本次 trace 所在绑定及历史审核意见，再选择复用、参数修改或提交跨节点设计评审。经过设计审核的 `fold_command` 可把原叶节点挂到已有命令的选择参数下，并为原名登记兼容绑定。审查查询会检查父树与绑定覆盖，并报告本地证据文件是否已更改。新一轮须复核发生变化的证据。历史报告的服务器路径保存在审核记录中。

```sh
G=benchmark/tqtsbench/interface_loop
node "$G/fs_grammar.mjs" review
node "$G/fs_grammar.mjs" review table '{"command":"segments","function":"match"}'
node "$G/fs_grammar.mjs" verify
node "$G/fs_grammar.mjs" merge benchmark/fs-grammar/grammar.json proposal.json
```
