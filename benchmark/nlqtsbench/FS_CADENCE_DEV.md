<!--
  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
-->

# 滑动窗口开发集的采样周期优化

在上轮已能正确读取完整滚动窗口的 FS 上，增加按实体查询采样周期的只读命令 `cadence`。时间范围与 TAG 先过滤，再扫描各实体的时间戳。返回首末观测、时间戳个数、有限值个数和相邻间隔的最小值、最大值。只有至少三个时间戳且所有相邻间隔均相等时才返回 `cadence_ms`。这个值表示所选范围内的观测周期。NULL 和非有限值仍占观测时刻，仅有限值计入 `finite_count`。

```text
cadence /factory/readings.csv --field temperature --tag-filter site eq north --start 0 --end 86400000 -f csv
```

候选 dsh 适配器在 `rolling` 第一页为空时，用同一字段、时间范围与 TAG 再读取一次采样概况，共享原调用的超时预算。返回信息区分查无观测、周期不一致、未能核实规则周期，以及周期一致但没有完整有限窗口。多实体时提示按实体读取。成功页和超出末页的分页请求不会附加诊断。仓库运行器提供 `--fs-output-mode cadence`，`rolling` 模式可复现原接口。

## 同轮配对

原八道 NLQTSBench 开发题，每题每臂各一次新 dsh 会话，均使用 deepseek-flash、相同公开题面、冻结接口、48 次工具调用和 120 秒预算。候选臂增加周期读取与诊断，按题平衡运行先后。剩余 43 道滑动窗口题和既有封存集未动用。

预登记主指标是从开始到模型首次收到目标实体两个正确端点的工具调用序号（从 1 起算，未命中记 49）。保留为开发候选的条件是严格通过数不降、逐题调用数差的中位数小于零，且改善题数多于退化题数。

| 指标 | 原 rolling | 加入 cadence |
|---|---:|---:|
| 严格通过（共 8 题） | 7 | 7 |
| 首次命中调用序号中位数 | 6.5 | 6.5 |
| 模型工具调用总数 | 88 | 79 |
| 首次命中前 head 调用 | 9 | 3 |
| 首次命中前传入非观测周期的 rolling 调用 | 0 | 0 |
| 全会话传入非观测周期的 rolling 调用 | 2 | 2 |
| 模型显式调用 cadence | 0 | 8 |
| 适配器附加周期读取 | 0 | 2 |
| 底层 CLI 启动总数（含附加读取） | 77 | 69 |
| 命中后继续调用总数 | 33 | 27 |
| 每题 token 中位数（含缓存） | 40,340.5 | 34,921.0 |
| 每题耗时中位数（秒） | 47.8 | 46.0 |

逐题比较，4 题提前、2 题持平、2 题推迟。候选减基线的配对差中位数为 -0.5 次调用。候选臂有 8/8 题从显式周期查询收到正确的周期和实体。底层 CLI 次数排除本地 help 和适配器准入拒绝，包含附加读取。

| 开发题 | 首次命中（旧 / 新） | 最终严格通过（旧 / 新） | 总调用（旧 / 新） | 新臂首次命中的调用 seq |
|---:|---:|---|---:|---:|
| 226 | 9 / 9 | 是 / 是 | 19 / 14 | 36 |
| 232 | 8 / 6 | 是 / 是 | 11 / 6 | 30 |
| 241 | 5 / 7 | 是 / 是 | 7 / 14 | 32 |
| 247 | 6 / 5 | 是 / 否 | 6 / 6 | 28 |
| 249 | 6 / 7 | 是 / 是 | 11 / 10 | 32 |
| 251 | 7 / 5 | 否 / 是 | 12 / 5 | 28 |
| 253 | 6 / 6 | 是 / 是 | 13 / 9 | 30 |
| 274 | 8 / 7 | 是 / 是 | 9 / 15 | 32 |

## 复核与决定

按预登记门槛，保留为 FS 滑动窗口开发候选，可通过 `--fs-output-mode cadence` 启用。各臂自身的首次命中中位数均为 6.5，配对差中位数为 −0.5。这两种汇总分别先在臂内和同题间计算。八题全部在两臂中读到正确端点，每题每臂仅运行一次，收益幅度较小。

第 232 题在 seq 23 读取周期，seq 30 收到正确窗口，首次命中从第 8 次提前到第 6 次。第 241 题在 seq 23 已取得 15 分钟周期，随后又调用 `stats` 和 `head`，到第 7 次才命中。同轮基线第 5 次已命中。两臂在首次命中前都没有填错周期。候选会话的两次错误周期都出现在命中之后，第 274 题 seq 49 和第 226 题 seq 40 收到了空页的周期诊断。因此本轮支持以元数据读取替代一部分原始行探索，尚未测出空页诊断对首次命中或严格通过的贡献。

两个严格失分来自不同环节。基线第 251 题第 7 次调用已取得正确端点，之后会话超时。候选第 247 题第 5 次调用取得正确端点，最终答案文本也正确，但中途把 schema 和 meta 当成独立工具，两次均遭拒绝。冻结运行器按工具协议判失败。两题都保留在分母。

服务器独立核验了原八个题库中按题目时间和 TAG 选出的样本数、周期，以及把实测周期交给 rolling 后得到的端点。八题均与上轮独立证据一致。第 241 题回放错误的一天周期时，空页报告实测为 900,000 毫秒。无匹配 TAG 的反例报告零观测，超过结果末尾的分页保持空页。单元测试另覆盖少量观测、不规则间隔、NULL、不同实体和大整数时间差。

服务器归档位于 `/data/zzy/iotdb-fs-exp/results/nlqts-rolling-window-dev-v1/cadence-dev-v1/`。`registration.json` 保存预登记与哈希，`semantic.json` 保存原生校验，`comparison.json` 记录逐调用实收与底层执行，`trials/` 保存原始会话。
