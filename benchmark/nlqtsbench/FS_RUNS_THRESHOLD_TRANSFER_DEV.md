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

# 现有 runs 在首次高于与最后低于阈值开发题上的迁移复测

从原余下的 56 道 L1 时间点定位题中抽取 8 道新开发题。每种操作各含 2 道全年题和 2 道整月题，排除此前 16 道时间点题的通道和输入文件，本轮也不重复通道和文件。分层内先平衡已选的源文件行数规格，再用固定盐值与源序号的哈希打破平局。余下 48 道时间点题与原封存测试集未运行。

两臂均用冻结的 stats-at-v1 FS、固定首读 help、deepseek-flash 和相同公开题面。唯一开关为 predicateRuns，控制 runs 在工具定义、help 和工具执行器中的可用性。原有 stats（含 min_at/max_at）、分桶、rolling、cadence 和原始行读取均可用。每题三对独立会话，交替安排先后；每场限 48 次工具调用、120 秒、每次生成 8,192 tokens。本轮未开发新命令，未重跑 SQL。

## 判据与计数口径

依照 benchmark 的阈值定位口径，取范围内第一个严格高于阈值或最后一个严格低于阈值的样本。原生核验读取完整段序列，以首段 first_time 或末段 last_time 核对 gold。模型端另按实际收到的回执计数：测点、数值字段、严格比较和阈值均匹配，目标端点等于 gold，才计“端点命中”。要计“单页充分”，首次定位还需从题目起点或更早处搜索且读到第 0 页；最后定位需搜到题目终点或更晚且读完末页。该口径允许安全缩短另一侧范围。多条回执联合得出答案的会话可严格通过，但其单次局部读取不因此计为充分。命中后追加调用只计在该回执后新模型步发起的调用。

预登记成本判据要求至少 6/8 道题的调用数和含缓存全程 token 的题内配对差中位数均下降，且严格通过总数不降。分母包含全部 48 场。比较方向统一为关闭 runs → 开启 runs。

| 题型 | 每臂会话 | 严格通过 | 工具调用（含首读） | 全程 token | 开启后使用 runs / 端点命中 / 单页充分 |
|---|---:|---:|---:|---:|---:|
| 首次高于 | 12 | 12 → 11 | 120 → 53 | 618,881 → 184,641 | 12 / 12 / 12 |
| 最后低于 | 12 | 10 → 10 | 110 → 83 | 636,718 → 630,767 | 12 / 10 / 9 |
| 合计 | 24 | 22 → 21 | 230 → 136 | 1,255,599 → 815,408 | 24 / 22 / 21 |

| 源序号 | 通道与时间范围 | 操作 | 原生段数 | 严格通过 关→开（各 3 场） | 单页充分（开启） | 调用配对差中位数 | token 配对差中位数 |
|---|---|---|---:|---:|---:|---:|---:|
| 151 | 441 · 2022-07 | 最后 < 6.07 | 8 | 2 → 2 | 3/3 | -1 | -1,518 |
| 165 | MULL · 2017 | 最后 < -1.528 | 915 | 3 → 3 | 3/3 | +1 | +9,058 |
| 167 | m_18 · 2020 | 最后 < 0.052 | 1,592 | 3 → 3 | 1/3 | -1 | +31,482 |
| 194 | 155 · 2021-05 | 最后 < 0.164 | 8 | 2 → 2 | 2/3 | -2 | -30,966 |
| 196 | 170 · 2021-04 | 首次 > 456.0 | 1 | 3 → 3 | 3/3 | -2 | -38,416 |
| 210 | 811 · 2019 | 首次 > 11.8 | 13 | 3 → 2 | 3/3 | -2 | -22,288 |
| 213 | HULL · 2017-02 | 首次 > 0.737 | 131 | 3 → 3 | 3/3 | -1 | -19,836 |
| 216 | m_11 · 2020 | 首次 > 0.122 | 4,669 | 3 → 3 | 3/3 | -17 | -62,767 |

## 判定与原始调用证据

原生 runs 在全部 8 题返回了与官方答案一致的首段首时刻或末段末时刻。模型在开启组的 24 场全部主动调用 runs。总调用减少 40.9%，含缓存总 token 减少 35.1%。6/8 题的两项题内配对差中位数均下降，达到成本门槛；严格通过从 22/24 降至 21/24，未达到总体迁移门槛。官方零容差 hit 与严格命中数一致。关闭组有一场（194，第 3 对）触及生成 token 上限后没有提交，运行器记为 infrastructure_error，按预登记计零分。其余 47 场完成。

- **首次高于**。12/12 场首次 runs 回执就足以定位。即使还有后页，也无需遍历它们：216 有 4,669 段，第 1 对的 seq 20 只返回前 5 段，首行已给出正确时刻。四题题内调用与 token 中位数均下降，该组全程 token 减少 70.2%。取到充分证据后，12 场均追加了查询，共 22 次。唯一失分是 210 第 1 对；seq 20 的首段和 seq 25 的原始样本均给出 1547018100000，即 2019-01-09 07:15:00 UTC，提交为 03:05:00。
- **最后低于**。12 场中有 10 场的 runs 回执命中目标端点，其中 9 场有单页充分证据，仅 5 场在第一次 runs 就取得充分证据。165 全年有 915 段，第 1 对 seq 20 的前 500 段仍有后页；随后缩小到覆盖年末的区间，seq 45 才从末页拿到正确段末。167 全年有 1,592 段，第 1 对先分桶再查单日，seq 34 命中正确段末，但单日页无法单独排除全年余下日期有匹配。两道全年题的 token 配对差中位数分别为 +9,058 和 +31,482。四道末次定位题合计 token 仅减少 0.9%。
- **末样本与向下穿越有可观测的区别**。151 第 1 对的 seq 20 给出末段 95 个样本，首时刻 2022-07-29 17:15、末时刻 2022-07-30 16:45 UTC；194 第 3 对的 seq 27 给出末段 41 个样本，首时刻 2021-05-31 13:45、末时刻 23:45 UTC。两场最终都提交了最后一个低值段的首时刻。按本 benchmark 的“最后一个低于阈值的样本”口径，两次均失分。两场工具均返回了所需证据。
- **接口结论**。保留 runs 作为现有连续段接口。首次定位已经有可直接使用的读取路径，剩余成本集中在命中后的复核和时间戳交付。对末次定位，最值得单独验证的通用改动，是允许从时间末端读取一个满足段或样本，明确标出“最后匹配样本”并给出可直接读取的 UTC 时刻。这可以分别检验正序分页和端点混淆；本轮只测试了既有接口。

服务器归档在 `/data/zzy/iotdb-fs-exp/results/nlqts-temporal-localization-dev-v1/runs-threshold-transfer-v1/`。预登记与冻结配置见 `registration.json`，离线原生核验见 `native-check.json`，逐场调用、回执序号、评分与哈希见 `audit.json`。原始会话在 `trials/<重复>/<源序号>/<off或on>/dsh-session/`。本地已复核 48 个原始日志，归档包的 SHA-256 为 `ce879215970a9fd8812a530767696d78f878d0c7b54e280370212a5bccc0f05b`。
