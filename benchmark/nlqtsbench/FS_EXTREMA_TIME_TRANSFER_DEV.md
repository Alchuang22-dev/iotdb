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

# 时间点定位新增八题的极值聚合迁移复测

在八个新的开发题和通道上，冻结的 FS 极值时刻聚合达到了预登记的迁移判据。每题三对新旧会话，八题的调用数和全程 token 配对中位数都下降，严格提交均为 23/24。所有新版会话都主动请求了相应的 min_at 或 max_at，并在工具回执中收到了与评测时刻相符的样本时间。

## 选题与配对

从上轮未运行的 64 道 L1 时间点定位题中，按公开题面的最大值/最小值、全年/整月交叉分层，每格选 2 道。排除上轮八个通道和输入文件哈希，本轮内也要求通道和输入文件互异。同层优先选择本轮已选次数较少的数据行数规格，再按预设盐值与源序号的哈希确定顺序。八个文件覆盖 56,958、69,680、175,296 行三种规格。选题和运行计划在模型调用前写入 registration.json。剩余 56 道时间点题未运行，原封存测试集未动用。

两臂均沿用上一轮冻结的可执行文件、工具配置、固定首读 help、模型 deepseek-flash 和公开题面模板。每题每臂启动三个独立会话，配对交错安排先后，每场限 48 次调用、120 秒、每次生成 8,192 tokens。求解会话未提供示范调用、参考 SQL、gold 或人工标签。评分端单独核对原生 stats 的极值及其最早时刻；八题的默认输出和仅投影 count/min/max 的输出均与旧版逐字节相同。本轮检验极值定位的迁移，未重跑 SQL、阈值题或路由实验。

预登记门槛为至少六道题的调用数和 token 配对差中位数同时为负，而且八题合计严格通过场数不下降。每题先对同一重复求“新版减旧版”，再在该题的三次重复内取中位数。保留全部会话。

## 结果

| 指标 | 旧 FS | 新 FS |
|---|---:|---:|
| 严格通过 / 官方零容差 hit | 23/24 | 23/24 |
| 工具调用（含固定首读） | 113 | 63 |
| 扣除固定首读的工具调用 | 89 | 39 |
| 全程 token（含缓存读取） | 436,295 | 208,886 |
| 未缓存输入 / 缓存读取 / 输出 token | 65,984 / 332,416 / 37,895 | 46,228 / 148,864 / 13,794 |
| 超时 / 工具报错 | 0 / 0 | 0 / 0 |

24 对中有 23 对同时减少了调用和 token。剩余一对为 214 的第一次重复，调用都是 3 次，token 从 10,577 降到 9,625。

| 源序号 | 通道 | 题型 | 严格通过 旧→新 | 三对的调用差中位数 | 三对的 token 差中位数 |
|---|---|---|---:|---:|---:|
| 161 | 891 | 整月最小值 | 2/3 → 3/3 | -2 | -7,776 |
| 172 | 166 | 整月最大值 | 3/3 → 3/3 | -5 | -20,894 |
| 176 | 430 | 全年最小值 | 3/3 → 3/3 | -1 | -4,943 |
| 181 | 647 | 整月最大值 | 3/3 → 3/3 | -2 | -8,561 |
| 188 | HUFL | 整月最小值 | 3/3 → 3/3 | -2 | -7,576 |
| 190 | m_06 | 全年最大值 | 3/3 → 2/3 | -2 | -5,929 |
| 200 | 495 | 全年最小值 | 3/3 → 3/3 | -2 | -9,182 |
| 214 | LUFL | 全年最大值 | 3/3 → 3/3 | -1 | -3,702 |

## 回执命中与最终交付

- 172 第一对，旧版查最大值、等值段，再执行四次 cat，共 7 次工具调用。新版在 seq 20 的 stats 回执中同时读到最大值 301 和 max_at=1654111800000，随后正确提交，共 2 次。该场新版的闭区间上界多包含下月起始时刻，故只能记作端点命中。
- 24 场新版的目标通道、对应极值时刻列及返回的时刻均匹配。首次命中回执中有 21 场的请求起止毫秒精确覆盖题目日历范围。176 重复 1、200 重复 3 的闭区间上界少 999 毫秒，172 重复 1 多 1 毫秒。11 场命中后直接提交，另 13 场又用了 14 次工具调用。
- 190 第三对，新版 seq 20 给出 max_at=1580594700000，seq 25 和 30 的 runs、cat 又返回同一最早样本。正确 UTC 为 2020-02-01 22:05:00，最终提交成了 22:04:30。旧版该场答对。161 第三对则相反，旧版 seq 25 和 30 都给出 1611747000000，最终提交 11:30 而正确时刻为 12:30；新版用一次 stats 正确提交。两次失分均发生在工具已返回正确毫秒之后。
- 这批新题和上轮极值开发题都观察到调用与 token 下降。证据覆盖同一 benchmark、同一 dsh 模型和极值定位模板下的新通道与日期。三次重复衡量同题会话波动，独立题目数为八。此次未检验跨题型收益。

服务器归档目录为 `/data/zzy/iotdb-fs-exp/results/nlqts-temporal-localization-dev-v1/stats-at-transfer-v1/`。选题和冻结版本见 `registration.json`，原生输出见 `native-check.json`，逐场回执、评分和日志哈希见 `audit.json`。本地已核对 48 份原始日志哈希。原始包 `paired-traces.tar.gz` 的 SHA-256 为 `2821a8112ee77d0d3abfb605593ca9ba88ebf1954f15fcc51abf8c08fd051411`。
