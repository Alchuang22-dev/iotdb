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

# NLQTSBench 时间点定位开发题的配对诊断

强 SQL 与现有 FS 在八题上都严格通过 8/8，官方零容差 `hit` 也均为 8/8。SQL 共用 19 次工具调用，FS 共用 41 次，其中 8 次是固定首读 `help`。扣除首读后，FS 仍多用 14 次。两臂均无工具报错、超时或违规调用。

## 选题与运行口径

在已迁移的 72 道 L1 Temporal Localization 题中，按公开题面的四种操作分层，每种取一道全年题和一道整月题。每格取此前未分配、未运行的最低源序号，共八个不同源文件。其余 64 道时间点定位题未运行，原封存测试集未动用。题号均为 `tasks.json` 从 1 起算的源序号，表内另列原始 task ID 尾号。

每题每臂新开一个 deepseek-flash dsh 会话，在每种操作内交替安排哪一臂先跑。每场限 48 次工具调用、120 秒和每次生成 8,192 tokens。SQL 使用冻结的通用 IoTDB 方言配置。FS 使用固定首读 help、支持 runs、rolling 和 cadence 的原基线。两臂仅接收公开题面、表结构、工具契约及统一 UTC 提交格式。评分端先用六个合成用例校准严格格式和上游 evaluator.score_hit，再为每题核对迁移 oracle 与原题答案。本轮只增补时间戳交付与评测支持，无 FS 或 SQL 接口修改。

## 逐题调用证据

下表 seq 是该场原始 session.v3.jsonl 中的事件号。每个会话从头编号。调用数包含固定入口。token 为模型各步累计，含缓存读取。

| 源序号 / ID 尾号 | 操作 | 正确提交（UTC，两臂相同） | 调用 SQL / FS | token SQL / FS | FS 证据 |
|---|---|---|---:|---:|---|
| 145 / 00173 | 最大值 · 全年 | 2020-07-13 15:15:00 | 2 / 4 | 3,766 / 14,803 | seq 20 返回最大值 0.56，25 返回其 9 个连续同值样本的首末时刻，30 又读原始行。 |
| 146 / 00174 | 最小值 · 全年 | 2019-08-28 08:00:00 | 1 / 8 | 2,711 / 26,627 | 先查 schema、count、meta、head。seq 34 返回最小值 0.07，39 返回其 69 个同值样本的首末时刻，44 再读邻近样本。 |
| 149 / 00184 | 最小值 · 整月 | 2020-03-31 22:00:00 | 2 / 3 | 5,364 / 10,235 | seq 20 返回最小值 292，25 返回唯一等值段（8 个样本），随后提交。 |
| 150 / 00188 | 末次低于 · 整月 | 2019-12-06 18:00:00 | 10 / 9 | 52,580 / 29,092 | seq 22 返回完整的 2 段，第二段段末即目标。随后又用 6 次调用核对邻近点、全期/后缀统计、非严格阈值和后缀是否仍有满足段。 |
| 154 / 00200 | 首次高于 · 整月 | 2023-12-25 07:00:00 | 1 / 3 | 2,608 / 11,036 | seq 20 的唯一满足段给出首时刻，25 复查阈值前后样本。 |
| 155 / 00202 | 首次高于 · 全年 | 2019-01-01 00:15:00 | 1 / 3 | 2,546 / 10,533 | seq 20 的第一页有 10 段，首段已给出首次满足时刻，25 再查相邻样本。 |
| 157 / 00209 | 末次低于 · 全年 | 2023-10-12 00:00:00 | 1 / 5 | 2,592 / 17,370 | seq 22 返回 91 段且已读完，末段含正确时刻，随后又查邻近样本和从该时刻起的满足段。该年查询上界少覆盖最后 999 毫秒。 |
| 166 / 00224 | 最大值 · 整月 | 2016-09-01 07:45:00 | 1 / 6 | 2,815 / 30,991 | seq 20 得最大值，25、30、35 依次取得日、小时、分钟桶的最大值，40 才由原始行确认样本时刻。 |

SQL 的 5 题一次读到并提交答案，145、149 各用两次。150 的第一次查询按时间倒序返回低于阈值的最后几个样本，seq 15 首行就是目标，之后又用了 9 次。该题 SQL 用了 52,580 tokens，FS 用了 29,092，是唯一 FS token 更低的题。八题合计 SQL 74,982 tokens，FS 150,687；单题中位数分别为 2,763 和 16,086.5。SQL / FS 的单题调用中位数为 1 / 4.5，墙钟时间中位数为 5.9 / 13.9 秒。四个题对并发，耗时仅作描述。

## 接口信号与证据边界

- **极值发生时刻是下一轮最有依据的候选。** 四题第一次取得极值的 FS stats 回执都给出值，没有对应样本时刻。145、146、149 自行组合 stats 和等值 runs 成功；166 走分桶细化和原始行读取，SQL 同题用一次排序取首行。可在开发集对照按需返回极值及其样本时刻、并明确并列策略的方案，主看定位所需调用与 token，另外核对严格命中。此轮只测了既有接口。
- **阈值定位已有可行路径。** 四题首次 runs 均返回包含答案的端点，四题随后均复查。首次定位只需首段；末次定位还要看是否到达最后一页。157 一次返回了 91 段，150 一次返回全部 2 段。可先测只取首个或末个匹配端点能否减少回执长度。155 和 157 的全年上界少 999 毫秒；前者不影响已找到的首次匹配，后者的回执不能单独证明覆盖全年最后一毫秒。两者最终提交均正确。
- **题意也会驱动复核。** 150 的 SQL 和 FS 都在得到按 benchmark 口径正确的时刻后继续查询。两臂都检查了相邻样本，FS 还比较了严格与非严格阈值。这和区分“最后一个低于阈值的样本”与“最后一次从上方穿越阈值”相容，只凭这一对 trace 无法将复核归因于 FS。此轮每题每臂只跑一次，不能据此断言新接口有稳定收益。

## 复核材料

服务器目录为 `/data/zzy/iotdb-fs-exp/results/nlqts-temporal-localization-dev-v1/`。选题、公开题面、调度、配置及 prompt 哈希见 `registration.json`，逐场评分与带事件号的调用索引见 `trace-index.json`。每场原始会话在 `trials/<源序号>/<sql或fs>/dsh-session/`，同级保留 prompt、工具输出和评分。原始 trace 包 `temporal-localization-traces.tar.gz` 已同步至本地工作区 `.tmp/nlqts-temporal-localization-dev-v1/`，SHA-256 为 `ffe8c71c6ff530cc3127443513743f6cfd7c0ac12f3fced61032bce213e64010`。
