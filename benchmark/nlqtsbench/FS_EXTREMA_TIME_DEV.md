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

# 时间点定位开发集的 stats 极值时刻实验

保留 FS 的按需聚合项 `min_at` 和 `max_at`。四道极值开发题各重复三次配对，12 对中 11 对同时减少了调用和全程 token。新版和旧版的严格命中均为 11/12。结论限于极值定位，阈值题的额外检查消耗反而上升。

## 从 trace 到接口

原开发题 145、146、149 先用 stats 得到值，再用等值 runs 找出对应样本。166 曾分日、小时、分钟取最大值，最后读原始行。这些调用在相同测点和范围上重新寻找已知极值的位置。

本轮在原生 FS 的流式聚合器中同时保留极值及取得它的最早样本时刻，并复用现有时间范围、TAG、字段和窗口过滤。比较沿用字段原类型，可处理乱序样本与同值并列。对没有可用极值的分组返回空时刻。原生命令示例为 `stats /db/table.csv -m value --aggregates max,max_at`。dsh 使用同名的 aggregates 数组，返回 UTC epoch 毫秒。首末非空时间仍由原有的 min_time/max_time 表示。只有请求的新列才写入结果。四道原题上，默认输出及只投影 count/min/max 的输出分别与旧版逐字节相同。

## 配对设计

在原八道开发题上冻结上一轮 FS、题面、数据和评分。新旧 FS 共用 deepseek-flash、固定首读 help、48 次调用、120 秒、每次生成上限 8,192 tokens。每次配对的两臂都是新 dsh 会话，交错安排先后。未给出示范调用、参考答案、参考 SQL 或人工标签。仅候选工具的公开契约与 help 列出新增聚合项。

四道极值题各跑三对，四道阈值题作为对照各跑一对，共 32 场。主判据在运行前登记。对每道目标题计算三次配对中新减旧的调用与全程 token 的中位数，至少三道题两项都下降且目标组严格通过总数不降，才保留该能力用于极值开发。四道阈值题只用于观察附加成本。既有 SQL 成绩作背景，本轮未重跑 SQL。未开启时间点留出题或封存测试题。

| 开发题组 | 新旧各自场数 | 严格通过 旧 → 新 | 调用 旧 → 新 | 全程 token 旧 → 新 |
|---|---:|---:|---:|---:|
| 极值发生时刻 | 12 | 11 → 11 | 53 → 32 | 199,219 → 110,602 |
| 首次高于 / 末次低于阈值 | 4 | 4 → 4 | 15 → 19 | 57,287 → 72,429 |

全程 token 包含缓存读取。极值组未缓存输入为 29,102 → 21,287，缓存读为 153,472 → 81,536，输出为 16,645 → 7,779。工具计数包含固定首读；仅计其余调用，极值组为 41 → 20。各臂均无工具报错，官方零容差 hit 与严格命中数一致。

| 源序号 | 操作 | 三对中的调用差中位数 | 三对中的 token 差中位数 | 新版主动调用 / 收到正确时刻 |
|---|---|---:|---:|---:|
| 145 | 全年最大值 | −2 | −8,648 | 3/3 |
| 146 | 全年最小值 | −3 | −9,592 | 3/3 |
| 149 | 整月最小值 | −1 | −4,174 | 3/3 |
| 166 | 整月最大值 | −1 | −3,663 | 3/3 |

## 实际替代与例外

- 145 的三次新版会话都是 help → stats → 正确提交。首轮 seq 20 同时返回最大值和取值时刻，替代了此前的等值段定位。166 有两次也只用了这两次调用。
- 146 第一对两臂均提交了 2019-08-28 00:00:00。新版的 stats 在 seq 20、旧版的 runs 在 seq 25 都已返回 1566979200000，即 2019-08-28 08:00:00 UTC。该例的错误发生在工具返回正确毫秒之后。
- 149 第一对的新版在 seq 25 已得到正确 min_at，又发出两次 runs 和一次 cat。该对多用一次调用、7,277 tokens，是极值组唯一同时回升的题对。
- 四道阈值题有三题主动请求了极值时刻。155、157 都在 runs 返回后用 stats 追加核验。四个对照各只重复一次，观察到的 token 合计增加 26.4%。固定 help 回执增加 94 个 UTF-8 字节，逐请求序列化后的工具定义增加 96 字节。这里的字节差不能直接换算为全程 token 增量，也无法单独解释新增的模型步数。

服务器归档在 `/data/zzy/iotdb-fs-exp/results/nlqts-temporal-localization-dev-v1/stats-at-v1/`。预登记和配置哈希见 `registration.json`；原生语义核验见 `native-check.json`；逐会话的工具参数、回执序号、采用情况、各项用量与原始日志哈希见 `audit.json`。每场原始会话在 `trials/<重复>/<源序号>/<old或new>/dsh-session/`。已复核本地 32 个原始日志的哈希。同步包 `paired-traces.tar.gz` 的 SHA-256 为 `3db14d29398dc0544ba80d1f3793c3a4ec5e0e7f7d76bab1988934c1d39804b0`。
