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

# 连续段读取在 NLQTSBench 区间发现留出题上的配对测试

分桶 FS 严格通过 11/12，开放 `runs` 后通过 12/12。第 143 题从生成长度触顶变为严格通过，其余 11 题两臂均通过。严格通过要求提交格式有效且两个 UTC 端点均精确匹配。

## 抽样与实验配置

从原先封存的 48 道区间发现题中抽取 12 道。源文件规模 175,296 行的 43 题抽 10 题，69,680 行的 5 题抽 2 题。按预先固定的 SHA-256 排序抽取，选中的 12 个源 CSV 哈希彼此不同，也均与六道开发题不同。12 题覆盖 12 个通道，其中 7 题给定整年、5 题给定日期范围，均要求最长连续高于阈值的区间。36 道仍封存，TQTSBench 的 16 道封存题不在本次题池内。抽样依据、题号、顺序和代码哈希均先于模型运行写入 split.json。

每题使用两个全新 dsh 会话，跨臂题面逐字相同。两臂运行同一 CLI 和适配器，均提供既有分桶统计，开关 EXP_FS_PREDICATE_RUNS 决定是否额外暴露连续段读取。请求头逐会话核对工具名、参数和命令枚举。同一 deepseek-flash 配置，每题限 120 秒、48 次调用、每次生成 8,192 token。两个题目并行，各题的两臂顺序执行，各规模层内平衡先后次序。参考结果只用于离线评分。

## 配对结果

| 指标 | 分桶 FS | 分桶 FS 加 runs |
|---|---:|---:|
| 严格通过 | 11/12 | 12/12 |
| 平均区间 IoU | 0.917 | 1.000 |
| 超时 | 0 | 0 |
| 总工具调用 | 154 | 46 |
| 每题 token 中位数（含缓存） | 77,019.5 | 9,006 |
| 每题耗时中位数（秒） | 58.8 | 15.0 |

按题配对，12/12 题调用减少，12/12 题已记录 token 减少。仅看两臂均答对的 11 题，总调用也从 145 次降至 41 次，token 中位数从 73,488 降至 8,855。严格通过的配对胜负为 1 胜、0 负，精确双侧 McNemar 检验 p = 1。每题每臂各一次，正确性差异仅来自一对样例。当前证据支持在同类区间发现题上保留 runs 以降低求解成本；严格通过率的稳定增益仍待验证。

| 题号 | 分桶 FS | 加 runs | 调用数（原 → 新） | token（原 → 新） | runs 返回页数 |
|---:|---|---|---:|---:|---:|
| 86 | 通过 | 通过 | 20 → 1 | 80,551 → 7,496 | 1 |
| 87 | 通过 | 通过 | 17 → 1 | 135,332 → 7,166 | 1 |
| 92 | 通过 | 通过 | 19 → 4 | 148,740 → 10,208 | 1 |
| 100 | 通过 | 通过 | 12 → 4 | 73,488 → 10,719 | 1 |
| 101 | 通过 | 通过 | 8 → 4 | 51,944 → 8,605 | 1 |
| 107 | 通过 | 通过 | 10 → 5 | 51,579 → 8,785 | 1 |
| 122 | 通过 | 通过 | 12 → 9 | 150,494 → 88,846 | 2 |
| 127 | 通过 | 通过 | 10 → 4 | 73,263 → 9,157 | 1 |
| 130 | 通过 | 通过 | 12 → 3 | 90,362 → 8,855 | 1 |
| 137 | 通过 | 通过 | 12 → 5 | 53,135 → 11,532 | 1 |
| 138 | 通过 | 通过 | 13 → 1 | 59,248 → 4,921 | 1 |
| 143 | 生成触顶 | 通过 | 9 → 5 | 96,726 → 54,839 | 2 |

## 调用证据

12/12 题实际调用了 runs，12/12 题的会话收到结构化连续段页。12/12 题能在实际送入会话的返回页中找到参考区间的两个端点对应的同一段。后者用于核查交付链路，最终得分仍以 dsh 的实际提交为准。

第 143 题的分桶 FS 共调用 9 次，随后触及单次生成长度上限。运行器将会话记作 infrastructure_error，原始 turn/end 原因为 max-tokens；按预注册规则计作未通过。新 FS 通过，共调用 5 次。下表列出该会话实际收到的 runs 页。

| 调用 ID | 请求 offset | 返回段数 | next_offset |
|---|---:|---:|---:|
| `call_00_1mh0nSqOUtX5XRrFXY386586` | 0 | 500 | 500 |
| `call_00_u8arJgmWq4BQQnEpd6Q13752` | 500 | 131 | 结束 |

服务器归档位于 `/data/zzy/iotdb-fs-exp/results/nlqts-interval-paired-dev-20261201/holdout-runs-test-v1/`。其中 `split.json` 登记测试划分与冻结配置，`paired-summary.json` 汇总配对指标，`paired-evidence.json` 关联调用 ID、分页回执、答案和 token 用量，`trials/<题号>/<bucket 或 runs>/` 保存原始会话及评分。
