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

# FS 完整重叠窗口的八题配对复测

选用上轮诊断的 8 道 NLQTSBench 开发题。最高均值、最低均值、最大极差和最高样本方差各两题。每题各运行一个全新的旧 FS 和候选 FS 会话，组内平衡运行顺序。两臂保留 `runs`、`bucketMs`、相同 dsh 模型、同一题面与 UTC 端点提交格式。每题最多 48 次工具调用、120 秒，单次生成上限 8,192 token。候选臂只增加 `rolling` 及其通用工具说明。逐条核对了两臂题面与上轮 FS 题面相同，并检查实际请求头和工具返回。另 43 道滑动窗口题及既有封存集未参与。

## 命令与计算语义

```text
rolling /factory/readings.csv --field temperature --width-ms 3600000 --cadence-ms 60000 --stride 1 --metric avg --order desc --top 1 -f csv
```

这个命令在每个实体内读取 60 个连续分钟样本，每次移动一个样本，返回平均值最高的窗口。宽度必须是正整数个采样周期。时间和 TAG 先过滤，NULL、非有限值或采样间断会切断窗口，步长在新段重新计数。输出为实际首时刻、末时刻、样本数和指标值。支持均值、极差和样本方差（分母为 n−1）。默认按时间读取，可按分值升降序取每个实体的前 1 至 500 个窗口，同分保留最早起点。每个实体只扫描一次，极差用单调队列维护。均值和方差以精确十进制累计，在返回时做除法。

在 dsh 的 `iotdb_fs` 中使用 `command="rolling"`，指定 `measurement`、`widthMs`、`cadenceMs`、`metric`，可选 `strideSamples`、`order`、`top` 和分页。仓库运行器使用 `--fs-output-mode rolling`。

## 同轮 dsh 对照

| 指标 | 冻结 FS | 加入 rolling 的 FS |
|---|---:|---:|
| 严格端点通过 | 0/8 | 8/8 |
| 平均区间 IoU | 0.284 | 1.000 |
| 工具调用总数 | 89 | 66 |
| 带 bucketMs 的分桶调用 | 33 | 1 |
| rolling 调用 | 0 | 11 |
| 每题 token 中位数（含缓存） | 56,062.5 | 19,444.0 |
| 每题耗时中位数（秒） | 81.5 | 34.3 |

| 题号 | 指标 | 旧 FS 交付 | 新 FS 交付 | 工具调用（旧 / 新） | 分桶调用（旧 / 新） | rolling 次数 | 返回参考端点的首次调用 seq |
|---:|---|---|---|---:|---:|---:|---:|
| 226 | 最高方差 | 生成触顶 | 通过 | 9 / 7 | 5 / 0 | 1 | 32 |
| 232 | 最大极差 | 生成触顶 | 通过 | 15 / 10 | 7 / 0 | 1 | 29 |
| 241 | 最低均值 | 生成触顶 | 通过 | 9 / 12 | 3 / 0 | 2 | 34 |
| 247 | 最高均值 | 端点不符 | 通过 | 8 / 7 | 2 / 0 | 2 | 30 |
| 249 | 最低均值 | 超时 | 通过 | 16 / 8 | 2 / 0 | 1 | 34 |
| 251 | 最高方差 | 超时 | 通过 | 16 / 7 | 9 / 0 | 1 | 25 |
| 253 | 最大极差 | 端点不符 | 通过 | 7 / 5 | 2 / 0 | 1 | 25 |
| 274 | 最高均值 | 端点不符 | 通过 | 9 / 10 | 3 / 1 | 2 | 32 |

端点实收以原始会话中的工具返回页为准，严格通过还要求 dsh 最终提交相同 UTC 端点。超时和生成触顶均保留在分母。耗时和 token 为每个会话实际记录。

## 保留判断与剩余瓶颈

保留为 FS 开发版本。八个新会话均自行选用滚动窗口，模型均收到含参考端点的结果页并正确交付。分桶调用从 33 次降至 1 次，八题中有六题减少了工具调用，八题均减少了会话 token。旧 FS 有两题超时、三题单次生成触顶；另三题完成了提交。按源 CSV 重算，这三题覆盖的样本数都与窗长相符，但都未达到目标最优值，末时刻也都没有落在采样点上。第 247 题旧 FS 的 IoU 已达 0.990，仍错过了精确端点。

第 274 题旧 FS 提交了从午夜开始的六天；候选在 seq 32 已返回 1 月 29 日 05:17 至 2 月 4 日 05:16 的最优窗口，之后又做了复核。第 232 题有 3,320 个并列最优窗，候选在 seq 29 返回最早的窗口。第 241 题先在 seq 27 把采样周期设为一天，返回空页；seq 34 改为实际的 15 分钟后得到正确端点。第 241 和 274 题的总调用数反而增加。对采样周期的发现和取得端点后的核验，仍有成本。

每题每臂仅一个新会话，结论限于这八道开发题。此次没有重跑 SQL；上轮已验证八题均有强 SQL 可执行的解法。未测量未见题的迁移收益或在其他题型上默认暴露该命令的成本。

## 独立复核与归档

原八份 CSV 的 SHA-256 均与迁移记录一致。在本机隔离 IoTDB 中按原 TAG 区分八条序列，从 dsh 适配器进入真实 CLI 执行。另在服务器八个原题库上直接执行冻结候选 CLI。两处均逐题核对首末样本时刻、样本数和分值，8/8 与上轮独立 CSV 回放一致。分值允许 1e−9 相对误差或 1e−12 绝对误差，时间与样本数要求完全相等。

服务器目录为 `/data/zzy/iotdb-fs-exp/results/nlqts-rolling-window-dev-v1/`。`registration.json` 记录题号、顺序和文件哈希，`trials/<题号>/<baseline|rolling>/` 保存各次 dsh 会话，`comparison.json` 含逐调用实收证据，`native-check.json` 保存八条原生 CLI 查询及返回。
