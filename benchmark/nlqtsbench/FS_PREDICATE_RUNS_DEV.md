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

# FS 连续段读取的开发集验证

2026-12-01。NLQTSBench 第 142 道开发题的首个分桶请求（`call_00_Zj6X8ONnr7S07ViqMmfi8917`）返回 183 个两日窗口。其中 161 个窗口的最小值和最大值分处判定阈值两侧。旧 FS 会话逐步细分窗口，最终在 120 秒时超时。精确区间需要知道相邻观测的真假顺序。

## 读取契约

`runs` 对指定数值字段按设备或完整 TAG 元组读取相邻观测。支持 `gt/ge/lt/le/eq/ne` 和有限十进制阈值。先按含端点的时间范围和 TAG 选取输入，每段返回首末匹配样本的时间及匹配样本数。条件为假、NULL 或非有限值均切段。两个匹配样本之间单纯的时间跨度不会切段。结果按首时刻升序，单样本段两端相同。分页单位是完整段。下游可以据此计算持续时间、比较样本数或筛选多个段。

```text
runs /factory/readings.csv --field temperature --op gt --threshold 25 --tag-filter site eq north --start 0 --end 86400000 --limit 100 -f csv
```

dsh 通过 `iotdb_fs` 的 `command="runs"` 读取，`measurement` 指定字段，`threshold` 使用十进制字符串。工具按页返回 TAG 身份、`first_time`、`last_time` 和 `sample_count`，后三项以十进制字符串保真。继续分页时传回 `next_offset` 并沿用原过滤条件。本地 NLQTSBench 运行器使用 `--fs-output-mode runs` 启用该能力。

## 六道原开发题的结果

同一 dsh、原 FS 题面、数据、每题 48 次调用和 120 秒预算。服务器候选在已有分桶 FS 上增量暴露 `runs`。每题每臂仅一个会话，新臂晚于两个历史对照。严格通过要求两个端点均与参考一致。SQL 工具保留实验中的语句准入限制。

| 开发题 | 源样本 | 返回段 | SQL / 分桶 FS / 新 FS 严格通过 | 三臂调用数（同序） |
|---|---:|---:|---|---|
| 83 | 35,040 | 30 | 是 / 是 / 是 | 6 / 15 / 4 |
| 110 | 6,240 | 10 | 是 / 是 / 是 | 5 / 10 / 3 |
| 96 | 5,856 | 319 | 超时 / 超时 / 是 | 16 / 16 / 5 |
| 142 | 35,040 | 1,088 | 超时 / 超时 / 是 | 18 / 16 / 3 |
| 99 | 56,958 | 973 | 是 / 是 / 是 | 13 / 16 / 6 |
| 144 | 56,958 | 63 | 是 / 是 / 是 | 13 / 14 / 6 |

按公开题意从源 CSV 独立扫描，六题共 2,483 段的三个返回值逐段相等。另对每题检查了段分页结果和原分桶统计的一致性。dsh 在六题均主动调用了 `runs`。第 142 题用了三次调用，分页依次返回 500、500、88 段，最后一页的 `has_more` 为假，dsh 随后提交了正确端点。新接口对较短的结果也有帮助，第 110 题在两次元数据调用后用一次 `runs` 取得全部 10 段。

| 指标 | SQL | 分桶 FS | 加入 runs 的 FS |
|---|---:|---:|---:|
| 严格通过 | 4/6 | 4/6 | 6/6 |
| 总工具调用 | 71 | 87 | 27 |
| 每题 token 中位数（含缓存） | 96,165 | 117,413.5 | 23,982 |
| 每题耗时中位数 | 82.6 s | 79.0 s | 20.2 s |

保留为 FS 开发候选。相对于分桶 FS，六题全部减少了工具调用和已记录的 token。超时会截断历史会话的用量观察，且三臂分时执行。区间发现以外的负例、默认暴露成本与跨题型迁移尚待验证。该批实验只运行 FS 开发臂，48 道该题池的留出题继续封存。

服务器批次位于 `/data/zzy/iotdb-fs-exp/results/nlqts-interval-paired-dev-20261201/fs-runs-v1-GUNHJB/`。`registration.json` 记录协议，`semantic-check.json` 记录独立逐段校验，`comparison.json` 关联三臂题级结果与候选调用参数，`trials/<序号>/filesystem/` 保存原始会话、调用返回和评分。隔离的 `iotdb-fs-runs` 入口加载 `fs-runs.jar`（SHA-256 `36e65cdc7baf1887b0e7f86c449cf79190708b68ec65b66aa9588bbef60d2978`）。
