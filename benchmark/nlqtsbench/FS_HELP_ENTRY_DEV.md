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

# FS 会话固定首读 help 的配对复测

受控 dsh FS 会话默认先执行一次 `iotdb_fs(command="help")`。运行器发出调用，FS 按通常路径执行并返回现有帮助，模型看到回执后自主选择下一步。NLQTSBench 运行器可用 `--fs-session-entry free` 重现自由入口。原始 trace 中以 `fs_entry_` 开头的调用 ID 标识运行器首步。该步计入工具预算和墙钟，模型请求与模型 usage 仅统计实际模型交互。

## 实验口径

沿用加入 cadence 后的冻结 FS 和原八道 Sliding Window 开发题。每题三组成对的新会话，每组轮换两臂的先后，四个题对可并行。共 48 场，均使用 deepseek-flash、48 次工具调用和 120 秒会话预算。同题的公开题面、模型工具定义、帮助回执和后端程序在两臂间一致。43 道滑动窗口留出题和既有 16 道封存题均未参与。

预登记主指标为收到首个工具回执之后，到收到目标实体两个正确窗口端点之前，各实际模型步的 reasoning 流时长之和。每个 reasoning 块取客户端收到首末非空片段的时间差。该指标衡量可观测的输出时间，服务端内部计算时间不可见。自由组若在首步同时请求了其他工具，保留该批全部结果。另从会话起点计入首步规划、回执和等待，核查首次正确结果与最终交付成本。未命中按 120 秒计入命中墙钟，命中前推理仅在两臂都命中的题对上计算。

各臂列给出会话中位数。配对差先在同题同次中计算固定减自由，再依次取题内三次和题间中位数。负值表示固定组较低。

| 指标 | 自由入口 | 固定 help | 配对差 |
|---|---:|---:|---:|
| 首个回执后至命中的 reasoning 流时长（秒） | 4.65 | 3.25 | -1.50 |
| 首个回执后至命中的 reasoning token | 647.5 | 452.5 | -215.0 |
| 含首步规划的命中前 reasoning 流时长（秒） | 5.47 | 3.25 | -2.46 |
| 会话开始至命中的墙钟（秒） | 12.80 | 9.29 | -3.69 |
| 进程启动至退出的墙钟（秒） | 39.58 | 45.11 | -2.23 |
| 全程 reasoning 流时长（秒） | 27.97 | 31.18 | -6.23 |
| 全程 token（含缓存） | 24,579.5 | 34,876.0 | 1,214.0 |
| 全程工具调用 | 8.5 | 9.5 | 0.5 |
| 收到目标窗口端点 | 24/24 | 24/24 | — |
| 最终严格通过 | 23/24 | 24/24 | — |

## 逐题结果

正负号均按固定减自由计算。严格通过计数为每题各三场。

| 开发题 | 回执后 reasoning 配对差（秒） | 首次命中墙钟配对差（秒） | 严格通过（自由 / 固定） |
|---:|---:|---:|---:|
| 226 | -1.25 | -3.59 | 3 / 3 |
| 232 | -1.32 | -2.61 | 3 / 3 |
| 241 | -2.64 | -4.82 | 3 / 3 |
| 247 | +1.24 | +1.21 | 3 / 3 |
| 249 | -2.14 | -4.76 | 3 / 3 |
| 251 | -1.69 | -5.91 | 3 / 3 |
| 253 | -0.10 | -3.78 | 3 / 3 |
| 274 | -2.85 | -1.69 | 2 / 3 |

## 判定与复核

自由组有 23/24 场把 help 放在首位，其中 7 场首步仅调 help。固定组 24/24 场的首步均只有真实 help，首次模型决策位于回执之后。主指标在 7/8 题下降。本批结果满足预登记的推理收益、严格交付、命中率和首次命中墙钟门槛。

固定首读组更早获得可用结果，全程 token 的逐题配对差为 +1,214，5/8 题增加。全程墙钟仅 5/8 题下降。自由组第 274 题第三次运行已读到正确端点，最终提交把末时刻从 05:16 写成 05:17，严格评分失分。第 247 题是首读后推理时间增加的反例。结论适用于这八道开发题和当前冻结的帮助文本。

服务器正式归档位于 `/data/zzy/iotdb-fs-exp/results/nlqts-rolling-window-dev-v1/help-entry-dev-v2/`。其中 `registration.json` 给出预登记与哈希，`study.py`、`audit.py` 记录调度与计量，`analysis.json` 保存会话级结果，`trials/` 保留原始 dsh trace。早期兼容性调试保存在同级 `help-entry-dev-v1/`。DeepSeek 要求思考模式的工具历史携带 reasoning 字段，正式版固定首步使用单个空格满足序列化协议。烟测单列，正式统计仅含预登记的 48 场。
