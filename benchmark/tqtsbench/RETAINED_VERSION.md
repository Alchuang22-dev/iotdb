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

# Tree FS 当前保留版本（2026-12-11）

本地主工作区的 `fs_tool_runner.py`、`fs-discovery-tools.mjs`、`tool_runner.py`、`discovery-tools.mjs`、`function_catalog.py` 与 `function-catalog.json` 是共享目录与发现提示的实现。Java 原子能力仍位于 TreeFilesystemSchemaProvider。表模型的列压缩不自动迁入 Tree。保留同深度 find 契约，关闭默认 help 目录行与 stats_scope_receipt。

配置必须冻结 `registered-stats` 是否开启、`function_catalog`、`function_names`、SQL `multi_statement`/工具 `multiStatement` 及 native_fs_launcher。函数目录按实例和只读账户的执行校验确定共同子集，不能从 TERN 推定 TQTS 可用性。当前 TERN 子集为 AVG、INTEGRALAVG；TQTS 32867 为 AVG。没有注册或安装额外 UDF。

原 TQTS Easy 强 SQL 的 1..8 条批量调用、共享时限和回执预算已恢复到本地入口；批量目录返回 statements 模板，单句入口返回 sql 模板。SQL 校验边界和方言说明沿用原版。功能名称与语义不按题面改变。

服务器源码路径：`/data/zzy/iotdb-fs-exp/src/iotdb/benchmark/tqtsbench/`。运行版、源码备份和原八题整合回归记录：`/data/zzy/iotdb-fs-exp/results/tqts-retained-mainline-20261211/`。其中 gate 的 protocol/candidate-1/benchmark-1 固定父版本、候选和会话，mainline-manifest.json 记录同步结果。下一轮先读该清单，不从历史 parent-code 自动装配。

本轮为整合回归而非单项收益消融：原开发题 Gas 045/007、CMAPSS 002/014、NDBC 001/002、PVDAQ 003/005。原提示逐字复用；新模型会话；SQL/FS 配对；并发 2；49 道 Easy 测试与原 16 道封存集合取并集禁用。持续记录严格通过、调用、错误、全程含缓存 token 和耗时。质量验收仍用冻结 strict-v2，不能用工具中出现正确结果替代最终表评分。
