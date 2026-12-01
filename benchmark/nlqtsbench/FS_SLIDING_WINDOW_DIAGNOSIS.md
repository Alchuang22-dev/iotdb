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

# NLQTSBench 滑动窗口开发诊断

58 道已迁移 L1 滑动窗口题中，51 道的公开题意与原 gold 一致（最高均值 11、最低均值 13、最大极差 14、最高方差 13），另 7 道的 gold 窗口不完整。此次只从 51 道中按四种指标各取两题，覆盖三种源数据规模。余下 43 道滑动窗口题保留，前轮的 36 道区间发现留出题及 TQTSBench 封存题均未调用。

## 协议与结果

服务器使用已冻结的 dsh、分桶 FS、runs 和 SQL 方言说明。相同公开题目与数据，每臂独立会话，每题 48 次调用、120 秒、单次生成 8,192 token。原运行器只对 Interval Discovery 提示提交区间，会要求 Sliding Window 提交单个数值；本次独立诊断脚本为两臂统一了 UTC 端点对的提交契约。参考 SQL、答案和候选方案仅在评测侧使用。每题每臂一次，结果用于定位工程问题。

| 开发题 | 指标 | 窗长 | 窗内样本 | 完整候选窗 | FS 交付（调用） | SQL 交付（调用） |
|---:|---|---:|---:|---:|---|---|
| 226 | 最高方差 | 47 天 | 4,512 | 30,625 | 生成触顶（12） | 超时（12） |
| 232 | 最大极差 | 43 天 | 4,128 | 12,849 | 端点未匹配（14） | 生成触顶（5） |
| 241 | 最低均值 | 18 天 | 1,728 | 33,409 | 超时（36） | 超时（8） |
| 247 | 最高均值 | 54 天 | 5,184 | 29,857 | 生成触顶（5） | 端点未匹配（6） |
| 249 | 最低均值 | 55 天 | 5,280 | 29,761 | 超时（25） | 生成触顶（2） |
| 251 | 最高方差 | 37 天 | 3,552 | 31,489 | 超时（11） | 模型流中断（5） |
| 253 | 最大极差 | 4 天 | 5,760 | 51,199 | 生成触顶（15） | 超时（10） |
| 274 | 最高均值 | 6 天 | 8,640 | 48,319 | 超时（20） | 超时（11） |

| 每臂 8 题 | 严格通过 | 平均 IoU | 总调用 | 每题 token 中位数（含缓存） |
|---|---:|---:|---:|---:|
| FS | 0/8 | 0.035 | 138 | 86,500.0 |
| SQL | 0/8 | 0.124 | 59 | 62,926.5 |

“生成触顶”按原始 turn/end 的 max-tokens 归因。运行器会将部分此类会话标为 infrastructure_error。全部会话计入分母。FS 有 4 次超时、3 次生成触顶和 1 次提交端点未匹配。SQL 有 4 次超时、2 次生成触顶、1 次提交端点未匹配，第 251 题在第 5 次工具调用后模型服务流中断。8 条 FS trace 都尝试了分桶读取，共 49 次。

## 哪些调用值得替代

**逐样本移动的完整窗口。** 第 274 题（6 天最高均值），FS 会话 seq 43、48、53–62、67–76 将桶宽从一天缩到六小时、五分钟、一分钟，20 次调用后超时。源数据每分钟一个样本，窗口含 8,640 个样本，题目时间范围内有 48,319 个候选起点。准确计算所有午夜起始窗只能选出 1 月 29 日 00:00 起的窗口；逐样本扫描得到同日 05:17 起、2 月 4 日 05:16 止。八题中只有一题的最早最优窗与午夜网格吻合。

**方差所需的统计量。** 第 226 题 FS 的 seq 29、34、41、46、48 成功请求分桶统计，seq 36 因超过 256 个桶被拒绝，最终生成触顶。冻结契约支持 count、sum、avg、min、max、median，这组摘要不能确定方差。例如 [0,1,2,3,4] 与 [0,0.5,2,3.5,4] 的上述统计量相同，样本方差分别为 2.5 和 3.125。原始行可以计算，但 #226 全量 35,136 行，即使每页完整返回 500 行，也需 71 次读取，超过整题预算。

**端点与并列解。** 第 232 题（43 天最大极差），seq 34 和 39 读取日桶与 43 天桶，seq 44、46 又调用 runs。dsh 提交 3 月 28 日 00:00 至 5 月 9 日 23:59:59；末端不是 15 分钟采样点。公开口径使用窗口内首、末样本。独立扫描发现有 3,320 个窗口取得完全相同的最大极差，参考评分选择最早一个。在源 CSV 上按 dsh 提交的两个时刻筛选，实际覆盖 4,128 个样本，极差同样达到最优。此题的严格失分来自末样本端点表达和同分选择。题面没有指定同分顺序。

## 原接口能做到哪里

迁移归档中的原生 IoTDB TABLE SQL 窗口查询在八题均返回准确端点。查询使用排序后的 ROWS 窗口、完整样本计数、指标排名及最早时间破同分。按相同 dsh 适配器重验，六个均值或极差见证直接准入，两条 VAR_SAMP 方差见证被函数白名单拒绝。另在冻结的 SQL 准入规则下实际执行两条等价排名查询，用 avg(value * value) 减去 avg(value) 的平方。在固定完整窗长下，样本方差与总体方差的比值对所有候选窗相同，两题都返回了正确端点。因此八题都有当前 SQL 可执行的解法。该公式仅用于核验这两题。见证包含评测端已核实的采样周期，模型仍要自行定位字段、时间范围和周期。

服务器隔离 CLI 的 windows、reduce 已支持独立指定宽度与步长和 top 排名，但 dsh 当前只能访问固定桶。第 274 题的只读机制检查，用原生 reduce 对三个相邻起点的完整重叠窗口按 avg 排名，首末样本、计数和均值与源 CSV 一致。尝试用 windows 生成该题全范围网格，命中 256 起点上限。八题有 12,849–51,199 个候选窗，即使每批恰好 256 个，完整枚举也需 51–200 批，均超出 48 次预算。现有原生排名支持均值，尚不能直接按极差或方差排序。原生 reduce 当前逐输入行遍历本批窗口，时间网格在查询末端会裁剪窗口，排名前还需完整性约束。

## 工程判断

优先在现有 FS 聚合路径上试验可组合的滚动统计。按实体与字段绑定输入，窗口宽度和滑动步长独立，先校验采样周期和完整性，再复用范围、计数、首末样本及排名契约。均值可维护滚动和与计数，极差可维护滚动最大/最小值，样本方差需数值稳定的二阶统计。计算跨块保留重叠状态，只向模型按需返回窗口统计或按指标排序的有界结果，明确同分顺序。初步以规则采样、完整窗口为契约；缺测、NULL、不规则间隔、跨页和同分另设反例。

先在这八道原开发题用同一 dsh 对照冻结 FS 和候选 FS，检查逐窗探测是否被替代、端点是否完整交付，同时记录严格通过、IoU、调用、token 及耗时。区分 SQL 模型未选窗口写法、适配器拒绝、输出格式和超时。此次只诊断现有接口，候选开发与迁移收益尚未验证。

服务器归档在 `/data/zzy/iotdb-fs-exp/results/nlqts-sliding-window-diagnostic-v1/`。`registration.json` 登记批次与冻结配置，`paired-trace-evidence.json` 逐调用保存会话 seq、调用 ID、实收返回摘录和分页，`witness-final.json` 关联候选数、精确端点、并列解及 SQL 见证，`native-check.json` 保存原生 FS 核验命令与实收结果。
