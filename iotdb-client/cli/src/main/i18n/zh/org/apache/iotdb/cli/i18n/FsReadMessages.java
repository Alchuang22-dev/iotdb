/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.iotdb.cli.i18n;

public final class FsReadMessages {
  private FsReadMessages() {}

  public static final String INVALID_SCOPE = "请选择可读表、设备或时间序列，而不是目录 %s";
  public static final String INVALID_DEVICE = "无效的树模型设备路径：%s";
  public static final String TEXT_OPTIONS = "文本输入不支持数据对象选择、过滤或结构化输出格式";
  public static final String EXCEPTION_EXPECTED_1_256_INCLUSIVE_EPOCH_WINDOWS_START_END_SEPARATED_BY_COMMAS_START_MUST_NOT_EXCEED_END_AND_WINDOWS_CANNOT_BE_COMBINED_WITH_START_END_DCB04A3E = "请提供以逗号分隔的 1..256 个闭区间 epoch 窗口 start:end；start 不得大于 end，--windows 不能与 --start/--end 同时使用";
  public static final String EXCEPTION_EXPECTED_A_NUMERIC_FILTER_FIELD_OP_VALUES_WITH_ONE_FINITE_NUMBER_FOR_EQ_NE_LT_LE_GT_OR_GE_OR_1_64_NUMBERS_FOR_IN_BA5E2928 = "数值筛选条件应为 field:op:values。eq、ne、lt、le、gt 或 ge 需要一个有限数值，in 需要 1 至 64 个有限数值。";
  public static final String EXCEPTION_NUMERIC_FILTERING_REQUIRES_A_TREE_DEVICE_AND_A_NUMERIC_MEASUREMENT_ARG_06D8EDB4 = "数值筛选需要树模型设备及其数值测点：%s";
  public static final String EXCEPTION_THE_INTEGRALAVG_BINDING_AND_STATS_NUMERIC_PREDICATES_REQUIRE_TREE_MODE_2FB05E6D = "integralavg 绑定和 stats 数值谓词要求使用 Tree 模式。";
}
