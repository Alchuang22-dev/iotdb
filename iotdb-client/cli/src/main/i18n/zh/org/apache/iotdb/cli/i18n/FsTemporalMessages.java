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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.iotdb.cli.i18n;

public final class FsTemporalMessages {
  private FsTemporalMessages() {}
  public static final String EXCEPTION_EXPECTED_GAPS_SESSIONS_EXTREME_WITH_FIELD_SESSIONS_REQUIRES_POSITIVE_GAP_MS_AND_NO_WINDOWS_EXTREME_REQUIRES_MODE_MIN_MAX_BOUNDS_ARE_INCLUSIVE_WINDOWS_EXCLUDE_START_END_AND_OUTPUT_LIMIT_OFFSET_MUST_BE_NONNEGATIVE_BACA632C = "需要 gaps/sessions/extreme 和 --field；sessions 需要正数 --gap-ms，且不接受 windows；extreme 需要 --mode min|max。时间端点均包含，windows 与 start/end 互斥，输出 limit/offset 必须非负。";
  public static final String EXCEPTION_UNKNOWN_OR_UNSUPPORTED_ANALYSIS_FIELD_ARG_SESSIONS_EXTREME_REQUIRE_FINITE_NUMERIC_FIELD_VALUES_B9ADCF22 = "未知或不支持的分析字段：%s；sessions/extreme 需要有限数值 FIELD。";
  public static final String EXCEPTION_ANALYSIS_REQUIRES_STRICTLY_INCREASING_TIMESTAMPS_WITHIN_EACH_ENTITY_655D0DE5 = "分析要求每个实体内的时间戳严格递增。";
  public static final String EXCEPTION_RUNS_REQUIRES_A_NUMERIC_FIELD_A_FINITE_THRESHOLD_AND_AN_OPERATOR_GT_GE_LT_LE_EQ_OR_NE_30F990EF = "runs 需要数值字段、有限阈值及 gt、ge、lt、le、eq 或 ne 比较符。";
  public static final String MESSAGE_READ_CONSECUTIVE_MATCHING_OBSERVATIONS_PER_ENTITY_FA2A0460 = "按实体读取连续满足条件的观测段。";
  public static final String MESSAGE_RETURN_FIRST_TIME_LAST_TIME_AND_SAMPLE_COUNT_FOR_EACH_RUN_FALSE_NULL_OR_NONFINITE_VALUES_BREAK_A_RUN_ELAPSED_TIME_ALONE_DOES_NOT_INCLUSIVE_TIME_BOUNDS_CLIP_RUNS_SORT_BY_FIRST_TIME_BEFORE_PAGINATION_TIME_ASC_DEFAULT_OR_TIME_DESC_REVERSE_INCLUDING_TIES_ENDPOINTS_REMAIN_CHRONOLOGICAL_NEIGHBORS_ARE_THE_SAME_ENTITY_S_IMMEDIATELY_ADJACENT_OBSERVATIONS_BEFORE_THE_CLIPPED_FIRST_SAMPLE_OR_AFTER_THE_CLIPPED_LAST_SAMPLE_EACH_REQUESTED_SIDE_RETURNS_TIME_VALUE_AND_SCOPE_INSIDE_OUTSIDE_OR_MISSING_4BD927A1 = "每段返回 first_time、last_time 和 sample_count。条件为假、NULL 或非有限值均切断连续段。单纯时间间隔不切段。时间上下界均包含，段被裁剪到该范围。分页前按 first_time 排序，可选 time_asc（默认）或 time_desc（含同起点的段一并反转）。段内首末时刻按时间先后表示。 相邻观测属于同一实体，分别紧邻裁剪后段首之前和段末之后。每个请求方向返回时刻、值和范围标记（inside、outside 或 missing）。";
  public static final String EXCEPTION_ROLLING_REQUIRES_POSITIVE_WIDTH_AND_CADENCE_IN_MILLISECONDS_AN_INTEGRAL_SAMPLE_COUNT_A_POSITIVE_STRIDE_AND_A_VALID_METRIC_AND_ORDER_RANKED_TOP_MUST_BE_1_TO_500_E6C115B8 =
      "rolling 要求窗口宽度与采样周期为正毫秒数、样本数为整数、滑动步长为正，并指定有效指标和顺序。排名数量须为 1 至 500。";
  public static final String MESSAGE_READ_COMPLETE_REGULARLY_SAMPLED_WINDOWS_PER_ENTITY_6F0343F3 =
      "按实体读取完整的规则采样窗口。";
  public static final String MESSAGE_ADVANCE_BY_STRIDE_SAMPLES_WITHIN_EACH_CONTIGUOUS_RUN_MISSING_OR_NONFINITE_VALUES_BREAK_WINDOWS_RETURN_OBSERVED_ENDPOINTS_SAMPLE_COUNT_AND_SCORE_RANKED_TIES_USE_EARLIEST_START_9BB82871 =
      "在每段连续数据中按指定样本数滑动。缺失或非有限值会切断窗口。返回实际首末时刻、样本数和指标值，同分优先最早窗口。";
  public static final String MESSAGE_READ_OBSERVED_SAMPLING_INTERVALS_PER_ENTITY_33C736E6 =
      "按实体读取观测到的采样间隔。";
  public static final String MESSAGE_A_REGULAR_CADENCE_REQUIRES_AT_LEAST_THREE_TIMESTAMPS_WITH_EQUAL_ADJACENT_INTERVALS_IN_THE_SELECTED_SCOPE_REPORT_ROW_AND_FINITE_VALUE_COUNTS_ENDPOINTS_AND_INTERVAL_BOUNDS_8FBE68C4 =
      "在选定范围内至少有三个时间戳且相邻间隔一致时返回规则采样周期，同时报告行数、有限值数、首末时刻及间隔范围。";
  public static final String EXCEPTION_RUNS_ORDER_MUST_BE_TIME_ASC_OR_TIME_DESC_6F3EF6D9 = "runs 排序必须为 time_asc 或 time_desc。";
  public static final String EXCEPTION_RUNS_NEIGHBORS_MUST_BE_PREDECESSOR_SUCCESSOR_OR_BOTH_323AD63F = "runs 的 neighbors 必须为 predecessor、successor 或 both。";
}
