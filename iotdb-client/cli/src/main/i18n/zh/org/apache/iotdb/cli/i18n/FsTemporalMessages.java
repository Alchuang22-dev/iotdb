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
  public static final String EXCEPTION_EXPAND_REQUIRES_ORDERED_CORE_SAMPLE_TIMES_INSIDE_THE_SELECTED_BOUNDS_5EE69B17 = "expand 要求核心样本时刻有序，且位于选定范围内。";
  public static final String MESSAGE_EXTEND_AN_OBSERVED_CORE_ALONG_STRICTLY_MONOTONE_FLANKS_123C5036 = "沿严格单调的两侧扩展已观测的核心区间。";
  public static final String MESSAGE_USE_THE_NET_CORE_DIRECTION_OR_INFER_EACH_FLANK_SEPARATELY_FOR_LEVEL_ENDPOINTS_REPORT_ORIGINAL_AND_EXPANDED_BOUNDS_COUNTS_AND_STOP_REASONS_PER_ENTITY_MISSING_CORE_ENDPOINTS_OR_NONFINITE_CORE_SAMPLES_YIELD_NO_ROW_A0F14601 = "按核心首末值的变化方向扩展。若首末值相等，两侧独立判断方向。逐实体返回原核心和扩展边界、样本数及停止原因。核心端点缺失或核心含非有限值时不返回行。";
  public static final String MESSAGE_VERIFY_SHAPE_BOUNDARIES_AROUND_AN_OBSERVED_CORE_B12CD972 = "核验观测核心两侧的形态边界。";
  public static final String MESSAGE_INSPECT_UP_TO_512_OBSERVATIONS_PER_FLANK_EXCLUDE_AN_ADDED_ENDPOINT_TIED_TO_EXTERIOR_BACKGROUND_BRIDGE_BRIEF_REVERSALS_ONLY_ON_RECOVERY_WITHIN_LOCAL_VARIATION_REPORT_BOUNDS_STOPPING_EVIDENCE_AND_EXTERIOR_MEDIANS_DB57501D = "每侧最多检查 512 个观测点。排除与外部背景等值的扩展端点，只跨越迅速恢复且幅度在局部变化范围内的反向波动。返回边界、停止证据和外侧中位数。";
  public static final String EXCEPTION_BOUNDARY_REQUIRES_ORDERED_CORE_SAMPLE_TIMES_INSIDE_THE_SELECTED_BOUNDS_4258FD43 = "boundary 要求核心样本时刻有序，且位于选定范围内。";
  public static final String EXCEPTION_INVALID_SEGMENT_FUNCTION_NUMERIC_FIELD_FORM_OR_PARAMETERS_A03F14AE = "分段函数、数值字段、区间形式或参数无效。";
  public static final String MESSAGE_RANK_TABLE_SEGMENTS_BY_ELAPSED_TIME_USING_VARIATION_OR_SESSION_PLATEAU_FORMS_INCLUDE_MONOTONE_FLANKS_4975A102 = "使用 VARIATION 或 SESSION 按持续时间排列分段。平台形式包含单调过渡段。";
  public static final String MESSAGE_LAG_RANKS_OBSERVED_ADJACENT_RISES_OR_FALLS_BY_SIGNED_CHANGE_MIN_BY_AND_MAX_BY_LOCATE_AN_OBSERVED_EXTREMUM_PER_ENTITY_F88F5D23 = "LAG 按有符号变化量排列相邻的上升或下降样本对。MIN_BY 和 MAX_BY 返回每个实体的一个观测极值时刻。";
  public static final String MESSAGE_RANK_POSITIVE_AUTOCORRELATION_PEAKS_IN_SAMPLE_UNITS_FOR_REGULARLY_SPACED_FINITE_OBSERVATIONS_E457E225 = "对等间隔有限观测的正自相关峰按得分排序，以采样点数表示周期。";
  public static final String MESSAGE_MATCH_A_REFERENCE_INTERVAL_TO_REGULAR_WINDOWS_IN_THE_SAME_FIELD_AND_ENTITY_BY_NORMALIZED_SAMPLE_SHAPE_5107F38E = "按归一化样本形状，在同一字段和实体中查找与参考区间匹配的等间隔窗口。";
  public static final String EXCEPTION_FLAT_ENDPOINT_MUST_BE_INCLUDE_OR_EXCLUDE_0AE45BE1 = "--flat-endpoint 必须为 include 或 exclude。";
  public static final String EXCEPTION_REVERSAL_POLICY_MUST_BE_STOP_OR_BRIDGE_SHORT_A50755A4 = "--reversal-policy 必须为 stop 或 bridge_short。";
  public static final String MESSAGE_STOP_AT_THE_FIRST_REVERSAL_BY_DEFAULT_BRIDGE_SHORT_EXAMINES_UP_TO_512_SAMPLES_PER_SIDE_AND_REQUIRES_A_NEW_EXTREME_WITHIN_THREE_STEPS_WITH_DEPTH_AT_MOST_THE_MEDIAN_OF_UP_TO_FIVE_RECENT_ABSOLUTE_CHANGES_5A65378A = "默认遇反转即停止。bridge_short 每侧最多检查 512 个样本，须在三步内达到新极值，且回撤深度不超过最近最多五步绝对变化量的中位数。";
  public static final String MESSAGE_AT_AN_EXTERIOR_TIE_INCLUDE_KEEPS_THE_REACHED_ENDPOINT_BY_DEFAULT_EXCLUDE_DROPS_IT_UNLESS_IT_BELONGS_TO_THE_CORE_2D95ABCC = "遇外侧等值时默认 include 保留已达端点。exclude 去掉该端点，但始终保留核心。";
}
