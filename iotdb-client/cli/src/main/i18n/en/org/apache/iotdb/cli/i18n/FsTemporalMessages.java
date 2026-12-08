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
  public static final String EXCEPTION_EXPECTED_GAPS_SESSIONS_EXTREME_WITH_FIELD_SESSIONS_REQUIRES_POSITIVE_GAP_MS_AND_NO_WINDOWS_EXTREME_REQUIRES_MODE_MIN_MAX_BOUNDS_ARE_INCLUSIVE_WINDOWS_EXCLUDE_START_END_AND_OUTPUT_LIMIT_OFFSET_MUST_BE_NONNEGATIVE_BACA632C = "Expected gaps/sessions/extreme with --field; sessions requires positive --gap-ms and no windows; extreme requires --mode min|max. Bounds are inclusive, windows exclude start/end, and output limit/offset must be nonnegative.";
  public static final String EXCEPTION_UNKNOWN_OR_UNSUPPORTED_ANALYSIS_FIELD_ARG_SESSIONS_EXTREME_REQUIRE_FINITE_NUMERIC_FIELD_VALUES_B9ADCF22 = "Unknown or unsupported analysis field: %s; sessions/extreme require finite numeric FIELD values.";
  public static final String EXCEPTION_ANALYSIS_REQUIRES_STRICTLY_INCREASING_TIMESTAMPS_WITHIN_EACH_ENTITY_655D0DE5 = "Analysis requires strictly increasing timestamps within each entity.";
  public static final String EXCEPTION_RUNS_REQUIRES_A_NUMERIC_FIELD_A_FINITE_THRESHOLD_AND_AN_OPERATOR_GT_GE_LT_LE_EQ_OR_NE_30F990EF = "Runs requires a numeric field, a finite threshold and an operator gt, ge, lt, le, eq or ne.";
  public static final String MESSAGE_READ_CONSECUTIVE_MATCHING_OBSERVATIONS_PER_ENTITY_FA2A0460 = "Read consecutive matching observations per entity.";
  public static final String MESSAGE_RETURN_FIRST_TIME_LAST_TIME_AND_SAMPLE_COUNT_FOR_EACH_RUN_FALSE_NULL_OR_NONFINITE_VALUES_BREAK_A_RUN_ELAPSED_TIME_ALONE_DOES_NOT_INCLUSIVE_TIME_BOUNDS_CLIP_RUNS_SORT_BY_FIRST_TIME_BEFORE_PAGINATION_TIME_ASC_DEFAULT_OR_TIME_DESC_REVERSE_INCLUDING_TIES_ENDPOINTS_REMAIN_CHRONOLOGICAL_NEIGHBORS_ARE_THE_SAME_ENTITY_S_IMMEDIATELY_ADJACENT_OBSERVATIONS_BEFORE_THE_CLIPPED_FIRST_SAMPLE_OR_AFTER_THE_CLIPPED_LAST_SAMPLE_EACH_REQUESTED_SIDE_RETURNS_TIME_VALUE_AND_SCOPE_INSIDE_OUTSIDE_OR_MISSING_4BD927A1 = "Return first_time, last_time and sample_count for each run. False, NULL or nonfinite values break a run. Elapsed time alone does not. Inclusive time bounds clip runs. Sort by first_time before pagination: time_asc (default) or time_desc (reverse, including ties). Endpoints remain chronological. Neighbors are the same entity's immediately adjacent observations before the clipped first sample or after the clipped last sample. Each requested side returns time, value and scope (inside, outside, or missing).";
  public static final String EXCEPTION_ROLLING_REQUIRES_POSITIVE_WIDTH_AND_CADENCE_IN_MILLISECONDS_AN_INTEGRAL_SAMPLE_COUNT_A_POSITIVE_STRIDE_AND_A_VALID_METRIC_AND_ORDER_RANKED_TOP_MUST_BE_1_TO_500_E6C115B8 =
      "Rolling requires positive width and cadence in milliseconds, an integral sample count, a positive stride, and a valid metric and order. Ranked top must be 1 to 500.";
  public static final String MESSAGE_READ_COMPLETE_REGULARLY_SAMPLED_WINDOWS_PER_ENTITY_6F0343F3 =
      "Read complete regularly sampled windows per entity.";
  public static final String MESSAGE_ADVANCE_BY_STRIDE_SAMPLES_WITHIN_EACH_CONTIGUOUS_RUN_MISSING_OR_NONFINITE_VALUES_BREAK_WINDOWS_RETURN_OBSERVED_ENDPOINTS_SAMPLE_COUNT_AND_SCORE_RANKED_TIES_USE_EARLIEST_START_9BB82871 =
      "Advance by stride samples within each contiguous run. Missing or nonfinite values break windows. Return observed endpoints, sample count and score. Ranked ties use earliest start.";
  public static final String MESSAGE_READ_OBSERVED_SAMPLING_INTERVALS_PER_ENTITY_33C736E6 =
      "Read observed sampling intervals per entity.";
  public static final String MESSAGE_A_REGULAR_CADENCE_REQUIRES_AT_LEAST_THREE_TIMESTAMPS_WITH_EQUAL_ADJACENT_INTERVALS_IN_THE_SELECTED_SCOPE_REPORT_ROW_AND_FINITE_VALUE_COUNTS_ENDPOINTS_AND_INTERVAL_BOUNDS_8FBE68C4 =
      "A regular cadence requires at least three timestamps with equal adjacent intervals in the selected scope. Report row and finite value counts, endpoints and interval bounds.";
  public static final String EXCEPTION_RUNS_ORDER_MUST_BE_TIME_ASC_OR_TIME_DESC_6F3EF6D9 = "Runs order must be time_asc or time_desc.";
  public static final String EXCEPTION_RUNS_NEIGHBORS_MUST_BE_PREDECESSOR_SUCCESSOR_OR_BOTH_323AD63F = "Runs neighbors must be predecessor, successor, or both.";
  public static final String EXCEPTION_EXPAND_REQUIRES_ORDERED_CORE_SAMPLE_TIMES_INSIDE_THE_SELECTED_BOUNDS_5EE69B17 = "Expand requires ordered core sample times inside the selected bounds.";
  public static final String MESSAGE_EXTEND_AN_OBSERVED_CORE_ALONG_STRICTLY_MONOTONE_FLANKS_123C5036 = "Extend an observed core along strictly monotone flanks.";
  public static final String MESSAGE_USE_THE_NET_CORE_DIRECTION_OR_INFER_EACH_FLANK_SEPARATELY_FOR_LEVEL_ENDPOINTS_REPORT_ORIGINAL_AND_EXPANDED_BOUNDS_COUNTS_AND_STOP_REASONS_PER_ENTITY_MISSING_CORE_ENDPOINTS_OR_NONFINITE_CORE_SAMPLES_YIELD_NO_ROW_A0F14601 = "Use the net core direction, or infer each flank separately for level endpoints. Report original and expanded bounds, counts and stop reasons per entity. Missing core endpoints or nonfinite core samples yield no row.";
  public static final String MESSAGE_VERIFY_SHAPE_BOUNDARIES_AROUND_AN_OBSERVED_CORE_B12CD972 = "Verify shape boundaries around an observed core.";
  public static final String MESSAGE_INSPECT_UP_TO_512_OBSERVATIONS_PER_FLANK_EXCLUDE_AN_ADDED_ENDPOINT_TIED_TO_EXTERIOR_BACKGROUND_BRIDGE_BRIEF_REVERSALS_ONLY_ON_RECOVERY_WITHIN_LOCAL_VARIATION_REPORT_BOUNDS_STOPPING_EVIDENCE_AND_EXTERIOR_MEDIANS_DB57501D = "Inspect up to 512 observations per flank. Exclude an added endpoint tied to exterior background. Bridge brief reversals only on recovery within local variation. Report bounds, stopping evidence and exterior medians.";
  public static final String EXCEPTION_BOUNDARY_REQUIRES_ORDERED_CORE_SAMPLE_TIMES_INSIDE_THE_SELECTED_BOUNDS_4258FD43 = "Boundary requires ordered core sample times inside the selected bounds.";
  public static final String EXCEPTION_INVALID_SEGMENT_FUNCTION_NUMERIC_FIELD_FORM_OR_PARAMETERS_A03F14AE = "Invalid segment function, numeric field, form or parameters.";
  public static final String MESSAGE_RANK_TABLE_SEGMENTS_BY_ELAPSED_TIME_USING_VARIATION_OR_SESSION_PLATEAU_FORMS_INCLUDE_MONOTONE_FLANKS_4975A102 = "Rank table segments by elapsed time using VARIATION or SESSION. Plateau forms include monotone flanks.";
  public static final String MESSAGE_LAG_RANKS_OBSERVED_ADJACENT_RISES_OR_FALLS_BY_SIGNED_CHANGE_MIN_BY_AND_MAX_BY_LOCATE_AN_OBSERVED_EXTREMUM_PER_ENTITY_F88F5D23 = "LAG ranks observed adjacent rises or falls by signed change. MIN_BY and MAX_BY locate an observed extremum per entity.";
  public static final String MESSAGE_RANK_POSITIVE_AUTOCORRELATION_PEAKS_IN_SAMPLE_UNITS_FOR_REGULARLY_SPACED_FINITE_OBSERVATIONS_E457E225 = "Rank positive autocorrelation peaks in sample units for regularly spaced finite observations.";
  public static final String MESSAGE_MATCH_A_REFERENCE_INTERVAL_TO_REGULAR_WINDOWS_IN_THE_SAME_FIELD_AND_ENTITY_BY_NORMALIZED_SAMPLE_SHAPE_5107F38E = "Match a reference interval to regular windows in the same field and entity by normalized sample shape.";
  public static final String EXCEPTION_FLAT_ENDPOINT_MUST_BE_INCLUDE_OR_EXCLUDE_0AE45BE1 = "--flat-endpoint must be include or exclude.";
  public static final String EXCEPTION_REVERSAL_POLICY_MUST_BE_STOP_OR_BRIDGE_SHORT_A50755A4 = "--reversal-policy must be stop or bridge_short.";
  public static final String MESSAGE_STOP_AT_THE_FIRST_REVERSAL_BY_DEFAULT_BRIDGE_SHORT_EXAMINES_UP_TO_512_SAMPLES_PER_SIDE_AND_REQUIRES_A_NEW_EXTREME_WITHIN_THREE_STEPS_WITH_DEPTH_AT_MOST_THE_MEDIAN_OF_UP_TO_FIVE_RECENT_ABSOLUTE_CHANGES_5A65378A = "Stop at the first reversal by default. bridge_short examines up to 512 samples per side and requires a new extreme within three steps with depth at most the median of up to five recent absolute changes.";
  public static final String MESSAGE_AT_AN_EXTERIOR_TIE_INCLUDE_KEEPS_THE_REACHED_ENDPOINT_BY_DEFAULT_EXCLUDE_DROPS_IT_UNLESS_IT_BELONGS_TO_THE_CORE_2D95ABCC = "At an exterior tie include keeps the reached endpoint by default. exclude drops it unless it belongs to the core.";
}
