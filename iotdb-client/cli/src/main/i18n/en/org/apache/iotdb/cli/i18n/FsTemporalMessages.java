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
  public static final String MESSAGE_RETURN_FIRST_TIME_LAST_TIME_AND_SAMPLE_COUNT_IN_START_TIME_ORDER_FALSE_NULL_OR_NONFINITE_VALUES_BREAK_A_RUN_ELAPSED_TIME_ALONE_DOES_NOT_INCLUSIVE_TIME_BOUNDS_CLIP_RUNS_OFFSET_AND_LIMIT_COUNT_RUNS_164759C4 = "Return first_time, last_time and sample_count in start-time order. False, NULL or nonfinite values break a run. Elapsed time alone does not. Inclusive time bounds clip runs. Offset and limit count runs.";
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
}
