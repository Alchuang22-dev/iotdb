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

  public static final String INVALID_SCOPE =
      "Select a readable table, device or timeseries instead of directory %s";
  public static final String INVALID_DEVICE = "Invalid tree device path: %s";
  public static final String TEXT_OPTIONS =
      "Text inputs do not support data selectors, filters or structured output formats";
  public static final String EXCEPTION_EXPECTED_1_256_INCLUSIVE_EPOCH_WINDOWS_START_END_SEPARATED_BY_COMMAS_START_MUST_NOT_EXCEED_END_AND_WINDOWS_CANNOT_BE_COMBINED_WITH_START_END_DCB04A3E = "Expected 1..256 inclusive epoch windows start:end separated by commas; start must not exceed end and --windows cannot be combined with --start/--end";
  public static final String EXCEPTION_EXPECTED_A_NUMERIC_FILTER_FIELD_OP_VALUES_WITH_ONE_FINITE_NUMBER_FOR_EQ_NE_LT_LE_GT_OR_GE_OR_1_64_NUMBERS_FOR_IN_BA5E2928 = "Expected a numeric filter field:op:values with one finite number for eq, ne, lt, le, gt or ge, or 1..64 numbers for in.";
  public static final String EXCEPTION_NUMERIC_FILTERING_REQUIRES_A_TREE_DEVICE_AND_A_NUMERIC_MEASUREMENT_ARG_06D8EDB4 = "Numeric filtering requires a Tree device and a numeric measurement: %s";
  public static final String EXCEPTION_THE_INTEGRALAVG_BINDING_AND_STATS_NUMERIC_PREDICATES_REQUIRE_TREE_MODE_2FB05E6D = "The integralavg binding and stats numeric predicates require Tree mode.";
}
