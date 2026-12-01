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

package org.apache.iotdb.cli.fs.command;

import org.apache.iotdb.cli.i18n.FsTemporalMessages;

import java.util.Arrays;

public final class RollingOptions {
  public final long cadence;
  public final int samples, stride, top;
  public final String metric, order;

  RollingOptions(FilesystemCommand command) {
    try {
      long width = Long.parseLong(command.optionValue("--width-ms", ""));
      cadence = Long.parseLong(command.optionValue("--cadence-ms", ""));
      stride = Integer.parseInt(command.optionValue("--stride", "1"));
      top = Integer.parseInt(command.optionValue("--top", "1"));
      order = command.optionValue("--order", "time");
      metric = command.optionValue("--metric", "");
      if (width <= 0
          || cadence <= 0
          || width % cadence != 0
          || stride <= 0
          || top < 1
          || top > 500
          || !Arrays.asList("time", "asc", "desc").contains(order)
          || ("time".equals(order) && command.hasOption("--top"))
          || !Arrays.asList("avg", "range", "var_samp").contains(metric)) throw invalid();
      samples = Math.toIntExact(width / cadence);
      if (samples == 1 && "var_samp".equals(metric)) throw invalid();
    } catch (ArithmeticException | NumberFormatException e) {
      throw invalid();
    }
  }

  static IllegalArgumentException invalid() {
    return new IllegalArgumentException(
        FsTemporalMessages
            .EXCEPTION_ROLLING_REQUIRES_POSITIVE_WIDTH_AND_CADENCE_IN_MILLISECONDS_AN_INTEGRAL_SAMPLE_COUNT_A_POSITIVE_STRIDE_AND_A_VALID_METRIC_AND_ORDER_RANKED_TOP_MUST_BE_1_TO_500_E6C115B8);
  }
}
