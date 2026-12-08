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

package org.apache.iotdb.cli.fs.provider;

import org.apache.iotdb.cli.fs.command.ReadOptions;

import java.math.BigDecimal;

/** One ordered pass, with one monotone suffix retained before the core starts. */
final class MonotoneExpansion {
  private final ReadOptions.Window core;
  private BigDecimal previous, firstValue;
  private long previousTime, suffixStart, suffixEdges;
  private boolean seen, ended, brokenCore, stopped;
  private int suffixDirection, rightDirection;
  private String suffixStop = "scope_end";

  long left, right, coreCount, sampleCount;
  String leftStop, rightStop = "scope_end";

  private final boolean includeFlatEndpoint;
  private long suffixSecondTime, priorRightTime;

  MonotoneExpansion(ReadOptions.Window core, boolean includeFlatEndpoint) {
    this.includeFlatEndpoint = includeFlatEndpoint;
    this.core = core;
  }

  void add(long time, String text) {
    if (stopped) return;
    BigDecimal value = finite(text);
    if (time <= core.getStart()) {
      updateSuffix(time, value);
      if (time == core.getStart()) firstValue = value;
    }
    if (core.contains(time)) {
      coreCount++;
      if (value == null) brokenCore = true;
      if (time == core.getEnd() && firstValue != null && !brokenCore) {
        ended = true;
        rightDirection = value.compareTo(firstValue);
        boolean includeSuffix = rightDirection == 0 || rightDirection == suffixDirection;
        left = includeSuffix ? suffixStart : core.getStart();
        leftStop = !includeSuffix && suffixEdges > 0 ? "reversal" : suffixStop;
        right = time;
        sampleCount = coreCount + (includeSuffix ? suffixEdges : 0);
        if (!includeFlatEndpoint && "flat".equals(leftStop)) {
          leftStop = "flat_background";
          if (includeSuffix && suffixEdges > 0) {
            left = suffixSecondTime;
            sampleCount--;
          }
        }
      }
    } else if (time > core.getEnd()) {
      if (!ended) {
        stopped = true;
        return;
      }
      int direction = value == null ? 0 : value.compareTo(previous);
      if (direction == 0 || (rightDirection != 0 && direction != rightDirection)) {
        rightStop = value == null ? "nonfinite" : direction == 0 ? "flat" : "reversal";
        if (!includeFlatEndpoint && "flat".equals(rightStop)) {
          rightStop = "flat_background";
          if (right > core.getEnd()) {
            right = priorRightTime;
            sampleCount--;
          }
        }
        stopped = true;
      } else {
        rightDirection = direction;
        priorRightTime = right;
        right = time;
        sampleCount++;
      }
    }
    previousTime = time;
    previous = value;
    seen = true;
  }

  private void updateSuffix(long time, BigDecimal value) {
    int direction = previous == null || value == null ? 0 : value.compareTo(previous);
    if (direction == 0) {
      suffixStart = time;
      suffixEdges = 0;
      suffixStop = !seen ? "scope_end" : previous == null || value == null ? "nonfinite" : "flat";
    } else if (direction == suffixDirection) {
      suffixEdges++;
    } else {
      if (suffixEdges > 0) suffixStop = "reversal";
      suffixStart = previousTime;
      suffixSecondTime = time;
      suffixEdges = 1;
    }
    suffixDirection = direction;
  }

  boolean complete() {
    return ended;
  }

  private static BigDecimal finite(String value) {
    if (value == null
        || "NaN".equals(value)
        || "Infinity".equals(value)
        || "-Infinity".equals(value)) return null;
    return new BigDecimal(value);
  }
}
