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
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/** Bounded local verification around exact, entity-local observed anchors. */
final class ShapeBoundary {
  private static final int MAX_FLANK = 512;
  private static final int LOCAL = 5;
  private static final int RECOVERY = 3;
  private final ReadOptions.Window core;
  private final ArrayDeque<Sample> before = new ArrayDeque<>();
  private final List<Sample> after = new ArrayList<>();
  private Sample first, last;
  private boolean clippedLeft, clippedRight, broken;
  long count;

  private final boolean includeFlatEndpoint;

  ShapeBoundary(ReadOptions.Window core, boolean includeFlatEndpoint) {
    this.includeFlatEndpoint = includeFlatEndpoint;
    this.core = core;
  }

  void add(long time, String text) {
    if (broken) return;
    if (time > core.getEnd() && after.size() == MAX_FLANK) {
      clippedRight = true;
      return;
    }
    Sample point = new Sample(time, text);
    if (time < core.getStart()) {
      if (before.size() == MAX_FLANK) {
        before.removeFirst();
        clippedLeft = true;
      }
      before.addLast(point);
    } else if (time > core.getEnd()) {
      after.add(point);
    } else {
      if (point.value == null) {
        broken = true;
        return;
      }
      count++;
      if (time == core.getStart()) first = point;
      if (time == core.getEnd()) last = point;
    }
  }

  boolean complete() {
    return !broken && first != null && last != null;
  }

  Flank left() {
    List<Sample> outward = new ArrayList<>(before);
    Collections.reverse(outward);
    return verify(first, outward, first.value.compareTo(last.value), clippedLeft);
  }

  Flank right() {
    return verify(last, after, last.value.compareTo(first.value), clippedRight);
  }

  private static final class Sample {
    final long time;
    final BigDecimal value;

    Sample(long time, String text) {
      this.time = time;
      value =
          text == null || "NaN".equals(text) || "Infinity".equals(text) || "-Infinity".equals(text)
              ? null
              : new BigDecimal(text);
    }
  }

  static final class Flank {
    long time;
    int added, bridges, adverseSteps;
    BigDecimal background, depth = BigDecimal.ZERO;
    String stop;
  }

  private Flank verify(Sample anchor, List<Sample> outside, int direction, boolean clipped) {
    List<Sample> points = new ArrayList<>(outside.size() + 1);
    points.add(anchor);
    points.addAll(outside);
    Flank result = new Flank();
    result.stop = clipped ? "context_limit" : "scope_end";
    int end = 0;
    while (end + 1 < points.size()) {
      BigDecimal value = points.get(end).value, next = points.get(end + 1).value;
      if (next == null) {
        result.stop = "nonfinite";
        break;
      }
      int sign = next.compareTo(value);
      if (sign == 0) {
        if (!includeFlatEndpoint && end > 0) end--;
        result.stop = includeFlatEndpoint ? "flat" : "flat_background";
        break;
      }
      if (direction == 0) direction = sign;
      if (direction == sign) {
        end++;
        continue;
      }

      // Accept a fluctuation only after observing a new directional extreme.
      // Bound its depth by the median recent absolute sample-to-sample change.
      int cursor = end + 1;
      BigDecimal depth = BigDecimal.ZERO;
      while (cursor < points.size()
          && cursor - end <= RECOVERY
          && points.get(cursor).value != null
          && points.get(cursor).value.compareTo(value) * direction <= 0) {
        depth = depth.max(points.get(cursor).value.subtract(value).abs());
        cursor++;
      }
      result.depth = result.depth.max(depth);
      result.adverseSteps = Math.max(result.adverseSteps, cursor - end - 1);
      boolean recovered =
          cursor < points.size()
              && cursor - end <= RECOVERY
              && points.get(cursor).value != null
              && points.get(cursor).value.compareTo(value) * direction > 0;
      if (recovered && end > 0 && depth.compareTo(localScale(points, end)) <= 0) {
        result.bridges++;
        end = cursor;
      } else {
        result.stop =
            clipped && cursor == points.size() && cursor - end <= RECOVERY
                ? "context_limit"
                : "reversal";
        break;
      }
    }
    result.added = end;
    result.time = points.get(end).time;
    List<BigDecimal> exterior = new ArrayList<>();
    for (int j = end + 1;
        j < points.size() && exterior.size() < LOCAL && points.get(j).value != null;
        j++) exterior.add(points.get(j).value);
    result.background = exterior.isEmpty() ? null : median(exterior);
    return result;
  }

  private static BigDecimal localScale(List<Sample> points, int end) {
    List<BigDecimal> changes = new ArrayList<>();
    for (int j = end; j > 0 && changes.size() < LOCAL; j--)
      changes.add(points.get(j).value.subtract(points.get(j - 1).value).abs());
    return median(changes);
  }

  private static BigDecimal median(List<BigDecimal> values) {
    Collections.sort(values);
    int mid = values.size() / 2;
    return values.size() % 2 == 1
        ? values.get(mid)
        : values.get(mid - 1).add(values.get(mid)).divide(BigDecimal.valueOf(2));
  }
}
