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

package org.apache.iotdb.cli.fs.provider;

import org.apache.iotdb.cli.fs.command.RollingOptions;

import java.math.BigDecimal;
import java.math.MathContext;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.PriorityQueue;

/** One entity, one ordered pass. All complete candidates have the same denominator. */
final class RollingWindow {
  private final RollingOptions options;
  private final ArrayDeque<BigDecimal> ring = new ArrayDeque<>(),
      minima = new ArrayDeque<>(),
      maxima = new ArrayDeque<>();
  private final Comparator<SampleResult> bestFirst;
  private final PriorityQueue<SampleResult> ranked;
  private final BigDecimal count, divisor;
  private BigDecimal sum = BigDecimal.ZERO, squares = BigDecimal.ZERO;
  private long previous;
  private int skip;

  RollingWindow(RollingOptions options) {
    this.options = options;
    count = BigDecimal.valueOf(options.samples);
    divisor =
        "var_samp".equals(options.metric)
            ? count.multiply(count.subtract(BigDecimal.ONE))
            : "avg".equals(options.metric) ? count : BigDecimal.ONE;
    Comparator<SampleResult> byScore = Comparator.comparing(r -> r.numerator);
    bestFirst =
        ("desc".equals(options.order) ? byScore.reversed() : byScore)
            .thenComparingLong(r -> r.first);
    ranked = new PriorityQueue<>(bestFirst.reversed());
  }

  SampleResult add(long time, String raw) {
    boolean missing =
        raw == null || "NaN".equals(raw) || "Infinity".equals(raw) || "-Infinity".equals(raw);
    if (!ring.isEmpty()
        && (missing
            || previous > Long.MAX_VALUE - options.cadence
            || time != previous + options.cadence)) {
      ring.clear();
      minima.clear();
      maxima.clear();
      skip = 0;
      sum = BigDecimal.ZERO;
      squares = BigDecimal.ZERO;
    }
    if (missing) return null;
    previous = time;
    BigDecimal value = new BigDecimal(raw);
    boolean range = "range".equals(options.metric), variance = "var_samp".equals(options.metric);
    if (ring.size() == options.samples) {
      BigDecimal expired = ring.removeFirst();
      if (range) {
        if (minima.getFirst() == expired) minima.removeFirst();
        if (maxima.getFirst() == expired) maxima.removeFirst();
      } else {
        sum = sum.subtract(expired);
        if (variance) squares = squares.subtract(expired.multiply(expired));
      }
    }
    ring.addLast(value);
    if (range) {
      while (!minima.isEmpty() && minima.getLast().compareTo(value) > 0) minima.removeLast();
      while (!maxima.isEmpty() && maxima.getLast().compareTo(value) < 0) maxima.removeLast();
      minima.addLast(value);
      maxima.addLast(value);
    } else {
      sum = sum.add(value);
      if (variance) squares = squares.add(value.multiply(value));
    }
    if (ring.size() < options.samples) return null;
    if (skip > 0) {
      skip--;
      return null;
    }
    skip = options.stride - 1;
    BigDecimal numerator =
        range
            ? maxima.getFirst().subtract(minima.getFirst())
            : variance ? count.multiply(squares).subtract(sum.multiply(sum)) : sum;
    SampleResult result =
        new SampleResult(time - (options.samples - 1L) * options.cadence, time, numerator);
    if ("time".equals(options.order)) return result;
    if (ranked.size() < options.top) ranked.add(result);
    else if (bestFirst.compare(result, ranked.element()) < 0) {
      ranked.remove();
      ranked.add(result);
    }
    return null;
  }

  List<SampleResult> ranked() {
    List<SampleResult> results = new ArrayList<>(ranked);
    results.sort(bestFirst);
    return results;
  }

  BigDecimal score(SampleResult result) {
    return result.numerator.divide(divisor, MathContext.DECIMAL128).stripTrailingZeros();
  }

  static final class SampleResult {
    final long first, last;
    final BigDecimal numerator;

    SampleResult(long first, long last, BigDecimal numerator) {
      this.first = first;
      this.last = last;
      this.numerator = numerator;
    }
  }
}
