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

import org.apache.iotdb.cli.fs.FsRowReader;
import org.apache.iotdb.cli.fs.command.ReadOptions;
import org.apache.iotdb.cli.fs.node.FsColumn;
import org.apache.iotdb.cli.fs.sql.SqlExecutor;
import org.apache.iotdb.cli.fs.sql.SqlRow;

import java.sql.SQLException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.function.Predicate;

/** Rank complete regular windows against a reference from the same entity and field. */
final class TableMatch {
  private TableMatch() {}

  private record Sample(long time, double value) {}

  private record Reference(double[] shape, double[] means, long cadence) {}

  private record Hit(List<String> key, long first, long last, double distance, long entity) {}

  private static final Comparator<Hit> ORDER =
      Comparator.comparingDouble(Hit::distance)
          .thenComparingLong(Hit::first)
          .thenComparingLong(Hit::entity);

  // Normalize after rescaling and subtracting an origin to avoid square overflow and
  // cancellation for nearly constant series. A flat window has an all-zero shape.
  private static double[] normalize(Iterable<Sample> samples, int size) {
    double[] x = new double[size];
    int n = 0;
    double scale = 0;
    for (Sample s : samples) {
      x[n++] = s.value;
      scale = Math.max(scale, Math.abs(s.value));
    }
    if (scale == 0) return x;
    int exponent = Math.getExponent(scale);
    double origin = Math.scalb(x[0], -exponent), mean = 0;
    for (int i = 0; i < n; i++) {
      x[i] = Math.scalb(x[i], -exponent) - origin;
      mean += (x[i] - mean) / (i + 1);
    }
    double ss = 0;
    for (int i = 0; i < n; i++) {
      x[i] -= mean;
      ss += x[i] * x[i];
    }
    if (ss > 0) {
      double sd = Math.sqrt(ss / n);
      for (int i = 0; i < n; i++) x[i] /= sd;
    }
    return x;
  }

  private static double[] means(double[] x) {
    int blocks = Math.min(4, x.length);
    double[] out = new double[blocks];
    int start = 0;
    for (int b = 0; b < blocks; b++) {
      int len = x.length / blocks + (b < x.length % blocks ? 1 : 0);
      for (int j = start; j < start + len; j++) out[b] += x[j];
      out[b] /= len;
      start += len;
    }
    return out;
  }

  private static Reference reference(List<Sample> samples) {
    if (samples.size() < 2) return null;
    long step = samples.get(1).time - samples.get(0).time;
    if (step <= 0) return null;
    for (int i = 0; i < samples.size(); i++) {
      Sample s = samples.get(i);
      if (!Double.isFinite(s.value) || (i > 0 && s.time - samples.get(i - 1).time != step))
        return null;
    }
    double[] shape = normalize(samples, samples.size());
    return new Reference(shape, means(shape), step);
  }

  private interface Visitor {
    void accept(List<String> key, Sample sample);
  }

  private static void scan(
      SqlExecutor executor,
      List<FsColumn> schema,
      ReadOptions scope,
      String input,
      List<String> tags,
      List<String> aliases,
      Visitor visitor)
      throws SQLException {
    String ids = String.join(", ", aliases);
    String sql =
        "SELECT CAST(time AS INT64) AS seg_t, seg_v"
            + (ids.isEmpty() ? "" : ", " + ids)
            + " FROM ("
            + input
            + scope.timePredicate()
            + ") ORDER BY "
            + (ids.isEmpty() ? "" : ids + ", ")
            + "time";
    Predicate<SqlRow> keep = FsRowReader.predicate(schema, scope);
    executor.scan(
        sql,
        row -> {
          String time = row.get("seg_t");
          List<String> key = new ArrayList<>(tags.size());
          Map<String, String> fields = new LinkedHashMap<>();
          fields.put("time", time);
          for (int i = 0; i < tags.size(); i++) {
            String value = row.get(aliases.get(i));
            fields.put(tags.get(i), value);
            key.add(value);
          }
          if (keep.test(new SqlRow(fields))) {
            String v = row.get("seg_v");
            visitor.accept(
                key,
                new Sample(Long.parseLong(time), v == null ? Double.NaN : Double.parseDouble(v)));
          }
          return true;
        });
  }

  static List<SqlRow> read(
      SqlExecutor executor,
      List<FsColumn> schema,
      ReadOptions scope,
      String input,
      List<String> tags,
      List<String> aliases,
      long refStart,
      long refEnd)
      throws SQLException {
    ReadOptions refScope =
        new ReadOptions(
            scope.getFormat(),
            scope.getDevice(),
            scope.getTable(),
            scope.getColumns(),
            -1,
            0,
            refStart,
            refEnd,
            scope.getTagFilters(),
            scope.getTagMatch());
    Map<List<String>, List<Sample>> data = new HashMap<>();
    scan(
        executor,
        schema,
        refScope,
        input,
        tags,
        aliases,
        (key, s) -> data.computeIfAbsent(key, k -> new ArrayList<>()).add(s));
    Map<List<String>, Reference> refs = new HashMap<>();
    data.forEach(
        (key, samples) -> {
          Reference ref = reference(samples);
          if (ref != null) refs.put(key, ref);
        });
    data.clear();
    if (refs.isEmpty() || scope.getLimit() == 0) return new ArrayList<>();
    long limit = scope.getLimit();
    long keep =
        limit < 0 || scope.getOffset() > Long.MAX_VALUE - limit
            ? Long.MAX_VALUE
            : scope.getOffset() + limit;
    PriorityQueue<Hit> best = new PriorityQueue<>(ORDER.reversed());
    class Search implements Visitor {
      List<String> current;
      long entity;
      final ArrayDeque<Sample> window = new ArrayDeque<>();

      public void accept(List<String> key, Sample s) {
        if (!key.equals(current)) {
          window.clear();
          current = key;
          entity++;
        }
        Reference ref = refs.get(key);
        if (ref == null) return;
        if (!window.isEmpty() && s.time - window.getLast().time != ref.cadence) window.clear();
        if (!Double.isFinite(s.value)) {
          window.clear();
          return;
        }
        window.addLast(s);
        int n = ref.shape.length;
        if (window.size() < n) return;
        double[] x = normalize(window, n);
        double[] coarse = means(x);
        double lower = 0;
        for (int b = 0; b < coarse.length; b++) {
          double d = coarse[b] - ref.means[b];
          lower += d * d * (n / coarse.length + (b < n % coarse.length ? 1 : 0));
        }
        // The weighted block distance is a lower bound on the full squared distance.
        // A small tolerance keeps near ties eligible for exact scoring.
        if (best.size() < keep || Math.sqrt(lower / n) <= best.peek().distance + 1e-12) {
          double sum = 0;
          for (int i = 0; i < n; i++) {
            double d = x[i] - ref.shape[i];
            sum += d * d;
          }
          // Quantize below the displayed precision so affine-equivalent windows tie consistently.
          double distance = Math.round(Math.sqrt(sum / n) * 1e12) / 1e12;
          Hit hit = new Hit(current, window.getFirst().time, s.time, distance, entity);
          if (best.size() < keep) best.add(hit);
          else if (ORDER.compare(hit, best.peek()) < 0) {
            best.remove();
            best.add(hit);
          }
        }
        window.removeFirst();
      }
    }
    scan(executor, schema, scope, input, tags, aliases, new Search());
    List<Hit> hits = new ArrayList<>(best);
    hits.sort(ORDER);
    List<SqlRow> rows = new ArrayList<>();
    for (Hit hit : hits) {
      Map<String, String> cells = new LinkedHashMap<>();
      for (int i = 0; i < tags.size(); i++) cells.put("tag." + tags.get(i), hit.key.get(i));
      cells.put("first_time", Long.toString(hit.first));
      cells.put("last_time", Long.toString(hit.last));
      cells.put("distance", Double.toString(hit.distance));
      rows.add(new SqlRow(cells));
    }
    return rows;
  }
}
