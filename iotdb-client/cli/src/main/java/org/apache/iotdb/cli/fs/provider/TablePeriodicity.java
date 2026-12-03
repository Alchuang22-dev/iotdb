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
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

/** Per-entity positive local maxima of the overlap Pearson autocorrelation in sample units. */
final class TablePeriodicity {
  private static final int MAX_LAG = 512;

  private record Peak(int lag, double correlation, double score) {}

  // Also compute the neighbor of the last eligible lag to reject a still-rising shoulder.
  private final double[] ring = new double[MAX_LAG + 2];
  private final double[] meanLeft = new double[ring.length];
  private final double[] meanRight = new double[ring.length];
  private final double[] varianceLeft = new double[ring.length];
  private final double[] varianceRight = new double[ring.length];
  private final double[] covariance = new double[ring.length];
  private long count;
  private long previousTime;
  private long spacing;
  private boolean regular = true;

  private void add(long time, String raw) {
    double value = raw == null ? Double.NaN : Double.parseDouble(raw);
    if (!Double.isFinite(value)) regular = false;
    if (count > 0) {
      long delta = time - previousTime;
      if (count == 1) spacing = delta;
      if (delta <= 0 || delta != spacing) regular = false;
    }
    previousTime = time;
    if (regular) {
      for (int lag = 1; lag <= Math.min(count, MAX_LAG + 1L); lag++) {
        double left = ring[(int) ((count - lag) % ring.length)];
        long pairs = count - lag + 1;
        double dx = left - meanLeft[lag];
        double dy = value - meanRight[lag];
        meanLeft[lag] += dx / pairs;
        meanRight[lag] += dy / pairs;
        varianceLeft[lag] += dx * (left - meanLeft[lag]);
        varianceRight[lag] += dy * (value - meanRight[lag]);
        covariance[lag] += dx * (value - meanRight[lag]);
      }
      ring[(int) (count % ring.length)] = value;
    }
    count++;
  }

  private void append(List<SqlRow> out, List<String> tags, List<String> key) {
    if (!regular || count < 4) return;
    int upper = (int) Math.min(count / 2, MAX_LAG);
    double[] corr = new double[upper + 2];
    for (int lag = 1; lag < corr.length; lag++) {
      double raw = covariance[lag] / Math.sqrt(varianceLeft[lag]) / Math.sqrt(varianceRight[lag]);
      corr[lag] = Double.isFinite(raw) ? Math.max(-1, Math.min(1, raw)) : Double.NaN;
    }
    List<Peak> peaks = new ArrayList<>();
    for (int lag = 2; lag <= upper; lag++) {
      double r = corr[lag];
      if (r > 0
          && r > corr[lag - 1]
          && (r >= corr[lag + 1] || (count - lag == 2 && Double.isNaN(corr[lag + 1])))) {
        peaks.add(new Peak(lag, r, r * ((double) (count - lag) / count)));
      }
    }
    peaks.sort(Comparator.comparingDouble(Peak::score).reversed().thenComparingInt(Peak::lag));
    for (Peak peak : peaks) {
      Map<String, String> values = new LinkedHashMap<>();
      for (int i = 0; i < tags.size(); i++) values.put("tag." + tags.get(i), key.get(i));
      values.put("period_samples", Integer.toString(peak.lag()));
      values.put("correlation", Double.toString(peak.correlation()));
      values.put("score", Double.toString(peak.score()));
      values.put("pair_count", Long.toString(count - peak.lag()));
      values.put("sample_count", Long.toString(count));
      out.add(new SqlRow(values));
    }
  }

  static List<SqlRow> read(
      SqlExecutor executor,
      List<FsColumn> schema,
      ReadOptions scope,
      String input,
      List<String> tags,
      List<String> aliases)
      throws SQLException {
    String ids = String.join(", ", aliases);
    String sql =
        "SELECT CAST(time AS INT64) AS seg_t, seg_v"
            + (ids.isEmpty() ? "" : ", " + ids)
            + " FROM ("
            + input
            + ") ORDER BY "
            + (ids.isEmpty() ? "" : ids + ", ")
            + "time";
    Predicate<SqlRow> keep = FsRowReader.predicate(schema, scope);
    List<SqlRow> out = new ArrayList<>();
    class Scan {
      List<String> key;
      TablePeriodicity series;

      void finish() {
        if (series != null) series.append(out, tags, key);
      }

      boolean accept(SqlRow row) {
        Map<String, String> fields = new LinkedHashMap<>();
        String time = row.get("seg_t");
        fields.put("time", time);
        List<String> next = new ArrayList<>(tags.size());
        for (int i = 0; i < tags.size(); i++) {
          String v = row.get(aliases.get(i));
          next.add(v);
          fields.put(tags.get(i), v);
        }
        if (!keep.test(new SqlRow(fields))) return true;
        if (!next.equals(key)) {
          finish();
          key = next;
          series = new TablePeriodicity();
        }
        series.add(Long.parseLong(time), row.get("seg_v"));
        return true;
      }
    }
    Scan scan = new Scan();
    executor.scan(sql, scan::accept);
    scan.finish();
    return out;
  }
}
