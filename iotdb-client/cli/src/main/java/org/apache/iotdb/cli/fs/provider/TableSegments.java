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
import org.apache.iotdb.cli.fs.command.FilesystemCommand;
import org.apache.iotdb.cli.fs.node.FsColumn;
import org.apache.iotdb.cli.fs.sql.SqlExecutor;
import org.apache.iotdb.cli.fs.sql.SqlRow;
import org.apache.iotdb.cli.i18n.FsTemporalMessages;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Predicate;
import java.util.stream.Collectors;

/** Native table window functions with FS-scoped inputs and deterministic duration ranking. */
final class TableSegments {
  private TableSegments() {}

  private record Point(long time, BigDecimal value, String window) {}

  private record Hit(
      long start, long end, long coreStart, long coreEnd, int samples, List<String> tags) {
    BigInteger duration() {
      return BigInteger.valueOf(end).subtract(BigInteger.valueOf(start));
    }

    BigInteger coreDuration() {
      return BigInteger.valueOf(coreEnd).subtract(BigInteger.valueOf(coreStart));
    }
  }

  private static IllegalArgumentException invalid() {
    return new IllegalArgumentException(
        FsTemporalMessages
            .EXCEPTION_INVALID_SEGMENT_FUNCTION_NUMERIC_FIELD_FORM_OR_PARAMETERS_A03F14AE);
  }

  static List<SqlRow> read(
      SqlExecutor executor, String table, List<FsColumn> schema, FilesystemCommand cmd)
      throws SQLException {
    String fn = cmd.optionValue("--function", ""), form = cmd.optionValue("--form", "core");
    String field = cmd.optionValue("--field", "");
    boolean variation = fn.equals("variation");
    int outwardSign =
        switch (form) {
          case "low_plateau" -> 1;
          case "high_plateau" -> -1;
          default -> 0;
        };
    boolean shape = outwardSign != 0 || form.equals("plateau");
    String order = cmd.optionValue("--order", "desc");
    if (cmd.hasOption("--order")
        && (!(variation || fn.equals("session")) || !(order.equals("asc") || order.equals("desc"))))
      throw invalid();
    if (schema.stream()
        .noneMatch(
            c ->
                c.getName().equals(field)
                    && "FIELD".equalsIgnoreCase(c.getCategory())
                    && Arrays.asList("INT32", "INT64", "FLOAT", "DOUBLE")
                        .contains(c.getDataType()))) throw invalid();
    List<String> tags =
        schema.stream()
            .filter(c -> "TAG".equalsIgnoreCase(c.getCategory()))
            .map(FsColumn::getName)
            .collect(Collectors.toList());
    List<String> aliases = new ArrayList<>();
    StringBuilder input =
        new StringBuilder("SELECT time, ")
            .append(TableFilesystemSql.identifier(field))
            .append(" AS seg_v");
    for (int i = 0; i < tags.size(); i++) {
      String alias = "seg_tag" + i;
      aliases.add(alias);
      input
          .append(", ")
          .append(TableFilesystemSql.identifier(tags.get(i)))
          .append(" AS ")
          .append(alias);
    }
    input.append(" FROM ").append(table);
    if (fn.equals("match")) {
      if (!cmd.hasOption("--ref-start")
          || !cmd.hasOption("--ref-end")
          || cmd.getReadOptions().getStart() == null
          || cmd.getReadOptions().getEnd() == null
          || cmd.hasOption("--direction")
          || cmd.hasOption("--gap-ms")
          || cmd.hasOption("--form")
          || cmd.hasOption("--delta")) throw invalid();
      long lo, hi;
      try {
        lo = Long.parseLong(cmd.optionValue("--ref-start", ""));
        hi = Long.parseLong(cmd.optionValue("--ref-end", ""));
      } catch (NumberFormatException ex) {
        throw invalid();
      }
      if (lo > hi || cmd.getReadOptions().getStart() > cmd.getReadOptions().getEnd())
        throw invalid();
      return TableMatch.read(
          executor, schema, cmd.getReadOptions(), input.toString(), tags, aliases, lo, hi);
    }
    if (cmd.hasOption("--ref-start") || cmd.hasOption("--ref-end")) throw invalid();
    input.append(cmd.getReadOptions().timePredicate());
    String ids = String.join(", ", aliases);
    String part = ids.isEmpty() ? "" : " PARTITION BY " + ids;
    if (fn.equals("periodicity")) {
      if (cmd.hasOption("--direction")
          || cmd.hasOption("--gap-ms")
          || cmd.hasOption("--form")
          || cmd.hasOption("--delta")) throw invalid();
      return TablePeriodicity.read(
          executor, schema, cmd.getReadOptions(), input.toString(), tags, aliases);
    }
    if (fn.equals("lag") || fn.equals("min_by") || fn.equals("max_by")) {
      boolean lag = fn.equals("lag");
      String direction = cmd.optionValue("--direction", "");
      if (cmd.hasOption("--gap-ms")
          || cmd.hasOption("--form")
          || cmd.hasOption("--delta")
          || (lag
              ? !("rise".equals(direction) || "fall".equals(direction))
              : cmd.hasOption("--direction"))) throw invalid();
      return TableAnchors.read(
          executor, schema, cmd.getReadOptions(), input.toString(), tags, fn, direction);
    }
    if (cmd.hasOption("--direction")) throw invalid();
    if ((!variation && !fn.equals("session"))
        || (!form.equals("core") && !shape)
        || (!variation && (shape || cmd.hasOption("--delta")))
        || (variation && cmd.hasOption("--gap-ms"))) throw invalid();
    String args;
    try {
      if (variation) {
        double delta = Double.parseDouble(cmd.optionValue("--delta", "0"));
        if (!Double.isFinite(delta) || delta < 0) throw invalid();
        args = ", COL => 'seg_v', DELTA => " + Double.toString(delta) + ", IGNORE_NULL => false";
      } else {
        long gap = Long.parseLong(cmd.optionValue("--gap-ms", ""));
        if (gap <= 0) throw invalid();
        args = ", GAP => " + gap + "ms";
      }
    } catch (NumberFormatException e) {
      throw invalid();
    }
    String sql =
        "SELECT CAST(time AS INT64) AS seg_t, seg_v, "
            + (variation ? "window_index" : "CAST(window_start AS INT64)")
            + " AS seg_w"
            + (ids.isEmpty() ? "" : ", " + ids)
            + " FROM "
            + (variation ? "VARIATION" : "SESSION")
            + "(DATA => ("
            + input
            + ")"
            + part
            + " ORDER BY time"
            + args
            + ") ORDER BY "
            + (ids.isEmpty() ? "" : ids + ", ")
            + "time";
    Predicate<SqlRow> keep = FsRowReader.predicate(schema, cmd.getReadOptions());
    List<Point> points = new ArrayList<>();
    List<String> current = new ArrayList<>();
    List<Hit> hits = new ArrayList<>();
    executor.scan(
        sql,
        row -> {
          Map<String, String> values = new LinkedHashMap<>();
          values.put("time", row.get("seg_t"));
          List<String> key = new ArrayList<>();
          for (int i = 0; i < tags.size(); i++) {
            String v = row.get(aliases.get(i));
            key.add(v);
            values.put(tags.get(i), v);
          }
          if (!keep.test(new SqlRow(values))) return true;
          String raw = row.get("seg_v");
          if (!key.equals(current)
              || raw == null
              || raw.equals("NaN")
              || raw.endsWith("Infinity")) {
            collect(points, current, shape, outwardSign, hits);
            points.clear();
            current.clear();
            current.addAll(key);
          }
          if (raw != null && !raw.equals("NaN") && !raw.endsWith("Infinity"))
            points.add(
                new Point(Long.parseLong(row.get("seg_t")), new BigDecimal(raw), row.get("seg_w")));
          return true;
        });
    collect(points, current, shape, outwardSign, hits);
    Comparator<BigInteger> durationOrder =
        order.equals("asc") ? Comparator.naturalOrder() : Comparator.reverseOrder();
    hits.sort(
        Comparator.comparing(Hit::duration, durationOrder)
            .thenComparing(Hit::coreDuration, Comparator.reverseOrder())
            .thenComparingLong(Hit::start));
    List<SqlRow> rows = new ArrayList<>();
    int i = 0;
    while (i < hits.size()) {
      int j = i + 1;
      while (j < hits.size() && hits.get(j).duration().equals(hits.get(i).duration())) j++;
      for (int n = i; n < j; n++) {
        Hit h = hits.get(n);
        Map<String, String> out = new LinkedHashMap<>();
        for (int k = 0; k < tags.size(); k++) out.put("tag." + tags.get(k), h.tags().get(k));
        out.put("first_time", Long.toString(h.start()));
        out.put("last_time", Long.toString(h.end()));
        out.put("duration_ms", h.duration().toString());
        out.put("duration_ties", Integer.toString(j - i));
        out.put("core_start", Long.toString(h.coreStart()));
        out.put("core_end", Long.toString(h.coreEnd()));
        out.put("sample_count", Integer.toString(h.samples()));
        rows.add(new SqlRow(out));
      }
      i = j;
    }
    return rows;
  }

  private static void collect(
      List<Point> p, List<String> tags, boolean shape, int outwardSign, List<Hit> out) {
    Map<List<Long>, Hit> unique = new LinkedHashMap<>();
    for (int a = 0; a < p.size(); ) {
      int b = a;
      while (b + 1 < p.size() && Objects.equals(p.get(b + 1).window(), p.get(a).window())) b++;
      if (!shape || (b - a >= 2 && (outwardSign == 0 || matchesBackground(p, a, b, outwardSign)))) {
        int l = shape ? flank(p, a, -1, outwardSign) : a,
            r = shape ? flank(p, b, 1, outwardSign) : b;
        Hit h =
            new Hit(
                p.get(l).time(),
                p.get(r).time(),
                p.get(a).time(),
                p.get(b).time(),
                r - l + 1,
                new ArrayList<>(tags));
        unique.merge(
            Arrays.asList(h.start(), h.end()),
            h,
            (x, y) -> x.coreDuration().compareTo(y.coreDuration()) >= 0 ? x : y);
      }
      a = b + 1;
    }
    out.addAll(unique.values());
  }

  private static boolean matchesBackground(List<Point> p, int a, int b, int outwardSign) {
    if (a == 0 || b + 1 == p.size()) return false;
    BigDecimal core = median(p, a, b + 1);
    return median(p, Math.max(0, a - 5), a).compareTo(core) == outwardSign
        && median(p, b + 1, Math.min(p.size(), b + 6)).compareTo(core) == outwardSign;
  }

  private static BigDecimal median(List<Point> p, int a, int end) {
    List<BigDecimal> v =
        p.subList(a, end).stream().map(Point::value).sorted().collect(Collectors.toList());
    int m = v.size() / 2;
    return v.size() % 2 == 1 ? v.get(m) : v.get(m - 1).add(v.get(m)).divide(BigDecimal.valueOf(2));
  }

  private static int flank(List<Point> p, int anchor, int step, int dir) {
    int i = anchor;
    while (i + step >= 0 && i + step < p.size()) {
      int sign = p.get(i + step).value().compareTo(p.get(i).value());
      if (sign == 0) return i == anchor ? i : i - step;
      if (dir != 0 && dir != sign) break;
      dir = sign;
      i += step;
    }
    return i;
  }
}
