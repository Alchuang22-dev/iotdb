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

import java.math.BigDecimal;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.function.Predicate;

/** Observed sample anchors. A ranked pair is not an inferred event interval. */
final class TableAnchors {
  private TableAnchors() {}

  private record Anchor(BigDecimal score, long start, long sequence, SqlRow row) {}

  static List<SqlRow> read(
      SqlExecutor executor,
      List<FsColumn> schema,
      ReadOptions scope,
      String input,
      List<String> tags,
      String function,
      String direction)
      throws SQLException {
    List<String> aliases = new ArrayList<>();
    for (int i = 0; i < tags.size(); i++) aliases.add("seg_tag" + i);
    String ids = String.join(", ", aliases);
    String extra = ids.isEmpty() ? "" : ", " + ids;
    boolean pair = function.equals("lag");
    String sql;
    if (pair) {
      String partition = ids.isEmpty() ? "" : "PARTITION BY " + ids + " ";
      sql =
          "SELECT CAST(time AS INT64) AS seg_t, seg_v, LAG(CAST(time AS INT64)) OVER w AS prev_t, LAG(seg_v) OVER w AS prev_v"
              + extra
              + " FROM ("
              + input
              + ") WINDOW w AS ("
              + partition
              + "ORDER BY time) ORDER BY "
              + (ids.isEmpty() ? "" : ids + ", ")
              + "time";
    } else {
      String extreme = function.equals("min_by") ? "MIN" : "MAX";
      sql =
          "SELECT CAST("
              + extreme
              + "_BY(time,seg_v) AS INT64) AS seg_t, "
              + extreme
              + "(seg_v) AS seg_v"
              + extra
              + " FROM ("
              + input
              + ") WHERE seg_v BETWEEN -1.7976931348623157E308 AND 1.7976931348623157E308"
              + (ids.isEmpty() ? "" : " GROUP BY " + ids + " ORDER BY " + ids);
    }
    Predicate<SqlRow> keep = FsRowReader.predicate(schema, scope);
    Comparator<BigDecimal> scores =
        direction.equals("rise") || function.equals("max_by")
            ? Comparator.reverseOrder()
            : Comparator.naturalOrder();
    Comparator<Anchor> order =
        Comparator.comparing(Anchor::score, scores)
            .thenComparingLong(Anchor::start)
            .thenComparingLong(Anchor::sequence);
    PriorityQueue<Anchor> best = new PriorityQueue<>(order.reversed());
    long limit = scope.getLimit(), offset = scope.getOffset();
    long retain = limit < 0 || limit > Long.MAX_VALUE - offset ? Long.MAX_VALUE : offset + limit;
    if (limit == 0) return new ArrayList<>();
    long[] sequence = {0};
    executor.scan(
        sql,
        r -> {
          String end = r.get("seg_t"), start = pair ? r.get("prev_t") : end;
          String last = r.get("seg_v"), first = pair ? r.get("prev_v") : last;
          if (start == null || end == null || !finite(first) || !finite(last)) return true;
          Map<String, String> keys = new LinkedHashMap<>();
          keys.put("time", end);
          Map<String, String> values = new LinkedHashMap<>();
          for (int i = 0; i < tags.size(); i++) {
            String tag = tags.get(i), v = r.get(aliases.get(i));
            keys.put(tag, v);
            values.put("tag." + tag, v);
          }
          if (!keep.test(new SqlRow(keys))) return true;
          BigDecimal score = new BigDecimal(last);
          if (pair) {
            score = score.subtract(new BigDecimal(first));
            if (score.signum() != (direction.equals("rise") ? 1 : -1)) return true;
          }
          values.put("first_time", start);
          values.put("last_time", end);
          values.put("first_value", first);
          values.put("last_value", last);
          if (pair) values.put("signed_change", score.toPlainString());
          Anchor hit = new Anchor(score, Long.parseLong(start), sequence[0]++, new SqlRow(values));
          if (best.size() < retain) best.add(hit);
          else if (order.compare(hit, best.element()) < 0) {
            best.remove();
            best.add(hit);
          }
          return true;
        });
    return best.stream()
        .sorted(order)
        .map(Anchor::row)
        .collect(java.util.stream.Collectors.toList());
  }

  private static boolean finite(String value) {
    return value != null && !"NaN".equals(value) && !value.endsWith("Infinity");
  }
}
