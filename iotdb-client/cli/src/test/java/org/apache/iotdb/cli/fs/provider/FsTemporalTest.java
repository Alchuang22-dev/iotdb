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

import org.apache.iotdb.cli.fs.command.FilesystemCommandParser;
import org.apache.iotdb.cli.fs.command.ReadOptions;
import org.apache.iotdb.cli.fs.command.TemporalOptions;
import org.apache.iotdb.cli.fs.command.TemporalOptions.Mode;
import org.apache.iotdb.cli.fs.node.FsColumn;
import org.apache.iotdb.cli.fs.sql.SqlRow;

import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;

public class FsTemporalTest {
  private final List<FsColumn> schema =
      Arrays.asList(new FsColumn("x", "FIELD", "INT64"), new FsColumn("y", "FIELD", "DOUBLE"));

  private ReadOptions read(Long lo, Long hi, String windows) {
    return new ReadOptions(
            "ndjson",
            "",
            "",
            Collections.singletonList("y"),
            -1,
            0,
            lo,
            hi,
            Collections.emptyList(),
            "all")
        .withStatistics("", windows);
  }

  private List<SqlRow> run(List<FsColumn> columns, List<SqlRow> input, TemporalOptions options)
      throws Exception {
    List<SqlRow> out = new ArrayList<>();
    FsTemporal.run(
        "table",
        "db.t",
        columns,
        options,
        sink -> {
          for (SqlRow row : input) if (!sink.visit(row)) break;
        },
        row -> {
          out.add(row);
          return true;
        });
    return out;
  }

  private List<SqlRow> rolling(List<SqlRow> rows, String flags) throws Exception {
    return run(
        Arrays.asList(new FsColumn("site", "TAG", "STRING"), new FsColumn("x", "FIELD", "DOUBLE")),
        rows,
        TemporalOptions.from(
            FilesystemCommandParser.parse(
                "rolling /db/t.csv --field x --width-ms 30 --cadence-ms 10 " + flags)));
  }

  private List<SqlRow> expand(List<SqlRow> rows, String bounds) throws Exception {
    return run(
        Arrays.asList(new FsColumn("site", "TAG", "STRING"), new FsColumn("x", "FIELD", "DOUBLE")),
        rows,
        TemporalOptions.from(
            FilesystemCommandParser.parse("expand /db/t.csv --field x " + bounds)));
  }

  private List<SqlRow> boundary(List<SqlRow> rows, String flags) throws Exception {
    return run(
        Arrays.asList(new FsColumn("site", "TAG", "STRING"), new FsColumn("x", "FIELD", "DOUBLE")),
        rows,
        TemporalOptions.from(
            FilesystemCommandParser.parse("boundary /db/t.csv --field x " + flags)));
  }

  @Test
  public void verifiesEachFlankWithLocalBackgroundAndObservedRecovery() throws Exception {
    List<SqlRow> rows = new ArrayList<>();
    String[] a = {"6", "6", "4", "2", "2", "4", "6", "5.5", "8", "8", "8"};
    String[] b = {"9", "9", "7", "5", "5", "7", "9", "2", "10", "11", "12"};
    for (int t = 0; t < a.length; t++) {
      rows.add(SqlRow.of("time", Integer.toString(t), "site", "a", "x", a[t]));
      rows.add(SqlRow.of("time", Integer.toString(t), "site", "b", "x", b[t]));
    }
    List<SqlRow> result = boundary(rows, "--core-start 3 --core-end 4");
    assertEquals(2, result.size());
    SqlRow one = result.get(0);
    assertEquals("2", one.get("first_time"));
    assertEquals("7", one.get("last_time"));
    assertEquals("6", one.get("sample_count"));
    assertEquals("2", one.get("core_count"));
    assertEquals("flat_background", one.get("left_stop"));
    assertEquals("6", one.get("left_background_median"));
    assertEquals("8", one.get("right_background_median"));
    assertEquals("1", one.get("right_bridges"));
    assertEquals("0.5", one.get("right_adverse_depth"));
    assertEquals("1", one.get("right_adverse_steps"));
    assertEquals("6", result.get(1).get("last_time"));
    assertEquals("0", result.get(1).get("right_bridges"));
    assertEquals("reversal", result.get(1).get("right_stop"));
    assertEquals("7", result.get(1).get("right_adverse_depth"));
  }

  @Test
  public void composesReversalAndFlatEndpointRulesAroundOneCore() throws Exception {
    List<SqlRow> rows = new ArrayList<>();
    String[] values = {"6", "6", "4", "2", "2", "4", "6", "5.5", "8", "8"};
    for (int i = 0; i < values.length; i++) {
      rows.add(SqlRow.of("time", Integer.toString(i), "site", "a", "x", values[i]));
    }
    String core = "--core-start 3 --core-end 4";
    String[][] cases = {
      {"stop", "include", "1", "6", "6"},
      {"stop", "exclude", "2", "6", "5"},
      {"bridge_short", "include", "1", "8", "8"},
      {"bridge_short", "exclude", "2", "7", "6"}
    };
    for (String[] c : cases) {
      SqlRow row =
          expand(rows, core + " --reversal-policy " + c[0] + " --flat-endpoint " + c[1]).get(0);
      assertEquals(c[2], row.get("first_time"));
      assertEquals(c[3], row.get("last_time"));
      assertEquals(c[4], row.get("sample_count"));
    }
    for (String policy : new String[] {"stop", "bridge_short"}) {
      SqlRow row =
          expand(
                  rows,
                  "--core-start 3 --core-end 3 --start 3 --reversal-policy "
                      + policy
                      + " --flat-endpoint exclude")
              .get(0);
      assertEquals("3", row.get("last_time"));
      row =
          expand(
                  rows,
                  "--core-start 2 --core-end 2 --start 2 --end 4 --reversal-policy "
                      + policy
                      + " --flat-endpoint exclude")
              .get(0);
      assertEquals("2", row.get("last_time"));
    }
  }

  @Test
  public void respectsScopeMissingSamplesAndTheFlankBudget() throws Exception {
    List<SqlRow> rows = new ArrayList<>();
    for (int t = 0; t <= 1030; t++)
      rows.add(SqlRow.of("time", Integer.toString(t), "x", Integer.toString(t)));
    SqlRow clipped = boundary(rows, "--core-start 514 --core-end 515").get(0);
    assertEquals("context_limit", clipped.get("left_stop"));
    assertEquals("context_limit", clipped.get("right_stop"));
    assertEquals("1026", clipped.get("sample_count"));
    SqlRow scoped = boundary(rows, "--core-start 514 --core-end 515 --start 512 --end 516").get(0);
    assertEquals("512", scoped.get("first_time"));
    assertEquals("516", scoped.get("last_time"));
    assertEquals("scope_end", scoped.get("right_stop"));
    rows =
        Arrays.asList(
            SqlRow.of("time", "1", "x", "1"), SqlRow.of("time", "2", "x", "NaN"),
            SqlRow.of("time", "3", "x", "2"), SqlRow.of("time", "5", "x", "1"));
    assertEquals(0, boundary(rows, "--core-start 1 --core-end 3").size());
    assertEquals(0, boundary(rows, "--core-start 3 --core-end 4").size());
    SqlRow gap = boundary(rows, "--core-start 3 --core-end 3").get(0);
    assertEquals("nonfinite", gap.get("left_stop"));
    assertNull(gap.get("left_background_median"));
    assertEquals("5", gap.get("last_time"));
  }

  @Test
  public void expandsEqualEndpointsIndependentlyWithinEachEntityAndScope() throws Exception {
    List<SqlRow> input = new ArrayList<>();
    String[] a = {"10", "9", "7", "5", "5", "6", "8", "7"};
    String[] b = {"1", "NaN", "3", "4", "4", "3", "3", "5"};
    for (int t = 0; t < a.length; t++) {
      input.add(SqlRow.of("time", Integer.toString(t), "site", "a", "x", a[t]));
      input.add(SqlRow.of("time", Integer.toString(t), "site", "b", "x", b[t]));
    }
    List<SqlRow> rows = expand(input, "--core-start 3 --core-end 4 --start 1 --end 7");
    assertEquals(2, rows.size());
    SqlRow first = rows.get(0), second = rows.get(1);
    assertEquals("3", first.get("core_start"));
    assertEquals("4", first.get("core_end"));
    assertEquals("2", first.get("core_count"));
    assertEquals("1", first.get("first_time"));
    assertEquals("6", first.get("last_time"));
    assertEquals("6", first.get("sample_count"));
    assertEquals("scope_end", first.get("left_stop"));
    assertEquals("reversal", first.get("right_stop"));
    assertEquals("2", second.get("first_time"));
    assertEquals("5", second.get("last_time"));
    assertEquals("4", second.get("sample_count"));
    assertEquals("nonfinite", second.get("left_stop"));
    assertEquals("flat", second.get("right_stop"));
  }

  @Test
  public void requiresCompleteFiniteCoreAndUsesExactEndpointDirection() throws Exception {
    List<SqlRow> input =
        Arrays.asList(
            SqlRow.of("time", "0", "x", "9007199254740994"),
            SqlRow.of("time", "1", "x", "9007199254740992"),
            SqlRow.of("time", "2", "x", "9007199254740993"),
            SqlRow.of("time", "4", "x", "9007199254740994"),
            SqlRow.of("time", "5", "x", null));
    SqlRow row = expand(input, "--core-start 1 --core-end 2").get(0);
    assertEquals("1", row.get("first_time"));
    assertEquals("4", row.get("last_time"));
    assertEquals("3", row.get("sample_count"));
    assertEquals("reversal", row.get("left_stop"));
    assertEquals("nonfinite", row.get("right_stop"));
    SqlRow singleton = expand(input, "--core-start 2 --core-end 2 --start 2 --end 2").get(0);
    assertEquals("1", singleton.get("sample_count"));
    assertEquals("scope_end", singleton.get("left_stop"));
    assertEquals("scope_end", singleton.get("right_stop"));
    for (String flags :
        Arrays.asList(
            "--core-start 1 --core-end 3",
            "--core-start 3 --core-end 4",
            "--core-start 2 --core-end 5")) assertEquals(0, expand(input, flags).size());
  }

  @Test
  public void cadenceUsesScopedObservedIntervalsAndSeparatesFiniteValues() throws Exception {
    List<FsColumn> columns =
        Arrays.asList(new FsColumn("site", "TAG", "STRING"), new FsColumn("x", "FIELD", "DOUBLE"));
    List<SqlRow> input =
        Arrays.asList(
            SqlRow.of("time", "0", "site", "a", "x", "4"),
            SqlRow.of("time", "0", "site", "b", "x", "1"),
            SqlRow.of("time", "10", "site", "a", "x", null),
            SqlRow.of("time", "10", "site", "b", "x", "1"),
            SqlRow.of("time", "20", "site", "a", "x", "NaN"),
            SqlRow.of("time", "30", "site", "b", "x", "1"),
            SqlRow.of("time", "40", "site", "a", "x", "1"));
    List<SqlRow> rows =
        run(
            columns,
            input,
            TemporalOptions.from(
                FilesystemCommandParser.parse("cadence /db/t.csv --field x --end 30")));
    assertEquals(2, rows.size());
    SqlRow a = rows.get(0), b = rows.get(1);
    assertEquals("3", a.get("sample_count"));
    assertEquals("1", a.get("finite_count"));
    assertEquals("10", a.get("cadence_ms"));
    assertEquals("20", a.get("last_time"));
    assertNull(b.get("cadence_ms"));
    assertEquals("10", b.get("min_delta_ms"));
    assertEquals("20", b.get("max_delta_ms"));
  }

  @Test
  public void twoTimestampsAreInsufficientEvenWhenDeltaIsRepresentableExactly() throws Exception {
    List<SqlRow> rows =
        run(
            schema,
            Arrays.asList(
                SqlRow.of("time", Long.toString(Long.MIN_VALUE), "x", "1"),
                SqlRow.of("time", Long.toString(Long.MAX_VALUE), "x", "2")),
            TemporalOptions.from(FilesystemCommandParser.parse("cadence /db/t.csv --field x")));
    assertEquals("18446744073709551615", rows.get(0).get("min_delta_ms"));
    assertNull(rows.get(0).get("cadence_ms"));
  }

  @Test
  public void rollingSplitsAtMissingSamplesAndRestartsStridePerEntity() throws Exception {
    List<SqlRow> input = new ArrayList<>();
    for (int i = 0; i < 13; i++) {
      if (i != 9)
        input.add(
            SqlRow.of(
                "site",
                "a",
                "time",
                String.valueOf(i * 10),
                "x",
                i == 4 ? null : String.valueOf(i)));
      if (i < 4) input.add(SqlRow.of("site", "b", "time", String.valueOf(i * 10), "x", "1"));
    }
    List<String> actual = new ArrayList<>();
    for (SqlRow row : rolling(input, "--metric avg --stride 2"))
      actual.add(
          String.join(
              "/",
              row.get("tag.site"),
              row.get("first_time"),
              row.get("last_time"),
              row.get("score")));
    assertEquals(Arrays.asList("a/0/20/1", "b/0/20/1", "a/50/70/6", "a/100/120/11"), actual);
  }

  @Test
  public void rollingRanksTiesAndComputesExactVarianceAtLargeOffsets() throws Exception {
    List<SqlRow> input = new ArrayList<>();
    for (int i = 0; i < 6; i++)
      input.add(
          SqlRow.of("time", String.valueOf(i * 10), "x", String.valueOf(9007199254740992L + i)));
    for (String metric : Arrays.asList("range", "var_samp")) {
      List<SqlRow> out = rolling(input, "--metric " + metric + " --order desc --top 2");
      assertEquals(2, out.size());
      assertEquals("0", out.get(0).get("first_time"));
      assertEquals("10", out.get(1).get("first_time"));
      assertEquals("range".equals(metric) ? "2" : "1", out.get(1).get("score"));
      assertEquals("3", out.get(1).get("sample_count"));
    }
  }

  @Test
  public void runsReturnExactBoundariesInStartOrderAcrossEntities() throws Exception {
    List<FsColumn> columns =
        Arrays.asList(new FsColumn("site", "TAG", "STRING"), new FsColumn("x", "FIELD", "INT64"));
    List<SqlRow> rows =
        Arrays.asList(
            SqlRow.of("time", "0", "site", "A", "x", "9007199254740994"),
            SqlRow.of("time", "1", "site", "A", "x", "9007199254740994"),
            SqlRow.of("time", "2", "site", "B", "x", "9007199254740993"),
            SqlRow.of("time", "3", "site", "B", "x", "9007199254740992"),
            SqlRow.of("time", "5", "site", "A", "x", "9007199254740993"),
            SqlRow.of("time", "6", "site", "A", "x", null),
            SqlRow.of("time", "7", "site", "A", "x", "9007199254740994"),
            SqlRow.of("time", "7", "site", "C", "x", "9007199254740994"),
            SqlRow.of("time", "8", "site", "A", "x", "9007199254740994"));
    String command =
        "runs /d/t.csv --field x --op ge --threshold 9007199254740993 --start 1 --end 7";
    List<SqlRow> out =
        run(columns, rows, TemporalOptions.from(FilesystemCommandParser.parse(command)));
    List<String> summaries = new ArrayList<>();
    for (SqlRow row : out)
      summaries.add(
          String.join(
              "/",
              row.get("tag.site"),
              row.get("first_time"),
              row.get("last_time"),
              row.get("sample_count")));
    assertEquals(Arrays.asList("A/1/5/2", "B/2/2/1", "A/7/7/1", "C/7/7/1"), summaries);
    List<SqlRow> asc =
        run(
            columns,
            rows,
            TemporalOptions.from(FilesystemCommandParser.parse(command + " --order time_asc")));
    for (int i = 0; i < out.size(); i++) assertEquals(out.get(i).asMap(), asc.get(i).asMap());

    Collections.reverse(out);
    String desc = command + " --order time_desc";
    assertRunPrefix(columns, rows, desc, out);
    assertRunPrefix(columns, rows, desc + " --limit 1", out.subList(0, 1));
    // The shell applies the offset to the provider's ordered prefix.
    assertRunPrefix(columns, rows, desc + " --limit 1 --offset 1", out.subList(0, 2));
  }

  private void assertRunPrefix(
      List<FsColumn> columns, List<SqlRow> rows, String command, List<SqlRow> expected)
      throws Exception {
    List<SqlRow> actual =
        run(columns, rows, TemporalOptions.from(FilesystemCommandParser.parse(command)));
    assertEquals(expected.size(), actual.size());
    for (int i = 0; i < expected.size(); i++)
      assertEquals(expected.get(i).asMap(), actual.get(i).asMap());
  }

  @Test
  public void runsNeighborsRespectEntityBoundsOrderAndMissingValues() throws Exception {
    List<FsColumn> columns =
        Arrays.asList(new FsColumn("site", "TAG", "STRING"), new FsColumn("x", "FIELD", "INT64"));
    List<SqlRow> rows =
        Arrays.asList(
            SqlRow.of("time", "0", "site", "A", "x", "9"),
            SqlRow.of("time", "1", "site", "B", "x", "3"),
            SqlRow.of("time", "2", "site", "A", "x", "5"),
            SqlRow.of("time", "3", "site", "A", "x", null),
            SqlRow.of("time", "3", "site", "B", "x", "1"),
            SqlRow.of("time", "4", "site", "A", "x", "7"),
            SqlRow.of("time", "6", "site", "A", "x", "8"));
    String base = "runs /db/t.csv --field x --op gt --threshold 0 --start 1 --end 4";
    List<SqlRow> spans =
        run(
            columns,
            rows,
            TemporalOptions.from(
                FilesystemCommandParser.parse(base + " --neighbors both --order time_desc")));
    assertEquals(3, spans.size());
    SqlRow a = spans.get(0);
    assertEquals("4", a.get("first_time"));
    assertEquals("3", a.get("predecessor_time"));
    assertNull(a.get("predecessor_value"));
    assertEquals("inside", a.get("predecessor_scope"));
    assertEquals("6", a.get("successor_time"));
    assertEquals("8", a.get("successor_value"));
    assertEquals("outside", a.get("successor_scope"));
    SqlRow early = spans.get(1);
    assertEquals("2", early.get("first_time"));
    assertEquals("0", early.get("predecessor_time"));
    assertEquals("outside", early.get("predecessor_scope"));
    assertEquals("3", early.get("successor_time"));
    assertEquals("inside", early.get("successor_scope"));
    SqlRow b = spans.get(2);
    assertEquals("B", b.get("tag.site"));
    assertEquals("missing", b.get("predecessor_scope"));
    assertEquals("missing", b.get("successor_scope"));
    assertNull(b.get("successor_time"));
    for (String side : Arrays.asList("predecessor", "successor")) {
      List<SqlRow> single =
          run(
              columns,
              rows,
              TemporalOptions.from(FilesystemCommandParser.parse(base + " --neighbors " + side)));
      assertEquals(3, single.size());
      assertEquals("missing", single.get(0).get(side + "_scope"));
      assertFalse(
          single
              .get(0)
              .asMap()
              .containsKey((side.equals("predecessor") ? "successor" : "predecessor") + "_scope"));
    }
  }

  @Test(expected = IllegalArgumentException.class)
  public void runsRejectsRollingScoreOrder() {
    TemporalOptions.from(
        FilesystemCommandParser.parse(
            "runs /d/t.csv --field y --op gt --threshold 0 --order desc"));
  }

  @Test
  public void runComparisonsUseDecimalBoundariesAndExcludeNonfiniteSamples() {
    String[] operators = {"gt", "ge", "lt", "le", "eq", "ne"};
    String[] expected = {"001", "011", "100", "110", "010", "101"};
    for (int i = 0; i < operators.length; i++) {
      TemporalOptions o =
          TemporalOptions.from(
              FilesystemCommandParser.parse(
                  "runs /d/t.csv --field y --op " + operators[i] + " --threshold -1e-1"));
      StringBuilder actual = new StringBuilder();
      for (String value : Arrays.asList("-0.11", "-0.10", "-0.09"))
        actual.append(o.matches(value) ? '1' : '0');
      assertEquals(expected[i], actual.toString());
      assertFalse(o.matches(null));
      assertFalse(o.matches("NaN"));
      assertFalse(o.matches("Infinity"));
    }
  }

  @Test
  public void gapsCarryRealPredecessorAcrossWindowAndSkipNulls() throws Exception {
    List<SqlRow> out =
        run(
            schema,
            Arrays.asList(
                SqlRow.of("time", "0", "x", "1"),
                SqlRow.of("time", "10", "x", null),
                SqlRow.of("time", "20", "x", "2"),
                SqlRow.of("time", "25", "x", "3")),
            new TemporalOptions(
                Mode.GAPS, read(null, null, "10:20,21:30,10:20,100:200"), "x", "", 0));
    assertEquals(3, out.size());
    assertEquals("0", out.get(0).get("previous_at"));
    assertEquals("20", out.get(0).get("observed_at"));
    assertEquals("20", out.get(0).get("gap_ms"));
    assertEquals("first,last,min,max", out.get(0).get("selected_as"));
    assertEquals("20", out.get(1).get("previous_at"));
    assertEquals("5", out.get(1).get("gap_ms"));
    assertEquals("2", out.get(2).get("window_index"));
  }

  @Test
  public void gapTiesChooseEarliestAndDurationDoesNotOverflow() throws Exception {
    List<SqlRow> out =
        run(
            schema,
            Arrays.asList(
                SqlRow.of("time", Long.toString(Long.MIN_VALUE), "x", "1"),
                SqlRow.of("time", Long.toString(Long.MAX_VALUE), "x", "1")),
            new TemporalOptions(Mode.GAPS, read(null, null, ""), "x", "", 0));
    assertEquals("18446744073709551615", out.get(0).get("gap_ms"));
    out =
        run(
            schema,
            Arrays.asList(
                SqlRow.of("time", "0", "x", "1"),
                SqlRow.of("time", "10", "x", "1"),
                SqlRow.of("time", "20", "x", "1")),
            new TemporalOptions(Mode.GAPS, read(10L, 20L, ""), "x", "", 0));
    assertEquals("first,min,max", out.get(0).get("selected_as"));
    assertEquals("last", out.get(1).get("selected_as"));
  }

  @Test
  public void sessionsSplitStrictlyAboveThresholdWithExactIntegerMean() throws Exception {
    List<SqlRow> input =
        Arrays.asList(
            SqlRow.of("time", "0", "x", "9007199254740992"),
            SqlRow.of("time", "100", "x", "9007199254740993"),
            SqlRow.of("time", "201", "x", "5"),
            SqlRow.of("time", "250", "x", null),
            SqlRow.of("time", "401", "x", "7"));
    List<SqlRow> out =
        run(schema, input, new TemporalOptions(Mode.SESSIONS, read(null, null, ""), "x", "", 100));
    assertEquals(3, out.size());
    assertEquals("9007199254740992.5", out.get(0).get("avg"));
    assertEquals("2", out.get(0).get("count"));
    assertEquals("100", out.get(0).get("session_end"));
    assertEquals("201", out.get(1).get("session_start"));
    out =
        run(schema, input, new TemporalOptions(Mode.SESSIONS, read(100L, 201L, ""), "x", "", 100));
    assertEquals("100", out.get(0).get("session_start"));
    assertEquals("1", out.get(0).get("count"));
    assertEquals(2, out.size());
  }

  @Test
  public void fullScanFindsHiddenGapInsideNonemptyBroadWindow() throws Exception {
    List<SqlRow> input =
        Arrays.asList(
            SqlRow.of("time", "0", "x", "1"),
            SqlRow.of("time", "10", "x", "2"),
            SqlRow.of("time", "1000", "x", "3"),
            SqlRow.of("time", "1010", "x", "4"));
    List<SqlRow> out =
        run(schema, input, new TemporalOptions(Mode.SESSIONS, read(null, null, ""), "x", "", 100));
    assertEquals(2, out.size());
    assertEquals("10", out.get(0).get("session_end"));
    assertEquals("1000", out.get(1).get("session_start"));
  }

  @Test
  public void entitiesIncludingNullTagsNeverPool() throws Exception {
    List<FsColumn> columns = new ArrayList<>(schema);
    columns.add(new FsColumn("device", "TAG", "STRING"));
    List<SqlRow> out =
        run(
            columns,
            Arrays.asList(
                SqlRow.of("time", "0", "x", "1", "device", null),
                SqlRow.of("time", "0", "x", "100", "device", "b"),
                SqlRow.of("time", "10", "x", "3", "device", null),
                SqlRow.of("time", "10", "x", "200", "device", "b")),
            new TemporalOptions(Mode.SESSIONS, read(null, null, ""), "x", "", 100));
    assertEquals(2, out.size());
    assertNull(out.get(0).get("tag.device"));
    assertEquals("2", out.get(0).get("avg"));
    assertEquals("b", out.get(1).get("tag.device"));
    assertEquals("150", out.get(1).get("avg"));
    assertEquals("entity", out.get(1).get("group_scope"));
  }

  @Test
  public void extremePreservesAssociatedNullAndEarliestExactIntegerTie() throws Exception {
    List<SqlRow> input =
        Arrays.asList(
            SqlRow.of("time", "0", "x", null, "y", "4"),
            SqlRow.of("time", "1", "x", "9007199254740992", "y", "5"),
            SqlRow.of("time", "2", "x", "9007199254740993", "y", null),
            SqlRow.of("time", "3", "x", "9007199254740993", "y", "8"));
    List<SqlRow> out =
        run(
            schema,
            input,
            new TemporalOptions(Mode.EXTREME, read(null, null, "0:3,1:1,0:0"), "x", "max", 0));
    assertEquals(2, out.size());
    assertEquals("2", out.get(0).get("observed_at"));
    assertEquals("9007199254740993", out.get(0).get("extreme_value"));
    assertNull(out.get(0).get("value.y"));
    assertEquals("1", out.get(1).get("observed_at"));
  }

  @Test
  public void closedSessionsStreamAndConsumerStopsSource() throws Exception {
    int[] visited = {0}, emitted = {0};
    boolean complete =
        FsTemporal.run(
            "tree",
            "root.db.d",
            schema,
            new TemporalOptions(Mode.SESSIONS, read(null, null, ""), "x", "", 1),
            sink -> {
              for (int i = 0; i < 1000000; i++) {
                visited[0]++;
                if (!sink.visit(SqlRow.of("time", Long.toString(i * 2L), "x", "1"))) break;
              }
            },
            row -> {
              emitted[0]++;
              return false;
            });
    assertFalse(complete);
    assertEquals(2, visited[0]);
    assertEquals(1, emitted[0]);
  }

  @Test
  public void sessionAverageStaysFiniteWhenItsSumOverflows() throws Exception {
    String largest = Double.toString(Double.MAX_VALUE);
    List<SqlRow> out =
        run(
            schema,
            Arrays.asList(
                SqlRow.of("time", "0", "y", largest), SqlRow.of("time", "1", "y", largest)),
            new TemporalOptions(Mode.SESSIONS, read(null, null, ""), "y", "", 10));
    assertEquals(1, out.size());
    assertEquals("2", out.get(0).get("count"));
    assertEquals(Double.MAX_VALUE, Double.parseDouble(out.get(0).get("avg")), 0.0);
  }

  @Test(expected = IllegalArgumentException.class)
  public void nonFiniteNumericValuesFailExplicitly() throws Exception {
    run(
        schema,
        Collections.singletonList(SqlRow.of("time", "0", "x", "1", "y", "NaN")),
        new TemporalOptions(Mode.EXTREME, read(null, null, ""), "y", "max", 0));
  }
}
