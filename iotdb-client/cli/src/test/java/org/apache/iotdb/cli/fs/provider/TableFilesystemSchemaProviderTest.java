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
import org.apache.iotdb.cli.fs.node.FsColumn;
import org.apache.iotdb.cli.fs.node.FsNode;
import org.apache.iotdb.cli.fs.node.FsNodeType;
import org.apache.iotdb.cli.fs.path.FsPath;
import org.apache.iotdb.cli.fs.sql.SqlExecutor;
import org.apache.iotdb.cli.fs.sql.SqlRow;

import org.junit.Before;
import org.junit.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

import java.sql.SQLException;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyZeroInteractions;
import static org.mockito.Mockito.when;

public class TableFilesystemSchemaProviderTest {

  @Mock private SqlExecutor executor;

  private TableFilesystemSchemaProvider provider;

  @Before
  public void setUp() throws Exception {
    MockitoAnnotations.initMocks(this);
    org.mockito.Mockito.doAnswer(
            invocation -> {
              org.apache.iotdb.cli.fs.sql.SqlExecutor.RowVisitor visitor =
                  invocation.getArgument(1);
              for (SqlRow row : executor.query(invocation.getArgument(0)))
                if (!visitor.visit(row)) break;
              return null;
            })
        .when(executor)
        .scan(org.mockito.ArgumentMatchers.anyString(), org.mockito.ArgumentMatchers.any());
    provider = new TableFilesystemSchemaProvider(executor);
  }

  @Test
  public void rawCatConjoinsNumericLeavesBeforeProjectionAndPaging() throws SQLException {
    mockTableExists("db1", "table1");
    when(executor.query("DESC db1.table1 DETAILS"))
        .thenReturn(
            SqlRow.list(
                SqlRow.of("ColumnName", "x", "DataType", "DOUBLE", "Category", "FIELD"),
                SqlRow.of("ColumnName", "y", "DataType", "INT32", "Category", "FIELD")));
    String sql =
        "SELECT * FROM db1.table1 WHERE time >= 7 AND (\"x\" = 3 OR \"x\" = 4) AND (\"y\" < 9) ORDER BY time ASC";
    when(executor.query(sql))
        .thenReturn(
            SqlRow.list(
                SqlRow.of("time", "7", "x", "3", "y", "8"),
                SqlRow.of("time", "8", "x", "4", "y", "6")));
    List<String> found = new java.util.ArrayList<>();
    new org.apache.iotdb.cli.fs.FsRowReader(provider)
        .scan(
            FsPath.absolute("/db1/table1.csv"),
            FilesystemCommandParser.parse(
                    "cat -m y --start 7 --numeric x:in:3,4@y:lt:9 --offset 1 -n 1 /db1/table1.csv")
                .getReadOptions(),
            false,
            row -> found.add(row.get("y")));
    assertEquals(List.of("6"), found);
    verify(executor).query(sql);
  }

  @Test
  public void adjacentChangeRanksSignedFinitePairsWithoutLosingIntegerPrecision() throws Exception {
    String command = "segments /db/t.csv --function lag --field v --direction ";
    List<FsColumn> schema = List.of(new FsColumn("v", "FIELD", "INT64"));
    List<SqlRow> input =
        List.of(
            SqlRow.of("seg_t", "1", "seg_v", "0"),
            SqlRow.of("prev_t", "1", "prev_v", "0", "seg_t", "2", "seg_v", "0"),
            SqlRow.of("prev_t", "2", "prev_v", "0", "seg_t", "3", "seg_v", "NaN"),
            SqlRow.of("prev_t", "3", "prev_v", "NaN", "seg_t", "4", "seg_v", "0"),
            SqlRow.of("prev_t", "4", "prev_v", "1", "seg_t", "5", "seg_v", "-1"),
            SqlRow.of("prev_t", "5", "prev_v", "0", "seg_t", "6", "seg_v", "9007199254740992"),
            SqlRow.of("prev_t", "6", "prev_v", "0", "seg_t", "7", "seg_v", "9007199254740993"),
            SqlRow.of("prev_t", "7", "prev_v", "0", "seg_t", "8", "seg_v", "9007199254740993"));
    when(executor.query(org.mockito.ArgumentMatchers.anyString())).thenReturn(input);
    List<SqlRow> rises =
        TableSegments.read(
            executor, "db.t", schema, FilesystemCommandParser.parse(command + "rise -n 2"));
    assertEquals(2, rises.size());
    assertEquals("6", rises.get(0).get("first_time"));
    assertEquals("7", rises.get(1).get("first_time"));
    assertEquals("9007199254740993", rises.get(0).get("signed_change"));
    List<SqlRow> falls =
        TableSegments.read(
            executor, "db.t", schema, FilesystemCommandParser.parse(command + "fall"));
    assertEquals(1, falls.size());
    assertEquals("-2", falls.get(0).get("signed_change"));
  }

  @Test
  public void referenceMatchKeepsChronologicalTiesAndRejectsIncompleteWindows() throws Exception {
    List<SqlRow> reference =
        List.of(SqlRow.of("seg_t", "0", "seg_v", "1"), SqlRow.of("seg_t", "1", "seg_v", "2"));
    List<SqlRow> search =
        List.of(
            SqlRow.of("seg_t", "5", "seg_v", "10"),
            SqlRow.of("seg_t", "6", "seg_v", "20"),
            SqlRow.of("seg_t", "7", "seg_v", "20"),
            SqlRow.of("seg_t", "8", "seg_v", null),
            SqlRow.of("seg_t", "9", "seg_v", "1"),
            SqlRow.of("seg_t", "11", "seg_v", "3"),
            SqlRow.of("seg_t", "12", "seg_v", "4"));
    when(executor.query(org.mockito.ArgumentMatchers.anyString()))
        .thenReturn(reference)
        .thenReturn(search);
    List<SqlRow> hits =
        TableSegments.read(
            executor,
            "db.t",
            List.of(new FsColumn("v", "FIELD", "DOUBLE")),
            FilesystemCommandParser.parse(
                "segments /db/t.csv --function match --field v --ref-start 0 --ref-end 1 --start 5 --end 12"));
    assertEquals(3, hits.size());
    assertEquals("5", hits.get(0).get("first_time"));
    assertEquals("12", hits.get(1).get("last_time"));
    assertEquals("0.0", hits.get(1).get("distance"));
    assertEquals("6", hits.get(2).get("first_time"));
    assertEquals("1.0", hits.get(2).get("distance"));
  }

  @Test
  public void matchLimitControlsRankedPrefixWithoutAFiveRowCutoff() throws Exception {
    List<SqlRow> samples = new java.util.ArrayList<>();
    for (int i = 0; i <= 12; i++) {
      samples.add(SqlRow.of("seg_t", Integer.toString(i), "seg_v", Integer.toString(i)));
    }
    List<SqlRow> reference = samples.subList(0, 2);
    when(executor.query(org.mockito.ArgumentMatchers.anyString()))
        .thenReturn(reference, samples, reference, samples, reference, samples);
    String query =
        "segments /db/t.csv --function match --field v --ref-start 0 --ref-end 1 --start 0 --end 12";
    List<FsColumn> schema = List.of(new FsColumn("v", "FIELD", "DOUBLE"));
    List<SqlRow> all =
        TableSegments.read(executor, "db.t", schema, FilesystemCommandParser.parse(query));
    assertEquals(12, all.size());
    assertEquals("11", all.get(11).get("first_time"));
    for (String paging : List.of(" -n 7", " -n 2 --offset 5")) {
      List<SqlRow> retained =
          TableSegments.read(
              executor, "db.t", schema, FilesystemCommandParser.parse(query + paging));
      // The provider retains offset + limit; the shell slices that prefix for display.
      assertEquals(7, retained.size());
      for (int i = 0; i < retained.size(); i++) {
        assertEquals(all.get(i).get("first_time"), retained.get(i).get("first_time"));
      }
    }
  }

  @Test
  public void periodCandidatesRespectEntityCadenceAndRankTheFundamental() throws Exception {
    List<SqlRow> input = new java.util.ArrayList<>();
    for (String tag : List.of("a", "b", "flat", "gap", "missing")) {
      for (int i = 0; i < 24; i++) {
        double value = tag.equals("b") ? i % 2 : i % 4;
        long time = (tag.equals("gap") && i >= 8 ? i + 1 : i) * 10L;
        input.add(
            SqlRow.of(
                "seg_tag0",
                tag,
                "seg_t",
                Long.toString(time),
                "seg_v",
                tag.equals("missing") && i == 7
                    ? null
                    : Double.toString(tag.equals("flat") ? 1 : value)));
      }
    }
    when(executor.query(org.mockito.ArgumentMatchers.anyString())).thenReturn(input);
    List<FsColumn> schema =
        List.of(new FsColumn("id", "TAG", "STRING"), new FsColumn("v", "FIELD", "DOUBLE"));
    List<SqlRow> hits =
        TableSegments.read(
            executor,
            "db.t",
            schema,
            FilesystemCommandParser.parse("segments /db/t.csv --function periodicity --field v"));
    assertEquals("4", hits.get(0).get("period_samples"));
    assertEquals("20", hits.get(0).get("pair_count"));
    assertEquals(1, Double.parseDouble(hits.get(0).get("correlation")), 1e-12);
    assertEquals(20.0 / 24, Double.parseDouble(hits.get(0).get("score")), 1e-12);
    assertEquals(
        "2",
        hits.stream()
            .filter(r -> "b".equals(r.get("tag.id")))
            .findFirst()
            .get()
            .get("period_samples"));
    assertEquals(
        0, hits.stream().filter(r -> !List.of("a", "b").contains(r.get("tag.id"))).count());
  }

  @Test
  public void extremaRankEntityAnchorsAndSkipMissingObservations() throws Exception {
    when(executor.query(org.mockito.ArgumentMatchers.anyString()))
        .thenReturn(
            List.of(
                SqlRow.of("seg_tag0", "a", "seg_t", "4", "seg_v", "-3"),
                SqlRow.of("seg_tag0", "b", "seg_t", "9", "seg_v", "2"),
                SqlRow.of("seg_tag0", "c", "seg_t", null, "seg_v", null)));
    List<FsColumn> schema =
        List.of(new FsColumn("v", "FIELD", "DOUBLE"), new FsColumn("id", "TAG", "STRING"));
    for (String fn : List.of("min_by", "max_by")) {
      List<SqlRow> rows =
          TableSegments.read(
              executor,
              "db.t",
              schema,
              FilesystemCommandParser.parse("segments /db/t.csv --function " + fn + " --field v"));
      assertEquals(2, rows.size());
      SqlRow first = rows.get(0);
      assertEquals(fn.equals("min_by") ? "a" : "b", first.get("tag.id"));
      assertEquals(first.get("first_time"), first.get("last_time"));
    }
  }

  @Test
  public void segmentRankingKeepsEqualDurationsAndSeparatesEntities() throws Exception {
    List<SqlRow> input = new java.util.ArrayList<>();
    for (String tag : java.util.Arrays.asList("a", "b")) {
      int[] values = {8, 8, 5, 2, 2, 2, 4, 8, 8};
      for (int i = 0; i < values.length; i++) {
        input.add(
            SqlRow.of(
                "seg_t",
                Integer.toString(i),
                "seg_v",
                Integer.toString(values[i]),
                "seg_w",
                Integer.toString(values[i]),
                "seg_tag0",
                tag));
      }
    }
    when(executor.query(org.mockito.ArgumentMatchers.startsWith("SELECT CAST("))).thenReturn(input);
    List<FsColumn> schema =
        java.util.Arrays.asList(
            new FsColumn("v", "FIELD", "DOUBLE"), new FsColumn("tag", "TAG", "STRING"));
    List<SqlRow> result =
        TableSegments.read(
            executor,
            "db.tbl",
            schema,
            FilesystemCommandParser.parse(
                "segments /db/tbl.csv --function variation --form low_plateau --field v"));
    assertEquals(2, result.size());
    assertEquals("a", result.get(0).get("tag.tag"));
    assertEquals("b", result.get(1).get("tag.tag"));
    for (SqlRow row : result) {
      assertEquals("2", row.get("first_time"));
      assertEquals("6", row.get("last_time"));
      assertEquals("3", row.get("core_start"));
      assertEquals("5", row.get("core_end"));
      assertEquals("2", row.get("duration_ties"));
    }
  }

  @Test
  public void plateauPolarityMirrorsTheSignalAndPlainPlateauKeepsBoth() throws Exception {
    List<FsColumn> schema = List.of(new FsColumn("v", "FIELD", "DOUBLE"));
    // Only two interior cores have three samples. Exterior ties stop each flank.
    int[] values = {8, 8, 5, 2, 2, 2, 4, 8, 8, 9, 13, 13, 13, 9, 8, 8};
    for (int sign : List.of(1, -1)) {
      List<SqlRow> points = new java.util.ArrayList<>();
      for (int i = 0; i < values.length; i++) {
        String v = Integer.toString(sign * values[i]);
        points.add(SqlRow.of("seg_t", Integer.toString(i), "seg_v", v, "seg_w", v));
      }
      when(executor.query(org.mockito.ArgumentMatchers.anyString())).thenReturn(points);
      for (String form : List.of("low_plateau", "high_plateau", "plateau")) {
        List<SqlRow> rows =
            TableSegments.read(
                executor,
                "db.t",
                schema,
                FilesystemCommandParser.parse(
                    "segments /db/t.csv --function variation --field v --form " + form));
        if (form.equals("plateau")) {
          assertEquals(2, rows.size());
        } else {
          boolean firstCore = form.equals("low_plateau") == (sign == 1);
          assertEquals(1, rows.size());
          SqlRow row = rows.get(0);
          assertEquals(firstCore ? "3" : "10", row.get("core_start"));
          assertEquals(firstCore ? "5" : "12", row.get("core_end"));
          assertEquals(firstCore ? "2" : "9", row.get("first_time"));
          assertEquals(firstCore ? "6" : "13", row.get("last_time"));
          assertEquals("5", row.get("sample_count"));
        }
      }
    }
  }

  @Test
  public void directionalPlateausRequireTwoStrictBackgroundComparisons() throws Exception {
    // The first and last cores are at the scope edges. The middle core
    // equals the median of its left neighborhood even though its right side is higher.
    int[] values = {3, 3, 3, 2, 3, 3, 3, 4, 5, 5, 5};
    List<SqlRow> points = new java.util.ArrayList<>();
    for (int i = 0; i < values.length; i++) {
      String value = Integer.toString(values[i]);
      points.add(SqlRow.of("seg_t", Integer.toString(i), "seg_v", value, "seg_w", value));
    }
    when(executor.query(org.mockito.ArgumentMatchers.anyString())).thenReturn(points);
    List<FsColumn> schema = List.of(new FsColumn("v", "FIELD", "DOUBLE"));
    String query = "segments /db/t.csv --function variation --field v --form ";
    for (String form : List.of("low_plateau", "high_plateau", "plateau")) {
      List<SqlRow> rows =
          TableSegments.read(executor, "db.t", schema, FilesystemCommandParser.parse(query + form));
      assertEquals(form.equals("plateau") ? 3 : 0, rows.size());
    }
  }

  @Test
  public void segmentDurationOrderRanksGloballyAndPreservesTieOrder() throws Exception {
    List<SqlRow> input = new java.util.ArrayList<>();
    int[] times = {1, 11, 14, 16, 20, 22, 30};
    String[] windows = {"a", "a", "b", "b", "c", "c", "d"};
    for (int i = 0; i < times.length; i++) {
      input.add(SqlRow.of("seg_t", Integer.toString(times[i]), "seg_v", "1", "seg_w", windows[i]));
    }
    when(executor.query(org.mockito.ArgumentMatchers.anyString())).thenReturn(input);
    List<FsColumn> schema = List.of(new FsColumn("v", "FIELD", "DOUBLE"));
    for (String fn : List.of("variation", "session --gap-ms 10")) {
      String query = "segments /db/t.csv --field v --function " + fn;
      for (String order : List.of("", " --order desc", " --order asc")) {
        List<SqlRow> rows =
            TableSegments.read(
                executor, "db.t", schema, FilesystemCommandParser.parse(query + order));
        boolean asc = order.endsWith("asc");
        assertEquals(
            asc ? List.of("30", "14", "20", "1") : List.of("1", "14", "20", "30"),
            rows.stream().map(row -> row.get("first_time")).toList());
        assertEquals(
            List.of("1", "2", "2", "1"),
            rows.stream().map(row -> row.get("duration_ties")).toList());
      }
    }
  }

  @Test
  public void listRootReturnsDatabases() throws SQLException {
    when(executor.query("SHOW DATABASES"))
        .thenReturn(SqlRow.list(SqlRow.of("Database", "db1"), SqlRow.of("Database", "db2")));

    List<FsNode> children = provider.list(FsPath.absolute("/"));

    assertEquals(2, children.size());
    assertEquals("/db1", children.get(0).getPath().toString());
    assertEquals(FsNodeType.TABLE_DATABASE, children.get(0).getType());
    assertEquals("/db2", children.get(1).getPath().toString());
    verify(executor).query("SHOW DATABASES");
  }

  @Test
  public void listDatabaseReturnsTables() throws SQLException {
    when(executor.query("SHOW TABLES FROM db1"))
        .thenReturn(SqlRow.list(SqlRow.of("TableName", "table1"), SqlRow.of("TableName", "view1")));

    List<FsNode> children = provider.list(FsPath.absolute("/db1"));

    assertEquals(4, children.size());
    assertEquals("table1.csv", children.get(0).getName());
    assertEquals("/db1/table1.csv", children.get(0).getPath().toString());
    assertEquals(FsNodeType.TABLE_DATA_FILE, children.get(0).getType());
    assertEquals("table1.meta", children.get(1).getName());
    assertEquals(FsNodeType.TABLE_META_FILE, children.get(1).getType());
    assertEquals("view1.csv", children.get(2).getName());
    verify(executor).query("SHOW TABLES FROM db1");
  }

  @Test
  public void describeTableCsvReturnsDataFileNode() throws SQLException {
    when(executor.query("SHOW TABLES FROM db1"))
        .thenReturn(SqlRow.list(SqlRow.of("TableName", "table1")));

    FsNode node = provider.describe(FsPath.absolute("/db1/table1.csv"));

    assertEquals("table1.csv", node.getName());
    assertEquals(FsNodeType.TABLE_DATA_FILE, node.getType());
    assertEquals("table1", node.getMetadata().get("table"));
    assertEquals("csv", node.getMetadata().get("format"));
  }

  @Test
  public void bareTablePathIsADataFileAlias() throws SQLException {
    mockTableExists("db1", "table1");
    List<FsNode> children = provider.list(FsPath.absolute("/db1/table1"));
    FsNode node = provider.describe(FsPath.absolute("/db1/table1"));

    assertEquals(0, children.size());
    assertEquals("table1", node.getName());
    assertEquals(FsNodeType.TABLE_DATA_FILE, node.getType());
  }

  @Test
  public void columnPathIsNotAFileInSidecarModel() throws SQLException {
    FsNode node = provider.describe(FsPath.absolute("/db1/table1/s1"));

    assertEquals("s1", node.getName());
    assertEquals("/db1/table1/s1", node.getPath().toString());
    assertEquals(FsNodeType.UNKNOWN, node.getType());
    verifyZeroInteractions(executor);
  }

  @Test
  public void describeVirtualRootReturnsDirectoryNode() throws SQLException {
    FsNode node = provider.describe(FsPath.absolute("/"));

    assertEquals("/", node.getName());
    assertEquals("/", node.getPath().toString());
    assertEquals(FsNodeType.VIRTUAL_ROOT, node.getType());
  }

  @Test
  public void describeDatabaseReturnsDirectoryNode() throws SQLException {
    when(executor.query("SHOW DATABASES")).thenReturn(SqlRow.list(SqlRow.of("Database", "db1")));

    FsNode node = provider.describe(FsPath.absolute("/db1"));

    assertEquals("db1", node.getName());
    assertEquals("/db1", node.getPath().toString());
    assertEquals(FsNodeType.TABLE_DATABASE, node.getType());
    verify(executor).query("SHOW DATABASES");
  }

  @Test
  public void readBareTableUsesDeterministicTimeOrder() throws SQLException {
    mockTableExists("db1", "table1");
    when(executor.query("SELECT * FROM db1.table1 ORDER BY time ASC LIMIT 5"))
        .thenReturn(SqlRow.list(SqlRow.of("time", "1", "s1", "42")));
    assertEquals("42", provider.read(FsPath.absolute("/db1/table1"), 5).get(0).get("s1"));
    assertSqlError(
        () -> provider.read(FsPath.absolute("/db1/table1/s1"), 5),
        "Path is not a table: /db1/table1/s1");
  }

  @Test
  public void readTableCsvReturnsCsvLinesWithHeader() throws SQLException {
    mockTableExists("db1", "table1");
    when(executor.query("SELECT * FROM db1.table1 ORDER BY time ASC LIMIT 5"))
        .thenReturn(SqlRow.list(SqlRow.of("Time", "1", "tag1", "a", "s1", "42")));

    List<String> lines = provider.readLines(FsPath.absolute("/db1/table1.csv"), 5);

    assertEquals("Time,tag1,s1", lines.get(0));
    assertEquals("1,a,42", lines.get(1));
    verify(executor).query("SELECT * FROM db1.table1 ORDER BY time ASC LIMIT 5");
  }

  @Test
  public void readTableCsvQuotesSpecialIdentifiers() throws SQLException {
    when(executor.query("SHOW TABLES FROM \"db-1\""))
        .thenReturn(SqlRow.list(SqlRow.of("TableName", "table-1")));
    when(executor.query("SELECT * FROM \"db-1\".\"table-1\" ORDER BY time ASC LIMIT 5"))
        .thenReturn(SqlRow.list(SqlRow.of("Time", "1", "tag1", "a")));

    List<String> lines = provider.readLines(FsPath.absolute("/db-1/table-1.csv"), 5);

    assertEquals("Time,tag1", lines.get(0));
    assertEquals("1,a", lines.get(1));
    verify(executor).query("SHOW TABLES FROM \"db-1\"");
    verify(executor).query("SELECT * FROM \"db-1\".\"table-1\" ORDER BY time ASC LIMIT 5");
  }

  @Test
  public void schemaReturnsDescRowsForBareTablePath() throws SQLException {
    mockTableExists("db1", "table1");
    when(executor.query("DESC db1.table1 DETAILS"))
        .thenReturn(
            SqlRow.list(SqlRow.of("ColumnName", "tag1", "DataType", "STRING", "Category", "TAG")));

    List<SqlRow> rows = provider.schema(FsPath.absolute("/db1/table1"));

    assertEquals(1, rows.size());
    assertEquals("tag1", rows.get(0).get("column"));
    assertEquals("TAG", rows.get(0).get("category"));
    assertEquals("table", rows.get(0).get("model"));
    assertEquals("table1", rows.get(0).get("object"));
    verify(executor).query("DESC db1.table1 DETAILS");
  }

  @Test
  public void schemaAcceptsCsvPathForCompatibility() throws SQLException {
    mockTableExists("db1", "table1");
    when(executor.query("DESC db1.table1 DETAILS"))
        .thenReturn(SqlRow.list(SqlRow.of("ColumnName", "s1", "DataType", "INT32")));

    List<SqlRow> rows = provider.schema(FsPath.absolute("/db1/table1.csv"));

    assertEquals("s1", rows.get(0).get("column"));
    verify(executor).query("DESC db1.table1 DETAILS");
  }

  @Test
  public void readTableMetaReturnsIoTDBTableCsvLines() throws SQLException {
    mockTableExists("db1", "table1");
    when(executor.query("SHOW TABLES DETAILS FROM db1"))
        .thenReturn(
            SqlRow.list(
                SqlRow.of(
                    "TableName",
                    "table1",
                    "TTL(ms)",
                    "3600000",
                    "Status",
                    "USING",
                    "Comment",
                    "main table"),
                SqlRow.of(
                    "TableName",
                    "table2",
                    "TTL(ms)",
                    "INF",
                    "Status",
                    "USING",
                    "Comment",
                    "archive")));

    List<String> lines = provider.readLines(FsPath.absolute("/db1/table1.meta"), 5);

    assertEquals("TableName,TTL(ms),Status,Comment", lines.get(0));
    assertEquals("table1,3600000,USING,main table", lines.get(1));
    assertEquals(2, lines.size());
    verify(executor).query("SHOW TABLES DETAILS FROM db1");
  }

  @Test
  public void tailTableCsvReturnsLastPhysicalLines() throws SQLException {
    mockTableExists("db1", "table1");
    when(executor.query("SELECT * FROM db1.table1 ORDER BY time DESC LIMIT 2"))
        .thenReturn(
            SqlRow.list(
                SqlRow.of("Time", "3", "tag1", "c", "s1", "44"),
                SqlRow.of("Time", "2", "tag1", "b", "s1", "43")));

    List<String> lines = provider.tailLines(FsPath.absolute("/db1/table1.csv"), 2);

    assertEquals("2,b,43", lines.get(0));
    assertEquals("3,c,44", lines.get(1));
    verify(executor).query("SELECT * FROM db1.table1 ORDER BY time DESC LIMIT 2");
  }

  @Test
  public void countTableCsvCountsHeaderAndRows() throws SQLException {
    mockTableExists("db1", "table1");
    when(executor.query("SELECT COUNT(*) FROM db1.table1"))
        .thenReturn(SqlRow.list(SqlRow.of("count", "2")));

    long count = provider.count(FsPath.absolute("/db1/table1.csv"));

    assertEquals(3L, count);
    verify(executor).query("SELECT COUNT(*) FROM db1.table1");
  }

  @Test
  public void countMetaCountsCsvLines() throws SQLException {
    mockTableExists("db1", "table1");
    when(executor.query("SHOW TABLES DETAILS FROM db1"))
        .thenReturn(
            SqlRow.list(
                SqlRow.of("TableName", "table1", "Status", "USING"),
                SqlRow.of("TableName", "table2", "Status", "USING")));

    assertEquals(2L, provider.count(FsPath.absolute("/db1/table1.meta")));
    verify(executor).query("SHOW TABLES DETAILS FROM db1");
  }

  @Test
  public void missingSidecarFilesAreRejectedBeforeReadingContent() throws SQLException {
    when(executor.query("SHOW TABLES FROM db1"))
        .thenReturn(SqlRow.list(SqlRow.of("TableName", "table2")));

    assertSqlError(
        () -> provider.readLines(FsPath.absolute("/db1/table1.csv"), 5),
        "Path does not exist: /db1/table1.csv");
    assertSqlError(
        () -> provider.readLines(FsPath.absolute("/db1/table1.meta"), 5),
        "Path does not exist: /db1/table1.meta");

    verify(executor, times(2)).query("SHOW TABLES FROM db1");
  }

  @Test
  public void missingTableCsvTailAndCountAreRejectedBeforeDataQueries() throws SQLException {
    when(executor.query("SHOW TABLES FROM db1"))
        .thenReturn(SqlRow.list(SqlRow.of("TableName", "table2")));

    assertSqlError(
        () -> provider.tailLines(FsPath.absolute("/db1/table1.csv"), 2),
        "Path does not exist: /db1/table1.csv");
    assertSqlError(
        () -> provider.count(FsPath.absolute("/db1/table1.csv")),
        "Path does not exist: /db1/table1.csv");

    verify(executor, times(2)).query("SHOW TABLES FROM db1");
  }

  @Test
  public void countUsesRealTagTuplesNullCountsAndTimeRange() throws SQLException {
    mockStatisticsTable();
    List<SqlRow> counts = provider.countRows(FsPath.absolute("/db1/table1.csv"));
    assertEquals(3, counts.size());
    assertEquals("TAG", counts.get(0).get("category"));
    assertEquals("3", counts.get(0).get("entity_count"));
    assertEquals("4", counts.get(0).get("row_count"));
    assertEquals("1", counts.get(0).get("null_count"));
    assertEquals("2", counts.get(1).get("non_null_count"));
    assertEquals("2", counts.get(1).get("null_count"));
    assertEquals("1", counts.get(1).get("min_time"));
    assertEquals("4", counts.get(1).get("max_time"));
    assertEquals("scan", counts.get(1).get("time_source"));
    assertEquals("INT64", counts.get(1).getDataType("entity_count"));
  }

  @Test
  public void statsGroupByTagAndPreserveLargeIntegersAndBooleanRules() throws SQLException {
    mockStatisticsTable();
    List<SqlRow> stats = provider.stats(FsPath.absolute("/db1/table1"));
    assertEquals(6, stats.size());
    SqlRow first = stats.get(0);
    assertEquals("a", first.get("tag.tag1"));
    assertEquals("s1", first.get("field"));
    assertEquals("9007199254740993", first.get("min"));
    assertEquals("9007199254740993", first.get("max"));
    assertEquals("9007199254740993", first.get("sum"));
    assertEquals("STRING", first.getDataType("sum"));
    assertEquals("1", first.get("null_count"));
    assertEquals("1", first.get("min_time"));
    assertEquals("INT64", first.getDataType("min"));
    SqlRow booleanStats = stats.get(1);
    assertNull(booleanStats.get("min"));
    assertNull(booleanStats.get("max"));
    assertEquals("true", booleanStats.get("first"));
    assertEquals("false", booleanStats.get("last"));
    assertEquals("1", booleanStats.get("sum"));
    assertNull(stats.get(4).get("tag.tag1"));
    assertNull(stats.get(4).get("min"));
    assertEquals("4", stats.get(4).get("min_time"));
  }

  @Test
  public void emptyTableCountsAreZeroAndTimestampsRemainNull() throws SQLException {
    mockStatisticsTable();
    when(executor.query("SELECT * FROM db1.table1 ORDER BY time ASC, tag1 ASC NULLS LAST"))
        .thenReturn(SqlRow.list());
    List<SqlRow> counts = provider.countRows(FsPath.absolute("/db1/table1"));
    assertEquals("0", counts.get(0).get("row_count"));
    assertEquals("0", counts.get(0).get("entity_count"));
    assertNull(counts.get(0).get("min_time"));
    assertNull(counts.get(0).get("time_source"));
    assertEquals(0, provider.stats(FsPath.absolute("/db1/table1")).size());
  }

  @Test
  public void unlimitedTailOmitsLimitAndReturnsAscendingTimeAndTags() throws SQLException {
    mockStatisticsTable();
    when(executor.query("SELECT * FROM db1.table1 ORDER BY time DESC, tag1 DESC NULLS FIRST"))
        .thenReturn(SqlRow.list(SqlRow.of("time", "2"), SqlRow.of("time", "1")));
    List<SqlRow> rows = provider.tail(FsPath.absolute("/db1/table1"), -1);
    assertEquals("1", rows.get(0).get("time"));
    assertEquals("2", rows.get(1).get("time"));
  }

  @Test
  public void csvTextRetainsEmptySchemaAndDistinguishesNullMarker() throws SQLException {
    mockTableExists("db1", "table1");
    when(executor.query("DESC db1.table1 DETAILS"))
        .thenReturn(
            SqlRow.list(
                SqlRow.of("ColumnName", "time", "DataType", "TIMESTAMP", "Category", "TIME"),
                SqlRow.of("ColumnName", "s1", "DataType", "STRING", "Category", "FIELD")));
    when(executor.query("SELECT * FROM db1.table1 ORDER BY time ASC")).thenReturn(SqlRow.list());
    assertEquals("time,s1", provider.readLines(FsPath.absolute("/db1/table1.csv"), -1).get(0));
    when(executor.query("SELECT * FROM db1.table1 ORDER BY time ASC"))
        .thenReturn(
            SqlRow.list(SqlRow.of("time", "1", "s1", null), SqlRow.of("time", "2", "s1", "\\N")));
    List<String> lines = provider.readLines(FsPath.absolute("/db1/table1.csv"), -1);
    assertEquals("1,\\N", lines.get(1));
    assertEquals("2,\"\\N\"", lines.get(2));
  }

  private void mockStatisticsTable() throws SQLException {
    mockTableExists("db1", "table1");
    when(executor.query("DESC db1.table1 DETAILS"))
        .thenReturn(
            SqlRow.list(
                SqlRow.of("ColumnName", "time", "DataType", "TIMESTAMP", "Category", "TIME"),
                SqlRow.of("ColumnName", "tag1", "DataType", "STRING", "Category", "TAG"),
                SqlRow.of("ColumnName", "s1", "DataType", "INT64", "Category", "FIELD"),
                SqlRow.of("ColumnName", "flag", "DataType", "BOOLEAN", "Category", "FIELD"),
                SqlRow.of("ColumnName", "attr", "DataType", "STRING", "Category", "ATTRIBUTE")));
    when(executor.query("SELECT * FROM db1.table1 ORDER BY time ASC, tag1 ASC NULLS LAST"))
        .thenReturn(
            SqlRow.list(
                SqlRow.of("time", "1", "tag1", "a", "s1", "9007199254740993", "flag", "true"),
                SqlRow.of("time", "2", "tag1", "a", "s1", null, "flag", "false"),
                SqlRow.of("time", "3", "tag1", "", "s1", "-7", "flag", null),
                SqlRow.of("time", "4", "tag1", null, "s1", null, "flag", null)));
  }

  private static void assertSqlError(SqlOperation operation, String message) throws SQLException {
    try {
      operation.run();
      fail();
    } catch (SQLException e) {
      assertEquals(message, e.getMessage());
    }
  }

  private void mockTableExists(String database, String table) throws SQLException {
    when(executor.query("SHOW TABLES FROM " + database))
        .thenReturn(SqlRow.list(SqlRow.of("TableName", table)));
  }

  private interface SqlOperation {
    void run() throws SQLException;
  }
}
