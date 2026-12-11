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

import org.apache.iotdb.cli.i18n.FsReadMessages;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;

/** Conjunction of validated row-local numeric comparisons. */
public final class NumericFilter {
  private static final Pattern NUMBER =
      Pattern.compile("[+-]?(?:[0-9]+(?:\\.[0-9]*)?|\\.[0-9]+)(?:[eE][+-]?[0-9]+)?");
  private final Set<String> fields;
  private final String condition;

  private NumericFilter(Set<String> fields, String condition) {
    this.fields = Set.copyOf(fields);
    this.condition = condition;
  }

  static NumericFilter parse(String text) {
    List<String> conditions = new ArrayList<>();
    Set<String> fields = new LinkedHashSet<>();
    for (String leaf : text.split("@", -1)) {
      conditions.add(parseLeaf(leaf, fields));
    }
    return new NumericFilter(fields, String.join(" AND ", conditions));
  }

  private static String parseLeaf(String text, Set<String> fields) {
    String[] parts = text.split(":", -1);
    if (parts.length != 3 || !parts[0].matches("[A-Za-z_][A-Za-z0-9_]*")) throw invalid();
    String[] values = parts[2].split(",", -1);
    if (values.length > 64 || (values.length != 1 && !"in".equals(parts[1]))) throw invalid();
    String op;
    switch (parts[1]) {
      case "eq":
      case "in":
        op = "=";
        break;
      case "ne":
        op = "!=";
        break;
      case "lt":
        op = "<";
        break;
      case "le":
        op = "<=";
        break;
      case "gt":
        op = ">";
        break;
      case "ge":
        op = ">=";
        break;
      default:
        throw invalid();
    }
    List<String> clauses = new ArrayList<>();
    for (String value : values) {
      if (value.length() > 64
          || !NUMBER.matcher(value).matches()
          || !Double.isFinite(Double.parseDouble(value))) throw invalid();
      clauses.add("`" + parts[0] + "` " + op + " " + value);
    }
    fields.add(parts[0]);
    return "(" + String.join(" OR ", clauses) + ")";
  }

  private static IllegalArgumentException invalid() {
    return new IllegalArgumentException(
        FsReadMessages
            .EXCEPTION_EXPECTED_A_NUMERIC_FILTER_FIELD_OP_VALUES_WITH_ONE_FINITE_NUMBER_FOR_EQ_NE_LT_LE_GT_OR_GE_OR_1_64_NUMBERS_FOR_IN_BA5E2928);
  }

  public String getField() {
    if (fields.size() != 1) throw invalid();
    return fields.iterator().next();
  }

  public Set<String> getFields() {
    return fields;
  }

  public String tableCondition() {
    // Identifiers are validated, and numeric literals cannot contain quote characters.
    return condition.replace('`', '"');
  }

  public String getCondition() {
    return condition;
  }
}
