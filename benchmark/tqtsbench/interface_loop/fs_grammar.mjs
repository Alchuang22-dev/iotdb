/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements. See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership. The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License. You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFile } from "node:fs/promises";
import { fileURLToPath, pathToFileURL } from "node:url";
import { dirname, resolve } from "node:path";
import { existsSync, realpathSync } from "node:fs";
import { execFileSync } from "node:child_process";

const registry = new URL("./fs_grammar.json", import.meta.url);
const profiles = {
  table: { plugin: "../../llm-sql-fs-comparison/dsh-controlled-tool/index.js",
    flags: {filteredStats:true, compactPages:true, samplingCadence:true, coreExpansion:true,
      shapeBoundary:true, progressiveExpansion:true, predicateRuns:true, rollingWindows:true,
      segmentFunctions:true, unifiedWindows:true} },
  tree: {plugin:"../fs-discovery-tools.mjs", flags:{features:["temporal","extreme","grid","reduce"]}}
};
const load = async file => JSON.parse(await readFile(file, "utf8"));
const sorted = items => [...new Set(items)].sort();
const canonical = x => Array.isArray(x) ? x.map(canonical) : x && typeof x === "object"
  ? Object.fromEntries(Object.keys(x).sort().map(k => [k, canonical(x[k])])) : x;
export const digest = x => createHash("sha256").update(JSON.stringify(canonical(x))).digest("hex");

// Capture the plugin's own registration. Execute no tools, model requests or SQL.
export async function inspect(profile, plugin, tree) {
  const {flags} = profiles[profile];
  const source = plugin ? pathToFileURL(resolve(plugin)) : new URL(profiles[profile].plugin, import.meta.url);
  const definitions = [];
  await (await import(source)).apply({tools:{register:t => definitions.push(t)}}, {
    ...flags, ...(tree?.features?.[profile] ? {features:tree.features[profile]} : {}), arm:"filesystem", database:"dev", filesystemPath:"/dev/data.csv", runner:"unused",
    outputRoot:"unused", python:"unused", executable:"unused",
    toolsModule:"data:text/javascript,export const defineTool = t => t"
  });
  assert.deepEqual(definitions.map(t => t.name).sort(),
    profile === "tree" ? ["dataset_context", "iotdb_fs"] : ["iotdb_fs"], "tool inventory changed");
  const fs = definitions.filter(t => t.name === "iotdb_fs");
  assert.equal(fs.length, 1, "expected one iotdb_fs definition");
  const shape = (s) => {
    if (Array.isArray(s)) return s.map(shape);
    if (s && typeof s === "object") return Object.fromEntries(Object.entries(s)
      .filter(([k]) => k !== "description").map(([k,v]) => [k,k === "enum" ? sorted(v) : shape(v)]));
    return s;
  };
  return {parameters:shape(fs[0].parameters), output:digest(shape(fs[0].output.schema))};
}

export function signature(tree, profile) {
  const fields = structuredClone(tree.types[profile]);
  const selectors = new Map();
  const used = new Set();
  for (const node of Object.values(tree.productions)) {
    for (const [wire, params] of Object.entries(node[profile] ?? {})) {
      assert(!selectors.has(wire), "duplicate wire selector " + wire);
      selectors.set(wire, true);
      for (const field of params) {
        assert(Object.hasOwn(fields, field), "unknown parameter " + field);
        used.add(field);
      }
    }
  }
  const paths = [...selectors.keys()].map(s => s.split("/"));
  for (const p of paths) {
    assert(p.length === 1 || p.length === 3, "invalid selector " + p);
    if (p[1] === "from") used.add("from");
  }
  for (const key of ["window","function","timeline"]) {
    const choices = sorted(paths.filter(p => p[1] === key).map(p => p[2]));
    if (choices.length) fields[key] = {type:"string", enum:choices};
  }
  for (const k of Object.keys(tree.types[profile])) assert(used.has(k), "unowned parameter " + k);
  fields.command = {type:"string", required:true, enum:sorted(paths.map(p => p[0]))};
  return fields;
}

// Resolve ownership of a trace call. Preserve its spelling and execution contract for replay.
export function locate(tree, profile, args) {
  assert(Object.hasOwn(profiles,profile), "unknown FS profile");
  let selector = args.command;
  if (profile === "table") {
    const discriminators = ["from","window","function","timeline"].filter(k => Object.hasOwn(args,k));
    assert(discriminators.length <= 1, "conflicting selectors");
    const key = discriminators[0];
    if (key) selector += "/" + key + "/" + (key === "from" ? "*" : args[key]);
    else if (selector === "stats" && Object.hasOwn(args,"windows")) selector = "stats/window/explicit";
  }
  const alias = Object.hasOwn(tree.compatibility[profile],selector);
  const target = alias ? tree.compatibility[profile][selector] : selector;
  for (const [production,node] of Object.entries(tree.productions)) {
    if (!Object.hasOwn(node[profile] ?? {},target)) continue;
    return {production, selector:target, result:node.result, historical:alias};
  }
  throw Error("no grammar binding for " + selector);
}

export function verify(tree, profile, actual) {
  assert.equal(actual.output, tree.output[profile], profile + " output schema differs from the frozen contract");
  const expected = signature(tree, profile);
  for (const key of sorted([...Object.keys(expected), ...Object.keys(actual.parameters)]))
    assert.deepEqual(actual.parameters[key], expected[key], profile + "." + key + " differs from the merged grammar");
}

function countChoices(value) {
  if (!value || typeof value !== "object") return 0;
  return (value.enum?.length ?? 0) + Object.entries(value)
    .filter(([k]) => k !== "enum").reduce((n,[,v]) => n + countChoices(v),0);
}
export function size(tree, profile) {
  const fields = signature(tree, profile);
  const leaves = Object.values(tree.productions).flatMap(n => Object.values(n[profile] ?? {}));
  return {commands:fields.command.enum.length, fields:Object.keys(fields).length-1,
    bindings:leaves.reduce((n,params) => n + params.length,0), choices:countChoices(fields)};
}

export function merge(base, p) {
  assert.equal(p.base, digest(base), "stale parent grammar; re-evaluate the proposal");
  assert(Object.hasOwn(profiles, p.profile), "unknown FS profile");
  assert(Array.isArray(p.trace) && p.trace.length && p.trace.every(v => typeof v === "string" && v.trim()), "cite development trace/call IDs");
  for (const k of ["existing","gap","preserve"]) assert(typeof p[k] === "string" && p[k].trim(), "missing " + k);
  const tree = structuredClone(base);
  const {profile, production, selector, field} = p;
  assert(Object.hasOwn(tree.productions, production), "new production requires design review");
  const branch = tree.productions[production][profile];
  assert(branch && Object.hasOwn(branch, selector), "unknown binding of the selected production");
  const fields = tree.types[profile];
  const common = ["base","profile","production","selector","trace","existing","gap","preserve","action"];
  const extras = {register_functions:[], index_result_page:[], rename_function:["value"], bind_duration_order:[], inherit_page_limit:[], fold_command:["host","discriminator"], reuse:[], add_option:["field","axis","type"], extend_choice:["field","value"]};
  assert(Object.hasOwn(extras,p.action), "unsupported edit; commands and defaults are frozen");
  assert.deepEqual(Object.keys(p).sort(), [...common,...extras[p.action]].sort(), "undeclared proposal field");
  if (p.action === "reuse") return tree;
  if (p.action === "register_functions") {
    assert(profile === "tree" && production === "aggregate.statistics" && selector === "stats"
      && !tree.features?.tree, "requires reviewed Tree registered-function integration");
    assert.deepEqual(sorted(fields.aggregates.items.enum), sorted(["count","min","max","sum","avg","median","first","last","min_time","max_time","null_count"]));
    tree.features = {...tree.features, tree:["temporal","extreme","grid","reduce","registered-stats"]};
    fields.aggregates.items = {type:"string"};
    branch[selector] = sorted([...branch[selector], "where"]);
    tree.functionDirectory = {path:"/@functions", sqlPointer:"/functions",
      catalog:"function-catalog.json", implementation:"function_catalog.py",
      operations:["ls","find","cat"], depth:"same validation as find; entries at depth 1",
      capabilityFilter:"function_names; only installation-validated common bindings",
      templates:["sql","sql-batch","fs"]};
    for (const [key,n] of Object.entries(size(tree,profile)))
      assert(n <= base.limits[profile][key], profile + " cumulative " + key + " budget exceeded");
    return tree;
  }
  if (p.action === "index_result_page") {
    assert(profile === "table" && production === "read.samples" && selector === "cat/from/*"
      && branch[selector].includes("offset") && branch[selector].includes("limit")
      && !tree.pageRules.table.result_ref, "requires the reviewed table reference read");
    tree.pageRules.table.result_ref = {selector, triggerBytes:8192, sliceBytes:4096,
      scope:"source response in this session", offset:"zero-based row or text fragment", sourceCursor:"source_page.next_offset"};
    return tree;
  }
  if (p.action === "rename_function") {
    const [command, kind, oldName] = selector.split("/");
    assert(profile === "table" && kind === "function" && oldName && typeof p.value === "string" && /^[a-z][a-z0-9_]*$/.test(p.value),
      "rename an existing table function to a valid identifier");
    const target = [command, kind, p.value].join("/");
    const aliases = tree.compatibility[profile];
    const bindings = Object.values(tree.productions).flatMap(n => Object.keys(n[profile] ?? {}));
    assert(!bindings.includes(target) && !Object.hasOwn(aliases, target), "function name already in use");
    branch[target] = branch[selector];
    delete branch[selector];
    for (const [alias, current] of Object.entries(aliases))
      if (current === selector) aliases[alias] = target;
    aliases[selector] = target;
    return tree;
  }
  if (p.action === "bind_duration_order") {
    assert(profile === "table" && production === "window.variation" && selector === "stats/window/variation"
      && !tree.durationRanking, "unreviewed or already bound duration ranking");
    const selectors = ["stats/window/variation", "stats/window/session"];
    for (const mode of ["variation", "session"]) {
      const inputs = tree.productions["window." + mode].table["stats/window/" + mode];
      assert(inputs.includes("order") && inputs.includes("sortBy"), "missing sort binding");
    }
    assert.deepEqual(fields.order.enum, ["asc","desc"]);
    tree.durationRanking = {selectors, sortBy:"duration_ms", orders:["asc","desc"], defaultOrder:"desc",
      ties:["core_duration_ms desc","first_time asc"]};
    return tree;
  }
  if (p.action === "inherit_page_limit") {
    assert(profile === "table" && production === "locate.match" && selector === "segments/function/match",
      "unreviewed page default change");
    assert(branch[selector].includes("limit") && branch[selector].includes("offset"), "requires pagination");
    tree.pageRules ??= {};
    tree.pageRules.table ??= {};
    assert(!Object.hasOwn(tree.pageRules.table, "segments"), "page rule already registered");
    tree.pageRules.table.segments = {limit:"limit", default:1, maximum:500, resume:"next_offset"};
    return tree;
  }
  if (p.action === "fold_command") {
    const bindings = Object.values(tree.productions).flatMap(n => Object.keys(n[profile] ?? {}));
    // Only a reviewed host/discriminator may move an existing leaf. Keep the operator and all its fields.
    assert(profile === "table" && production === "inspect.cadence" && selector === "cadence"
      && p.host === "stats" && p.discriminator === "timeline", "unreviewed command fold");
    const target = [p.host, p.discriminator, selector].join("/");
    assert(bindings.includes(p.host) && !bindings.includes(target)
      && !bindings.some(k => k.startsWith(selector + "/"))
      && !Object.hasOwn(tree.compatibility[profile], selector), "fold conflicts with existing bindings");
    branch[target] = branch[selector];
    delete branch[selector];
    tree.compatibility[profile][selector] = target;
  } else {
    assert(typeof field === "string" && /^[a-z][a-zA-Z0-9_]*$/.test(field)
      && !["command","window","function","timeline","from","constructor","prototype"].includes(field), "reserved or invalid parameter");
  }
  if (p.action === "add_option") {
    const axes = tree.axes[profile];
    assert(Object.values(tree.axes).some(dict => Object.values(dict).includes(p.axis)),
      "new semantic axis requires design review");
    const spelling = Object.keys(axes).find(name => axes[name] === p.axis);
    assert(!spelling || spelling === field, "reuse the existing spelling for this axis: " + spelling);
    assert(!Object.hasOwn(axes,field) || axes[field] === p.axis, "field belongs to a different axis");
    assert(!branch[selector].includes(field), "parameter already bound; reuse it");
    axes[field] = p.axis;
    if (Object.hasOwn(fields,field)) assert.deepEqual(fields[field],p.type,"existing parameter type conflict");
    else {
      assert(["string","integer","number","boolean"].includes(p.type?.type), "unsupported optional parameter type");
      const checked = {type:p.type.type};
      if (p.type.enum) {
        assert(p.type.type === "string" && Array.isArray(p.type.enum) && p.type.enum.length
          && p.type.enum.every(v => typeof v === "string" && v.length), "invalid option enum");
        checked.enum = sorted(p.type.enum);
      }
      assert.deepEqual(p.type,checked,"expected optional scalar with unique sorted choices");
      fields[field] = checked;
    }
    branch[selector].push(field);
    branch[selector].sort();
  } else if (p.action === "extend_choice") {
    assert(branch[selector].includes(field), "unknown field on this branch");
    const owners = Object.values(tree.productions).flatMap(n =>
      Object.entries(n[profile] ?? {}).filter(([,args]) => args.includes(field)));
    assert.equal(owners.length,1,"shared enum requires joint semantic review across consumers");
    const choices = fields[field].enum;
    assert(Array.isArray(choices) && typeof p.value === "string" && p.value.trim(), "expected an existing string enum");
    assert(!choices.includes(p.value), "choice already present; reuse it");
    choices.push(p.value);
    choices.sort();
  }
  for (const [key,n] of Object.entries(size(tree,profile)))
    assert(n <= base.limits[profile][key], profile + " cumulative " + key + " budget exceeded");
  return tree;
}

// Audit annotations belong to a particular grammar version and do not enter the model schema.
async function review(args) {
  const report = await load(new URL("../../fs-grammar/review.json", import.meta.url));
  const tree = report.grammar ? await load(new URL("../../fs-grammar/" + report.grammar, import.meta.url)) : await load(registry);
  assert.equal(report.base, digest(tree), "review belongs to a different grammar");
  const expected = Object.values(tree.productions).flatMap(node =>
    Object.keys(profiles).flatMap(profile => Object.keys(node[profile] ?? {}).map(w => profile + ":" + w)));
  const covered = report.findings.flatMap(f => f.targets);
  assert.deepEqual(sorted(covered), sorted(expected), "review coverage differs from registered selectors");
  assert.equal(new Set(report.findings.map(f => f.id)).size, report.findings.length, "duplicate finding id");
  const changedSources = [];
  for (const [id,source] of Object.entries(report.sources)) {
    if (!source.sha256) continue;  // Historical server reports are referenced separately.
    const bytes = await readFile(new URL("../../../" + source.path, import.meta.url));
    if (createHash("sha256").update(bytes).digest("hex") !== source.sha256) changedSources.push(id);
  }
  if (!args.length) return {base:report.base, changedSources, productions:Object.keys(tree.productions).length,
    bindings:expected.length, findings:report.findings.length};
  assert.equal(args.length, 2, "expected PROFILE JSON_CALL");
  const [profile, call] = args;
  const argsForCall = JSON.parse(call);
  const current = await load(registry);
  const node = locate(current, profile, argsForCall);
  const reviewedBindings = tree.productions[node.production]?.[profile] ?? {};
  const reviewedSelector = Object.hasOwn(reviewedBindings, node.selector) ? node.selector
    : Object.keys(reviewedBindings).find(old => current.compatibility[profile][old] === node.selector);
  const target = profile + ":" + reviewedSelector;
  const findings = report.findings.filter(f => f.targets.includes(target));
  const ids = new Set(findings.flatMap(f => f.sources.map(s => s.split(":")[0])));
  return {...node, reviewedBase:report.base, reviewedSelector:reviewedSelector ?? null, findings, changedSources:changedSources.filter(id => ids.has(id)),
    sources:Object.fromEntries([...ids].map(id => [id,report.sources[id]]))};
}

async function main([cmd,...args]) {
  if (cmd === "review") {
    console.log(JSON.stringify(await review(args), null, 2));
    return;
  }
  if (cmd === "merge" && args.length === 2) {
    console.log(JSON.stringify(merge(await load(args[0]),await load(args[1])),null,2));
    return;
  }
  if (cmd === "locate" && args.length === 2) {
    console.log(JSON.stringify(locate(await load(registry), args[0], JSON.parse(args[1]))));
    return;
  }
  if (cmd === "verify" && (args.length === 0 || args.length === 3)) {
    const tree = await load(args[0] ?? registry);
    for (const profile of (args.length ? [args[1]] : Object.keys(profiles))) {
      verify(tree,profile,await inspect(profile,args[2],tree));
      const plugin = args[2] ?? fileURLToPath(new URL(profiles[profile].plugin, import.meta.url));
      let dir = dirname(resolve(plugin));
      if (profile === "table" && !existsSync(resolve(dir,"tool_adapter.py"))) dir = dirname(dir);
      execFileSync("python3", ["-IB",fileURLToPath(new URL("./fs_bindings.py",import.meta.url)),
        args[0] ?? fileURLToPath(registry),profile,dir], {stdio:["ignore","ignore","pipe"]});
      console.log(JSON.stringify({profile,base:digest(tree),...size(tree,profile)}));
    }
    return;
  }
  throw Error("usage: fs_grammar.mjs verify [GRAMMAR PROFILE PLUGIN] | merge BASE PROPOSAL | locate PROFILE JSON_CALL | review [PROFILE JSON_CALL]");
}
if (process.argv[1] && pathToFileURL(realpathSync(process.argv[1])).href === import.meta.url)
  main(process.argv.slice(2)).catch(e => {console.error(e.message); process.exitCode=1;});
