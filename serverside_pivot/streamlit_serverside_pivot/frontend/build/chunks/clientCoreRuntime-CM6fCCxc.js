import { b as Fe, r as Ae } from "./index-BnjNEZbf.js";
class E extends Error {
  constructor(t, s = !0) {
    super(`emitter does not support: ${t}`), this.fallbackAllowed = s, this.name = "EmitterUnsupported";
  }
}
const R = "__depth", we = /* @__PURE__ */ new Set(["contains", "not_contains", "starts_with", "ends_with"]), Me = /* @__PURE__ */ new Set(["=", "!=", ...we]), Te = /* @__PURE__ */ new Set(["=", "!=", ">", ">=", "<", "<="]), Be = /* @__PURE__ */ new Set(["integer", "floating", "decimal"]);
function d(e) {
  return `"${String(e).replace(/"/g, '""')}"`;
}
function q(e, t) {
  return `__c${e}__${t}`;
}
function je(e) {
  const t = e.measures.map((n) => n.alias), s = (e.derived || []).map((n) => n.alias), o = [];
  return (e.columnMembers || []).forEach((n, i) => e.measures.forEach((a) => o.push(q(i, a.alias)))), [...t, ...s, ...o];
}
function We(e) {
  const t = [];
  return (e.columnMembers || []).forEach((s, o) => e.measures.forEach((n) => t.push(q(o, n.alias)))), [...e.measures.map((s) => s.alias), ...t];
}
function M(e, t) {
  if (e == null) return "NULL";
  if (typeof e == "boolean") return e ? "TRUE" : "FALSE";
  if (typeof e == "number") {
    if (!Number.isFinite(e)) throw new E(`non-finite number ${e}`);
    return t && t.family === "decimal" ? `CAST('${e}' AS ${t.sqlType})` : String(e);
  }
  if (typeof e == "bigint") return e.toString();
  if (typeof e == "string") {
    const s = `'${e.replace(/'/g, "''")}'`;
    return t && (Be.has(t.family) || t.family === "date" || t.family === "timestamp") ? `CAST(${s} AS ${t.sqlType})` : s;
  }
  throw new E(`literal ${JSON.stringify(e)}`);
}
function B(e, t) {
  return e == null ? `CAST(NULL AS ${t.sqlType})` : `CAST(${M(e, t)} AS ${t.sqlType})`;
}
function z(e, t) {
  if ("conditions" in e) {
    const c = String(e.op).toLowerCase();
    if (c !== "and" && c !== "or") throw new E(`filter group operator ${e.op}`);
    const m = (e.conditions || []).map((A) => z(A, t));
    if (m.length === 0) throw new E("empty filter group");
    return `(${m.join(c === "and" ? " AND " : " OR ")})`;
  }
  const s = String(e.field), o = t[s];
  if (!o) throw new E(`unknown column ${s}`);
  const n = d(s), i = String(e.op), a = e.caseSensitive !== !1, l = e.value;
  if (we.has(i)) {
    if (typeof l != "string") throw new E(`${i} needs a string`);
    const c = a ? n : `lower(${n})`, m = M(a ? l : l.toLowerCase(), void 0), A = {
      contains: `contains(${c}, ${m})`,
      not_contains: `NOT contains(${c}, ${m})`,
      starts_with: `starts_with(${c}, ${m})`,
      ends_with: `ends_with(${c}, ${m})`
    }[i];
    return `(${n} IS NOT NULL AND COALESCE(${A}, FALSE))`;
  }
  if (i === "between") {
    const [c, m] = Array.isArray(l) ? l : [];
    return c == null || m === null || m === void 0 ? "FALSE" : `(${n} IS NOT NULL AND ${n} >= ${M(c, o)} AND ${n} <= ${M(m, o)})`;
  }
  if (Te.has(i))
    return l == null ? "FALSE" : !a && Me.has(i) && typeof l == "string" && o.family === "string" ? `(${n} IS NOT NULL AND lower(${n}) ${i} ${M(l.toLowerCase(), void 0)})` : `(${n} IS NOT NULL AND ${n} ${i} ${M(l, o)})`;
  if (i === "in" || i === "not_in") {
    const c = Array.isArray(l) ? l : [l], m = c.filter((p) => p != null), A = m.length !== c.length, $ = m.map((p) => M(p, o)).join(", ");
    if (i === "in") {
      const p = m.length ? `${n} IN (${$})` : "FALSE";
      return A ? `(${p} OR ${n} IS NULL)` : `(${p})`;
    }
    if (!m.length) return A ? `(${n} IS NOT NULL)` : "TRUE";
    const N = `COALESCE(${n} NOT IN (${$}), FALSE)`;
    return A ? `(${N} AND ${n} IS NOT NULL)` : `(${N} OR ${n} IS NULL)`;
  }
  if (i === "is_empty" || i === "is_not_empty") {
    const c = t[e.field], m = c && c.family === "string" ? `(${n} IS NULL OR trim(${n}) = '')` : `(${n} IS NULL)`;
    return i === "is_empty" ? m : `(NOT ${m})`;
  }
  if (i === "is_null") return `(${n} IS NULL)`;
  if (i === "is_not_null") return `(${n} IS NOT NULL)`;
  throw new E(`operator ${i}`);
}
function _e(e) {
  const t = /^DECIMAL\(\s*(\d+)\s*,\s*(\d+)\s*\)$/i.exec(e.trim());
  return t ? { precision: Number(t[1]), scale: Number(t[2]) } : null;
}
function Le(e, t) {
  return t + Math.min(12, Math.max(0, 38 - e));
}
function Se(e) {
  return `1${"0".repeat(e)}`;
}
function xe(e, t, s) {
  const o = Le(t, s), n = o - s, i = Se(n), a = Se(o), l = `CAST(REPLACE(CAST(SUM(${e}) AS VARCHAR), '.', '') AS HUGEINT)`, c = `CAST(NULLIF(COUNT(${e}), 0) AS HUGEINT)`, m = `ABS(${l})`, A = `divide(${m}, ${c})`, N = `(${`mod(${m}, ${c})`} * CAST('${i}' AS HUGEINT))`, p = `divide(${N}, ${c})`, f = `mod(${N}, ${c})`, h = `(${A} * CAST('${i}' AS HUGEINT) + ${p} + CASE WHEN ${f} * CAST(2 AS HUGEINT) >= ${c} THEN CAST(1 AS HUGEINT) ELSE CAST(0 AS HUGEINT) END)`, C = `(CASE WHEN ${l} < CAST(0 AS HUGEINT) AND ${h} > CAST(0 AS HUGEINT) THEN '-' ELSE '' END)`, y = o === 0 ? `(${C} || CAST(${h} AS VARCHAR))` : `(${C} || CAST(divide(${h}, CAST('${a}' AS HUGEINT)) AS VARCHAR) || '.' || LPAD(CAST(mod(${h}, CAST('${a}' AS HUGEINT)) AS VARCHAR), ${o}, '0'))`;
  return `(CASE WHEN COUNT(${e}) = 0 THEN NULL ELSE CAST(${y} AS DECIMAL(38, ${o})) END)`;
}
function Ge(e, t, s) {
  const o = e.measures.find((a) => a.alias === t);
  if (!o || !o.field) return;
  const n = s[o.field];
  if (!n || n.family !== "decimal") return;
  const i = _e(n.sqlType);
  if (!i) return n;
  if (o.agg === "avg")
    return { family: "decimal", sqlType: `DECIMAL(38, ${Le(i.precision, i.scale)})` };
  if (o.agg === "sum")
    return { family: "decimal", sqlType: `DECIMAL(38, ${i.scale})` };
  if (o.agg === "min" || o.agg === "max") return n;
}
function Ee(e, t, s) {
  const o = (a) => t ? `CASE WHEN ${t} THEN ${d(a)} END` : d(a);
  if (!e.field) {
    if (e.agg !== "count") throw new E(`${e.agg} without a field`);
    return t ? `COUNT(CASE WHEN ${t} THEN 1 END)` : "COUNT(*)";
  }
  const n = o(e.field), i = `CAST(${n} AS DOUBLE)`;
  switch (e.agg) {
    // Typed as Ibis types it: an integer sum is BIGINT (DuckDB would widen it to HUGEINT).
    case "sum":
      return s[e.field] && s[e.field].family === "integer" ? `CAST(SUM(${n}) AS BIGINT)` : `SUM(${n})`;
    case "count":
      return `COUNT(${n})`;
    case "avg": {
      const a = s[e.field], l = a && a.family === "decimal" ? _e(a.sqlType) : null;
      return l ? xe(n, l.precision, l.scale) : `AVG(${n})`;
    }
    case "min":
      return `MIN(${n})`;
    case "max":
      return `MAX(${n})`;
    case "count_distinct":
      return `COUNT(DISTINCT ${n})`;
    case "median":
      return `QUANTILE_CONT(${i}, 0.5)`;
    case "stddev":
      return `STDDEV_SAMP(${i})`;
    case "variance":
      return `VAR_SAMP(${i})`;
    case "percentile":
      if (typeof e.q != "number") throw new E("percentile without q");
      return `QUANTILE_CONT(${i}, ${e.q})`;
    case "weighted_avg": {
      if (!e.weight) throw new E("weighted_avg without a weight");
      const a = o(e.weight), l = `(${n}) IS NOT NULL AND (${a}) IS NOT NULL`, c = `SUM(CASE WHEN ${l} THEN CAST(${n} AS DOUBLE) * CAST(${a} AS DOUBLE) END)`, m = `SUM(CASE WHEN ${l} THEN CAST(${a} AS DOUBLE) END)`;
      return `CASE WHEN COALESCE(${m}, 0) = 0 THEN NULL ELSE ${c} / ${m} END`;
    }
    case "first":
    case "last": {
      if (!e.orderBy) throw new E(`${e.agg} without an order field`);
      const a = o(e.orderBy);
      return `${e.agg.toUpperCase()}(${n} ORDER BY ${a} ASC, ${n} ASC) FILTER (WHERE (${n}) IS NOT NULL AND (${a}) IS NOT NULL)`;
    }
    case "array_agg": {
      if (!e.orderBy) return `ARRAY_AGG(${n} ORDER BY ${n} ASC) FILTER (WHERE (${n}) IS NOT NULL)`;
      const a = o(e.orderBy);
      return `ARRAY_AGG(${n} ORDER BY ${a} ASC, ${n} ASC) FILTER (WHERE (${n}) IS NOT NULL AND (${a}) IS NOT NULL)`;
    }
    default:
      throw new E(`aggregation ${e.agg}`);
  }
}
function X(e, t, s) {
  return e.map((o, n) => t[n] === null || t[n] === void 0 ? `${d(o)} IS NULL` : `${d(o)} IS NOT DISTINCT FROM ${B(t[n], s[o])}`).join(" AND ");
}
function ne(e, t, s, o, n, i = null) {
  const a = (c) => ne(e, c, s, o, n, i), l = t.args;
  switch (t.op) {
    case "null":
      return "CAST(NULL AS DOUBLE)";
    case "num":
      return `CAST(${Number(l[0])} AS DOUBLE)`;
    case "ref": {
      const c = e.measures.find((m) => m.alias === l[0]);
      if (!c) throw new E(`formula over unknown measure ${String(l[0])}`);
      return `CAST(${J(e, c, s, o, n, i)} AS DOUBLE)`;
    }
    case "round":
      return `ROUND(${a(l[0])}, ${Number(l[1])})`;
    case "pow": {
      const c = Number(l[1]);
      let m = a(l[0]);
      return Number.isInteger(c) || (m = `(CASE WHEN ${m} < 0 THEN NULL ELSE ${m} END)`), c < 0 && (m = `(CASE WHEN ${m} = 0 THEN NULL ELSE ${m} END)`), `POWER(${m}, CAST(${c} AS DOUBLE))`;
    }
    case "+":
    case "-":
    case "*":
      return `(${a(l[0])} ${t.op} ${a(l[1])})`;
    case "/":
      return `(CASE WHEN ${a(l[1])} = 0 THEN NULL ELSE ${a(l[0])} / ${a(l[1])} END)`;
    case "neg":
      return `(-${a(l[0])})`;
    case "abs":
      return `ABS(${a(l[0])})`;
    case "ceil":
      return `CEIL(${a(l[0])})`;
    case "floor":
      return `FLOOR(${a(l[0])})`;
    case "trunc":
      return `TRUNC(${a(l[0])})`;
    case "min":
    case "max": {
      const c = l.map(a);
      return `(CASE WHEN ${c.map((m) => `${m} IS NULL`).join(" OR ")} THEN NULL ELSE ${t.op === "min" ? "LEAST" : "GREATEST"}(${c.join(", ")}) END)`;
    }
    default:
      throw new E(`formula operator ${t.op}`);
  }
}
function J(e, t, s, o, n, i = null) {
  if (t.agg === "formula") {
    const f = ne(e, t.expr, s, o, n, i);
    return `(CASE WHEN isnan(${f}) OR isinf(${f}) THEN NULL ELSE ${f} END)`;
  }
  if (t.agg !== "member") return Ee(t, s, o);
  const a = e.unpivot;
  if (!a) throw new E("member aggregation without a measure axis");
  const c = a.members.some((f) => f.agg === "array_agg") ? `${o[a.value].sqlType}[]` : o[a.value].sqlType, m = (e.columns || []).indexOf(a.label), A = i !== null && m >= 0 ? i[m] : void 0;
  if (A !== void 0 && (n = [...n, a.label]), !n.includes(a.label)) return `MIN(CAST(NULL AS ${c}))`;
  const $ = { family: "string", sqlType: "VARCHAR" }, N = A === void 0 ? a.members : a.members.filter((f) => f.label === A);
  if (A !== void 0 && !N.length) return `MIN(CAST(NULL AS ${c}))`;
  const p = N.map((f) => {
    const h = `${d(a.label)} = ${B(f.label, $)}`, C = {
      alias: f.label,
      agg: String(f.agg),
      field: f.field,
      weight: f.weight,
      q: f.q,
      orderBy: f.orderBy
    }, y = s ? `(${h}) AND (${s})` : h;
    if (f.agg === "formula") {
      const O = ne(e, f.expr, y, o, n, i);
      return [h, `CAST((CASE WHEN isnan(${O}) OR isinf(${O}) THEN NULL ELSE ${O} END) AS ${c})`];
    }
    return [h, `CAST(${Ee(C, y, o)} AS ${c})`];
  });
  return A !== void 0 ? p[0][1] : `CASE ${p.map(([f, h]) => `WHEN BOOL_OR(${f}) THEN ${h}`).join(" ")} ELSE CAST(NULL AS ${c}) END`;
}
const W = "[\\t\\n\\f\\r ]*", me = `^${W}([0-9]+(?:\\.[0-9]+)?)${W}([A-Za-z])${W}$`, ke = `^${W}([0-9]{4})-([0-9]{2})-([0-9]{2})${W}$`, pe = `^${W}([A-Za-z]+)[\\t\\n\\f\\r ]+([0-9]{4})${W}$`, Pe = ["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"];
function Ye(e) {
  const t = (p, f) => `NULLIF(regexp_extract(${e}, '${p}', ${f}), '')`, s = `CAST(${t(me, 1)} AS DOUBLE)`, n = `CASE ${`lower(${t(me, 2)})`} WHEN 'd' THEN 1.0 WHEN 'w' THEN 7.0 WHEN 'm' THEN 30.4375 WHEN 'y' THEN 365.25 END`, [i, a, l] = [1, 2, 3].map((p) => `CAST(${t(ke, p)} AS DOUBLE)`), c = `((${i} - 1970.0) * 365.25 + (${a} - 1.0) * 30.4375 + ${l})`, m = `CAST(${t(pe, 2)} AS DOUBLE)`, $ = `CASE ${`substr(lower(${t(pe, 1)}), 1, 3)`} ${Pe.map((p, f) => `WHEN '${p}' THEN ${f + 1}.0`).join(" ")} END`, N = `((${m} - 1970.0) * 365.25 + (${$} - 1.0) * 30.4375)`;
  return `CAST(CASE WHEN ${s} IS NOT NULL AND (${n}) IS NOT NULL THEN ${s} * (${n}) WHEN ${i} IS NOT NULL THEN ${c} WHEN ${N} IS NOT NULL THEN ${N} END AS DOUBLE)`;
}
function Ne(e, t, s, o) {
  const n = e.measures.filter((i) => !s || s.has(i.alias)).map((i) => `${J(e, i, null, t, o)} AS ${d(i.alias)}`);
  return s || (e.columnMembers || []).forEach((i, a) => {
    const l = X(e.columns || [], i, t);
    e.measures.forEach((c) => n.push(
      // a cell fixes its column members (REQ-DIM-006)
      `${J(e, c, l, t, o, i)} AS ${d(q(a, c.alias))}`
    ));
  }), n;
}
function he(e) {
  return JSON.stringify(e);
}
function Ke(e) {
  if (e.subtotals === "none")
    return [.../* @__PURE__ */ new Set([0, e.rows.length])].map((n) => ({ depth: n, keys: e.rows.slice(0, n), visibleParents: null }));
  const t = e.expanded === void 0 || e.expanded === null ? null : e.expanded.map((n) => [...n]), s = t ? new Set(t.map(he)) : null, o = [];
  for (let n = 0; n <= e.rows.length; n++) {
    let i = null;
    t && n > 1 && (i = t.filter((a) => a.length === n - 1 && Array.from({ length: n - 2 }, (l, c) => c + 1).every((l) => s.has(he(a.slice(0, l))))), i.length === 0) || o.push({ depth: n, keys: e.rows.slice(0, n), visibleParents: i });
  }
  return o;
}
function Ve(e, t) {
  const s = `CAST(${t} AS DOUBLE)`, o = `CAST(${e} AS DOUBLE) / NULLIF(${s}, 0)`;
  return `CASE WHEN isfinite(${s}) AND isfinite(${o}) THEN ${o} END`;
}
function V(e, t, s, o) {
  return s.map((n, i) => `${e}.${d(n)} IS NOT DISTINCT FROM ${t}.${d(s[i])}`).join(" AND ");
}
function ge(e, t) {
  return e == null ? t ? "UNBOUNDED PRECEDING" : "UNBOUNDED FOLLOWING" : e === 0 ? "CURRENT ROW" : e < 0 ? `${-e} PRECEDING` : `${e} FOLLOWING`;
}
function oe(e, t) {
  const s = { ...t.columns }, o = [];
  let n = d(t.table);
  (e.categories || []).forEach((l, c) => {
    if (s[l.name]) throw new E(`category ${l.name} collides with a column`);
    const m = [...l.rules.map((f) => f.label), l.fallback];
    let A;
    if (m.every((f) => typeof f == "string")) A = { family: "string", sqlType: "VARCHAR" };
    else if (m.every((f) => typeof f == "number" && Number.isInteger(f))) A = { family: "integer", sqlType: "BIGINT" };
    else if (m.every((f) => typeof f == "number")) A = { family: "floating", sqlType: "DOUBLE" };
    else throw new E(`category ${l.name} mixes label types`);
    const $ = l.rules.map((f) => `WHEN ${z(f.when, s)} THEN ${B(f.label, A)}`), N = $.length ? `CASE ${$.join(" ")} ELSE ${B(l.fallback, A)} END` : B(l.fallback, A), p = `__cat${c}`;
    o.push(`${p} AS (SELECT *, ${N} AS ${d(l.name)} FROM ${n})`), n = p, s[l.name] = A;
  });
  const i = e.unpivot;
  if (i) {
    const l = [i.label, i.value, i.key];
    if (new Set(l).size !== 3 || l.some((f) => !f || s[f]))
      throw new E("measure axis columns collide with a column");
    const c = i.members.filter((f) => f.field !== null && f.field !== void 0);
    c.forEach((f) => {
      if (!s[f.field]) throw new E(`unknown column ${f.field}`);
    });
    const m = new Set(c.map((f) => s[f.field].family)), $ = [...m].every((f) => f === "integer" || f === "floating" || f === "decimal") ? { family: "floating", sqlType: "DOUBLE" } : m.size === 1 ? s[c[0].field] : { family: "string", sqlType: "VARCHAR" }, N = { family: "string", sqlType: "VARCHAR" }, p = i.members.map((f) => {
      const h = f.field === null || f.field === void 0, C = h ? `CAST(NULL AS ${$.sqlType})` : `CAST(${d(f.field)} AS ${$.sqlType})`, y = i.dropNulls && !h ? ` WHERE ${d(f.field)} IS NOT NULL` : "";
      return `SELECT *, ${B(f.label, N)} AS ${d(i.label)}, ${C} AS ${d(i.value)}, CAST(${f.order} AS BIGINT) AS ${d(i.key)} FROM ${n}${y}`;
    });
    o.push(`__axis AS (${p.join(" UNION ALL ")})`), n = "__axis", s[i.label] = N, s[i.value] = $, s[i.key] = { family: "integer", sqlType: "BIGINT" };
  }
  const a = e.ragged;
  if (a) {
    a.fields.forEach((p) => {
      if (!s[p]) throw new E(`unknown column ${p}`);
    });
    const l = s[a.fields[0]], m = a.fields.every((p) => s[p].sqlType === l.sqlType) ? l : l.family === "integer" ? { family: "integer", sqlType: "BIGINT" } : l.family === "floating" ? { family: "floating", sqlType: "DOUBLE" } : l.family === "string" ? { family: "string", sqlType: "VARCHAR" } : (() => {
      throw new E("ragged hierarchy fields of different types");
    })(), A = a.fields.map((p) => {
      const f = d(p), h = [`${f} IS NOT NULL`];
      if (s[p].family === "floating" && h.push(`NOT isnan(${f})`), !a.missing)
        s[p].family === "string" && h.push(`${f} <> ''`);
      else {
        const C = a.missing.filter((y) => y != null && !Number.isNaN(y));
        C.length && h.push(`${f} NOT IN (${C.map((y) => B(y, s[p])).join(", ")})`);
      }
      return `COALESCE(${h.join(" AND ")}, FALSE)`;
    }), $ = A.map((p, f) => A.slice(0, f + 1).map((h) => `CAST(${h} AS BIGINT)`).join(" + ")), N = [];
    a.fields.forEach((p, f) => {
      const h = f + 1, C = a.fields.map((y, O) => `WHEN ${A[O]} AND ${$[O]} = ${h}`);
      N.push(`CASE ${C.map((y, O) => `${y} THEN CAST(${d(a.fields[O])} AS ${m.sqlType})`).join(" ")} END AS ${d(`__rag${h}`)}`), N.push(`CASE ${C.map((y, O) => `${y} THEN CAST(${O} AS BIGINT)`).join(" ")} END AS ${d(`__ragf${h}`)}`), s[`__rag${h}`] = m, s[`__ragf${h}`] = { family: "integer", sqlType: "BIGINT" };
    }), N.push(`${$[$.length - 1]} AS ${d("__ragn")}`), s.__ragn = { family: "integer", sqlType: "BIGINT" }, o.push(`__ragged AS (SELECT *, ${N.join(", ")} FROM ${n})`), n = "__ragged";
  }
  return { ctes: o, relation: n, columns: s };
}
function Je(e, t) {
  const s = e.columns || [];
  if (!s.length) throw new E("column members without column dimensions");
  const o = oe(e, t);
  s.forEach((c) => {
    if (!o.columns[c]) throw new E(`unknown column ${c}`);
  });
  const n = (e.filters || []).map((c) => z(c, o.columns)), i = s.map(d).join(", "), a = s.map((c) => `(${d(c)} IS NULL) ASC, ${d(c)} ASC`).join(", ");
  return `${o.ctes.length ? `WITH ${o.ctes.join(", ")} ` : ""}SELECT DISTINCT ${i} FROM ${o.relation}${n.length ? ` WHERE ${n.join(" AND ")}` : ""} ORDER BY ${a}`;
}
function Ce(e, t) {
  if (t.family === "date") return `strftime(${e}, '%Y-%m-%d')`;
  const s = /WITH TIME ZONE|TIMESTAMPTZ/i.test(t.sqlType), o = s ? `make_timestamp(epoch_us(${e}))` : e, n = `strftime(${o}, '%Y-%m-%dT%H:%M:%S') || CASE WHEN microsecond(${o}) % 1000000 = 0 THEN '' ELSE strftime(${o}, '.%f') END` + (s ? " || '+00:00'" : "");
  return `CASE WHEN ${e} IS NULL THEN NULL ELSE ${n} END`;
}
function qe(e, t, s) {
  const o = oe(e, t), i = Object.keys(t.columns).map(($) => {
    const N = d($), p = t.columns[$];
    return p.family === "date" || p.family === "timestamp" ? `${Ce(N, p)} AS ${N}` : N;
  }), a = s.map(($) => `(${e.rows.map((N, p) => `${d(N)} IS NOT DISTINCT FROM ${B($[p], o.columns[N])}`).join(" AND ")})`), c = [...(e.filters || []).map(($) => z($, o.columns)), `(${a.join(" OR ")})`].join(" AND "), m = o.ctes.length ? `WITH ${o.ctes.join(", ")} ` : "", A = e.rows.map(d).join(", ");
  return `${m}SELECT ${i.join(", ")} FROM ${o.relation} WHERE ${c} QUALIFY COUNT(*) OVER (PARTITION BY ${A}) = 1`;
}
function ze(e, t) {
  var ue;
  const s = oe(e, t), { columns: o } = s, n = e.rows, i = (r) => {
    if (!o[r]) throw new E(`unknown column ${r}`);
  };
  n.forEach(i), (e.columns || []).forEach(i);
  const a = [...s.ctes], l = (e.filters || []).map((r) => z(r, o));
  a.push(`__e0 AS (SELECT * FROM ${s.relation}${l.length ? ` WHERE ${l.join(" AND ")}` : ""})`);
  const c = /* @__PURE__ */ new Map();
  for (const r of e.measureFilters || []) {
    const S = `${r.level}:${r.cells ? 1 : 0}`;
    c.set(S, [...c.get(S) || [], r]);
  }
  const m = [];
  [...c.keys()].sort((r, S) => {
    const [u, g] = r.split(":").map(Number), [w, T] = S.split(":").map(Number);
    return u - w || g - T;
  }).forEach((r) => {
    const S = c.get(r), [u, g] = r.split(":").map(Number), w = n.slice(0, u), T = g ? [...w, ...e.columns || []] : w, L = new Set(S.map((v) => v.measure)), D = S.map((v) => {
      if (!Te.has(v.op)) throw new E(`measure filter ${v.op}`);
      return v.value === null || v.value === void 0 ? "FALSE" : `${d(v.measure)} ${v.op} ${M(v.value, Ge(e, v.measure, o))}`;
    }), b = `__mf${u}${g ? "c" : ""}`, H = d(w[w.length - 1]), K = e.ragged ? `(SELECT * FROM __e0 WHERE ${H} IS NOT NULL)` : "__e0";
    a.push(`${b} AS (SELECT * FROM (SELECT ${T.map(d).join(", ")}, ${Ne(e, o, L, T).join(", ")} FROM ${K} GROUP BY ${T.map(d).join(", ")}) WHERE ${D.join(" AND ")})`);
    const de = `EXISTS (SELECT 1 FROM ${b} g WHERE ${V("e", "g", T)})`;
    m.push(e.ragged ? `(e.${H} IS NULL OR ${de})` : de);
  }), a.push(`__e AS (SELECT * FROM __e0 e${m.length ? ` WHERE ${m.join(" AND ")}` : ""})`);
  const A = e.totals === "all_data" ? "__e0" : "__e", $ = We(e), N = Ke(e), p = {};
  N.forEach((r) => {
    const S = r.keys, u = [];
    if (e.ragged && S.length && u.push(`a.${d(S[S.length - 1])} IS NOT NULL`), e.totals === "all_data" && S.length && u.push(`EXISTS (SELECT 1 FROM __e v WHERE ${V("a", "v", S)})`), r.visibleParents) {
      const L = S.slice(0, -1), D = r.visibleParents.map((b) => `(${b.map((H, K) => B(H, o[L[K]])).join(", ")})`);
      a.push(`__vp${r.depth} (${L.map((b, H) => d(`k${H}`)).join(", ")}) AS (VALUES ${D.join(", ")})`), u.push(`EXISTS (SELECT 1 FROM __vp${r.depth} p WHERE ${L.map((b, H) => `a.${d(b)} IS NOT DISTINCT FROM p.${d(`k${H}`)}`).join(" AND ")})`);
    }
    if (e.subtotals !== "none")
      for (const L of e.collapsed ?? [])
        L.length > 0 && L.length < r.depth && u.push(`NOT (${X(S.slice(0, L.length), L, o)})`);
    const g = `SELECT ${[...S.map(d), ...Ne(e, o, void 0, S)].join(", ")} FROM ${A}${S.length ? ` GROUP BY ${S.map(d).join(", ")}` : ""}`, w = [
      ...n.map((L) => S.includes(L) ? `a.${d(L)}` : `CAST(NULL AS ${o[L].sqlType}) AS ${d(L)}`),
      ...$.map((L) => `a.${d(L)}`),
      `CAST(${r.depth} AS SMALLINT) AS ${R}`
    ], T = `__lvl${r.depth}`;
    p[r.depth] = T, a.push(`${T} AS (SELECT ${w.join(", ")} FROM (${g}) a${u.length ? ` WHERE ${u.join(" AND ")}` : ""})`);
  });
  const f = [...n, ...$, R].map(d).join(", ");
  a.push(`__tree AS (${N.map((r) => `SELECT ${f} FROM ${p[r.depth]}`).join(" UNION ALL ")})`);
  const h = e.sort || [], C = new Map(e.measures.map((r) => [r.alias, r.share])), y = (r) => `(SELECT ${d(r)} FROM ${p[0]})`, O = [...new Set(h.filter((r) => !n.includes(r.field) && C.has(r.field)).map((r) => r.field))];
  let I = "__tree";
  if (O.length) {
    const r = [], S = [];
    for (let u = 1; u <= n.length; u++) {
      const g = p[u];
      O.forEach((w) => {
        const T = d(`__sort${u}_${w}`);
        S.push(g ? `s${u}.${d(w)} AS ${T}` : `NULL AS ${T}`);
      }), g && r.push(`LEFT JOIN ${g} s${u} ON ${V("u", `s${u}`, n.slice(0, u))}`);
    }
    a.push(`__sorted AS (SELECT u.*, ${S.join(", ")} FROM __tree u ${r.join(" ")})`), I = "__sorted";
  }
  const x = h.map((r, S) => ({ s: r, n: S })).filter(({ s: r }) => Array.isArray(r.member));
  if (x.length) {
    const r = [], S = [];
    for (let u = 1; u <= n.length; u++) {
      const g = n.slice(0, u).map(d).join(", "), w = x.map(({ s: T, n: L }) => {
        const D = e.measures.find((K) => K.alias === T.field);
        if (!D) throw new E(`cell sort on unknown measure ${T.field}`);
        const b = d(`__cell${u}_${L}`);
        S.push(`c${u}.${b} AS ${b}`);
        const H = X(e.columns || [], T.member, o);
        return `${J(e, D, H, o, n.slice(0, u), T.member)} AS ${b}`;
      });
      r.push(`LEFT JOIN (SELECT ${g}, ${w.join(", ")} FROM ${A} GROUP BY ${g}) c${u} ON ${V("t", `c${u}`, n.slice(0, u))}`);
    }
    a.push(`__cells AS (SELECT t.*, ${S.join(", ")} FROM ${I} t ${r.join(" ")})`), I = "__cells";
  }
  const P = h.filter((r) => n.includes(r.field) && typeof r.semantic == "string");
  if (P.length) {
    const r = P.map((S) => `${Ye(`t.${d(S.field)}`)} AS ${d(`__key${n.indexOf(S.field) + 1}`)}`);
    a.push(`__semantic AS (SELECT t.*, ${r.join(", ")} FROM ${I} t)`), I = "__semantic";
  }
  const Y = h.filter((r) => n.includes(r.field) && typeof r.by == "string");
  if (Y.length) {
    const r = [], S = [];
    Y.forEach((u) => {
      const g = n.indexOf(u.field) + 1, w = n.slice(0, g).map(d).join(", "), T = d(`__key${g}`);
      S.push(`k${g}.${T} AS ${T}`), r.push(`LEFT JOIN (SELECT ${w}, MIN(${d(u.by)}) AS ${T} FROM ${A} GROUP BY ${w}) k${g} ON ${V("t", `k${g}`, n.slice(0, g))}`);
    }), a.push(`__keyed AS (SELECT t.*, ${S.join(", ")} FROM ${I} t ${r.join(" ")})`), I = "__keyed";
  }
  const U = [], _ = (r, S, u = !!S.desc) => {
    const g = S.absolute ? `abs(${r})` : r;
    U.push(`(${g} IS NULL) ${S.nullsFirst ? "DESC" : "ASC"}`, `${g} ${u ? "DESC" : "ASC"}`);
  }, F = (r, S, u) => {
    const g = Array.isArray(r.member), w = d(`__sort${u}_${r.field}`), T = g ? d(`__cell${u}_${S}`) : w, L = C.get(r.field);
    if (L === void 0 || L === "row" && !g) {
      _(T, r);
      return;
    }
    if (L === "row") {
      _(`CAST(${T} AS DOUBLE) / NULLIF(CAST(${w} AS DOUBLE), 0)`, r);
      return;
    }
    const D = L === "column" && g ? `(SELECT ${J(
      e,
      e.measures.find((b) => b.alias === r.field),
      X(e.columns || [], r.member, o),
      o,
      [],
      r.member
    )} FROM ${A})` : y(r.field);
    r.absolute ? _(`CASE WHEN ${D} <> 0 THEN ${T} END`, r) : (_(`CASE WHEN ${D} > 0 THEN ${T} END`, r), _(`CASE WHEN ${D} < 0 THEN ${T} END`, r, !r.desc));
  };
  if (e.subtotals === "none") {
    const r = n.length;
    U.push(`(CASE WHEN ${R} = 0 THEN 1 ELSE 0 END) ASC`);
    const S = /* @__PURE__ */ new Set();
    h.forEach((u, g) => {
      n.includes(u.field) ? typeof u.by == "string" || typeof u.semantic == "string" ? _(d(`__key${n.indexOf(u.field) + 1}`), u) : (_(d(u.field), u), u.absolute || S.add(u.field)) : F(u, g, r);
    }), n.forEach((u) => {
      S.has(u) || U.push(`(${d(u)} IS NULL) ASC`, `${d(u)} ASC`);
    });
  }
  e.subtotals !== "none" && n.forEach((r, S) => {
    const u = S + 1;
    U.push(`(CASE WHEN ${R} >= ${u} THEN 1 ELSE 0 END) ${e.subtotals === "after" ? "DESC" : "ASC"}`);
    let g = !1;
    h.forEach((w, T) => {
      if (!n.includes(w.field)) F(w, T, u);
      else {
        if (w.field !== r) return;
        typeof w.by == "string" || typeof w.semantic == "string" ? _(d(`__key${u}`), w) : (_(d(r), w), g = !0);
      }
    }), g || U.push(`(${d(r)} IS NULL) ASC`, `${d(r)} ASC`);
  });
  const j = e.derived || [], Ie = n.map((r) => {
    const S = d(r), u = t.columns[r];
    return u && (u.family === "date" || u.family === "timestamp") ? `${Ce(S, u)} AS ${S}` : S;
  }), Re = new Map(e.measures.flatMap(({ alias: r, share: S }) => S ? [r, ...(e.columnMembers || []).map((g, w) => q(w, r))].map((g) => [g, S === "row" ? d(r) : y(S === "column" ? g : r)]) : [])), Ue = je(e).map((r) => {
    const S = Re.get(r);
    return S === void 0 ? d(r) : `${Ve(d(r), S)} AS ${d(r)}`;
  }), se = [...Ie, ...Ue, d(R)].join(", "), G = e.window || {};
  if (G.parent !== void 0 && G.parent !== null) throw new E("a children window");
  const ie = Number(G.offset || 0), ee = G.limit === null || G.limit === void 0 ? null : Number(G.limit), re = `${ee !== null ? ` LIMIT ${ee}` : ""}${ie || ee !== null ? ` OFFSET ${ie}` : ""}`, ae = U.length ? U.join(", ") : "1";
  if (!j.length) {
    if ((ue = e.resultFilters) != null && ue.length) throw new E("result filters require a derived measure");
    return `WITH ${a.join(`,
`)}
SELECT ${se} FROM ${I} ORDER BY ${ae}${re}`;
  }
  const De = n.map((r, S) => `CASE WHEN ${R} > ${S + 1} THEN ${d(r)} ELSE NULL END AS ${d(`__p${S}`)}`);
  a.push(`__ordered AS (SELECT *, ROW_NUMBER() OVER (ORDER BY ${ae}) AS __ord, ${[...De, "0 AS __one"].join(", ")} FROM ${I})`);
  const le = [...new Set(j.filter((r) => r.func === "percent_of_total").map((r) => r.of))];
  let ce = "__ordered o";
  le.length && (a.push(`__gt AS (SELECT ${le.map((r) => `${d(r)} AS ${d(`__gt_${r}`)}`).join(", ")} FROM __ordered WHERE ${R} = 0)`), ce = "__ordered o CROSS JOIN __gt");
  const $e = [R, ...n.map((r, S) => d(`__p${S}`))].join(", "), He = j.map((r) => {
    const S = d(r.of);
    switch (r.func) {
      case "ratio": {
        const u = d(String(r.of2)), g = r.nullValue === null || r.nullValue === void 0 ? "CAST(NULL AS DOUBLE)" : `CAST(${r.nullValue} AS DOUBLE)`;
        return `CASE WHEN ${u} IS NULL OR ${u} = 0 THEN ${g} ELSE CAST(${S} AS DOUBLE) / CAST(${u} AS DOUBLE) END`;
      }
      case "percent_of_total": {
        const u = d(`__gt_${r.of}`);
        return `CASE WHEN ${u} IS NULL OR ${u} = 0 THEN CAST(NULL AS DOUBLE) ELSE CAST(${S} AS DOUBLE) / CAST(${u} AS DOUBLE) END`;
      }
      case "percent_of_parent": {
        const u = [
          `p.${R} = o.${R} - 1`,
          ...n.map((g, w) => `p.${d(g)} IS NOT DISTINCT FROM o.${d(`__p${w}`)}`)
        ].join(" AND ");
        return `CAST(${S} AS DOUBLE) / NULLIF(CAST((SELECT p.${S} FROM __ordered p WHERE ${u}) AS DOUBLE), 0)`;
      }
      case "rank":
      case "dense_rank": {
        const u = r.func === "rank" ? "RANK" : "DENSE_RANK", g = r.desc === !1 ? "ASC" : "DESC";
        return `CASE WHEN ${S} IS NULL THEN NULL ELSE CAST(${u}() OVER (PARTITION BY ${$e} ORDER BY (${S} IS NULL) ASC, ${S} ${g}) AS BIGINT) END`;
      }
      case "cumulative":
      case "moving_avg": {
        const [u, g] = r.frame ? [r.frame[0], r.frame[1]] : [null, 0], w = `ROWS BETWEEN ${ge(u, !0)} AND ${ge(g, !1)}`;
        return `${r.func === "cumulative" ? `SUM(${S})` : `AVG(CAST(${S} AS DOUBLE))`} OVER (PARTITION BY ${$e} ORDER BY __ord ${w})`;
      }
      default:
        throw new E(`derived measure ${r.func}`);
    }
  });
  a.push(`__derived AS (SELECT o.*, ${j.map((r, S) => `${He[S]} AS ${d(r.alias)}`).join(", ")} FROM ${ce})`);
  const fe = (e.resultFilters || []).map(({ field: r, op: S, value: u }) => {
    if (!n.length || !["=", "!=", "<", "<=", ">", ">="].includes(S) || typeof u != "number" || C.get(r) || !Number.isFinite(u) || Math.abs(u) > Number.MAX_SAFE_INTEGER)
      throw new E("invalid result filter");
    return `${d(r)} ${S === "!=" ? "<>" : S} ${M(u, void 0)}`;
  }), ve = fe.length ? ` WHERE ${R} <> ${n.length} OR (${fe.join(" AND ")})` : "";
  return `WITH ${a.join(`,
`)}
SELECT ${se} FROM __derived${ve} ORDER BY __ord${re}`;
}
const Xe = {
  sum: "sum",
  avg: "avg",
  mean: "avg",
  min: "min",
  max: "max",
  count: "count",
  count_distinct: "count_distinct",
  distinct_count: "count_distinct",
  median: "median",
  stddev: "stddev",
  variance: "variance",
  percentile: "percentile",
  weighted_avg: "weighted_avg",
  wavg: "weighted_avg",
  weighted_mean: "weighted_avg",
  first: "first",
  last: "last",
  // REQ-AGG-008: need an order field
  array_agg: "array_agg"
  // REQ-AGG-009: ordered by its order field when given, else by value
}, Qe = {
  rank: "rank",
  dense_rank: "dense_rank",
  cumulative: "cumulative",
  running_avg: "moving_avg",
  moving_avg: "moving_avg",
  percent_of_parent: "percent_of_parent"
}, Ze = {
  eq: "=",
  equals: "=",
  "=": "=",
  ne: "!=",
  not_eq: "!=",
  not_equals: "!=",
  "!=": "!=",
  gt: ">",
  ">": ">",
  gte: ">=",
  ">=": ">=",
  lt: "<",
  "<": "<",
  lte: "<=",
  "<=": "<=",
  in: "in",
  set: "in",
  not_in: "not_in",
  notin: "not_in",
  between: "between",
  contains: "contains",
  not_contains: "not_contains",
  notcontains: "not_contains",
  starts_with: "starts_with",
  startswith: "starts_with",
  ends_with: "ends_with",
  endswith: "ends_with",
  is_null: "is_null",
  isnull: "is_null",
  is_not_null: "is_not_null",
  isnotnull: "is_not_null"
}, et = "__null__";
function tt(e) {
  if (!Number.isFinite(e)) throw new E("non-finite float in a path");
  if (e === 0) return Object.is(e, -0) ? "-0.0" : "0.0";
  const [t, s] = e.toExponential().split("e"), o = Number(s), n = t.startsWith("-"), i = t.replace("-", "").replace(".", "");
  let a;
  if (o >= -4 && o < 16)
    if (o >= 0) {
      const l = i.slice(0, o + 1).padEnd(o + 1, "0"), c = i.slice(o + 1);
      a = `${l}.${c || "0"}`;
    } else
      a = `0.${"0".repeat(-o - 1)}${i}`;
  else {
    const l = i.length > 1 ? `${i[0]}.${i.slice(1)}` : i, c = Math.abs(o) < 10 ? `0${Math.abs(o)}` : String(Math.abs(o));
    a = `${l}e${o < 0 ? "-" : "+"}${c}`;
  }
  return n ? `-${a}` : a;
}
function nt(e, t) {
  let s, o;
  if (e == null)
    s = "none", o = null;
  else if (typeof e == "boolean")
    s = "bool", o = e;
  else if (typeof e == "bigint")
    s = "int", o = e.toString();
  else if (typeof e == "number")
    t === "integer" ? (s = "int", o = String(Math.trunc(e))) : (s = "float", o = tt(e));
  else if (typeof e == "string")
    s = t === "date" ? "date" : t === "timestamp" ? "datetime" : "str", o = e;
  else
    throw new E(`path value of type ${typeof e}`);
  return `{"type":${JSON.stringify(s)},"value":${JSON.stringify(o)},"version":1}`;
}
function ye(e, t) {
  return `[${e.map((s, o) => JSON.stringify(nt(s, t[o]))).join(",")}]`;
}
function Q(e, t, s) {
  if (e == null || e === et) return null;
  if (t.family === "integer" || t.family === "floating" || t.family === "decimal") {
    if (typeof e == "number") return e;
    const o = typeof e == "string" && e.trim() !== "" ? Number(e) : NaN;
    if (!Number.isFinite(o)) throw new E(`${s}: non-numeric value for a numeric column`);
    if (t.family === "integer" && !Number.isInteger(o)) throw new E(`${s}: fractional value for an integer column`);
    return o;
  }
  if (t.family === "string") {
    if (typeof e != "string") throw new E(`${s}: non-text value for a text column`);
    return e;
  }
  if ((t.family === "date" || t.family === "timestamp") && typeof e == "string" || t.family === "boolean" && typeof e == "boolean") return e;
  throw new E(`${s}: ${t.family} column`);
}
function ot(e, t, s) {
  const o = String(t.type || "").trim().toLowerCase(), n = t.caseSensitive !== !1;
  if (o === "empty" || o === "blank" || o === "not_empty" || o === "not_blank") {
    if (s.family !== "string") throw new E(`${o} on a ${s.family} column`);
    const l = { op: "or", conditions: [{ field: e, op: "is_null" }, { field: e, op: "=", value: "" }] };
    return o.startsWith("not") ? { op: "and", conditions: [{ field: e, op: "is_not_null" }, { field: e, op: "!=", value: "" }] } : l;
  }
  const i = Ze[o];
  if (!i) throw new E(`filter clause ${o}`);
  if (i === "is_null" || i === "is_not_null") return { field: e, op: i };
  if (i === "in" || i === "not_in") {
    const l = (Array.isArray(t.values) ? t.values : Array.isArray(t.value) ? t.value : [t.value]).map((c) => Q(c, s, `filter ${e}`));
    return { field: e, op: i, value: l };
  }
  if (i === "between") {
    const l = Array.isArray(t.values) ? t.values : Array.isArray(t.value) ? t.value : [];
    if (l.length !== 2) throw new E("between needs two values");
    return { field: e, op: i, value: l.map((c) => Q(c, s, `filter ${e}`)) };
  }
  if (i === "contains" || i === "not_contains" || i === "starts_with" || i === "ends_with") {
    if (s.family !== "string" || typeof t.value != "string") throw new E(`${i} on a non-text value`);
    return { field: e, op: i, value: t.value, caseSensitive: n };
  }
  const a = Q(t.value, s, `filter ${e}`);
  if (a === null) throw new E(`comparison ${i} with NULL on ${e}`);
  return { field: e, op: i, value: a, ...s.family === "string" ? { caseSensitive: n } : {} };
}
function st(e, t) {
  const s = t[e.field];
  if (!s) throw new E(`filter on unknown column ${e.field}`);
  const o = e.clauses.map((n) => ot(e.field, n, s));
  if (o.length === 0) throw new E("empty filter");
  return o.length === 1 ? o[0] : { op: e.operator === "OR" ? "or" : "and", conditions: o };
}
function te(e, t, s) {
  const o = Xe[String(e.agg || "").toLowerCase()];
  if (!o) throw new E(`aggregation ${e.agg}`);
  if (!s[e.field]) throw new E(`measure on unknown column ${e.field}`);
  const n = { alias: t, agg: o, field: e.field };
  if (o === "weighted_avg") {
    if (!e.weightField || !s[e.weightField]) throw new E("weighted_avg without a known weight");
    n.weight = e.weightField;
  }
  if (o === "first" || o === "last") {
    if (!e.orderBy || !s[e.orderBy]) throw new E(`${o} without a known order field`);
    n.orderBy = e.orderBy;
  }
  if (o === "array_agg" && e.orderBy) {
    if (!s[e.orderBy]) throw new E("array_agg over an unknown order field");
    n.orderBy = e.orderBy;
  }
  if (o === "percentile") {
    const i = e.percentile === void 0 ? 0.5 : Number(e.percentile);
    if (!(i >= 0 && i <= 1)) throw new E("percentile outside [0, 1]");
    n.q = i;
  }
  return n;
}
function it(e, t) {
  return ["min", "max", "first", "last"].includes(e.agg) ? ["integer", "floating", "decimal"].includes(t[String(e.field)].family) : e.agg !== "array_agg";
}
function rt(e, t, s) {
  const o = e.length === 1 ? Ae(e[0]) : void 0, n = o ?? e;
  return !n.length || n.length >= t.length ? [] : n.map((i, a) => {
    const l = s[t[a]];
    if (!o && i === "null") throw new E('ambiguous "null" label in an expanded path (send rowKey)');
    return o && l.family === "string" ? i : Q(i, l, "expanded path");
  });
}
function Oe(e, t) {
  if (e.kind !== "data" && e.kind !== "export") throw new E(`request kind ${e.kind}`);
  if (e.viewMode !== "pivot") throw new E(`view mode ${e.viewMode}`);
  if (e.layoutMode === "tabular") throw new E("tabular layout");
  if (e.showSubtotalFooters) throw new E("subtotal footers");
  if (e.groupAllowUnbalanced) throw new E("unbalanced grouping");
  if (e.customDimensions.length) throw new E("custom dimensions");
  if (e.measureAxis.placement === "rows") throw new E("measures on rows");
  const s = e.sortOptions || {};
  if (s.nulls && s.nulls !== "last" || s.columnSortBy || Object.values(s.fieldOptions || {}).some(($) => $ && ($.sortType || $.sortKeyField || $.absoluteSort)) || Object.values(s.columnOptions || {}).some(($) => $ && ($.sortType || $.sortKeyField || $.absoluteSort)))
    throw new E("sort options");
  e.rowFields.forEach(($) => {
    if (!t[$]) throw new E(`row field ${$}`);
  }), e.colFields.forEach(($) => {
    if (!t[$]) throw new E(`column field ${$}`);
  });
  const o = [], n = [];
  for (const $ of e.valConfigs) {
    if ($.agg === "formula" || $.formula) throw new E("formula measures");
    const N = $.id || `${$.field}_${$.agg}`;
    if ($.share) {
      const f = te($, N, t);
      o.push(it(f, t) ? { ...f, share: $.share } : f);
      continue;
    }
    const p = $.windowFn ? Qe[String($.windowFn).toLowerCase()] : void 0;
    if ($.windowFn && !p) throw new E(`window function ${$.windowFn}`);
    if (p) {
      if (e.colFields.length) throw new E("window measures with column pivot");
      o.push(te($, `__base_${N}`, t)), n.push({ alias: N, func: p, of: `__base_${N}` });
    } else
      o.push(te($, N, t));
  }
  if (!o.length) throw new E("no measures");
  const i = new Set(o.map(($) => $.alias)), a = [];
  for (const $ of e.sorting) {
    if ($.sortKeyField || $.sortType && $.tenors !== "asked") throw new E("sort type");
    const N = !!$.tenors && e.rowFields.includes($.id) && t[$.id].family === "string";
    if ($.tenors === "asked" && !N) throw new E(`tenors of ${$.id}`);
    if (N && $.absoluteSort) throw new E("tenors with an absolute sort");
    if (e.rowFields.includes($.id) || i.has($.id)) {
      if (i.has($.id) && e.colFields.length) throw new E("measure sort with column pivot");
      a.push({
        field: $.id,
        desc: !!$.desc,
        ...N ? { semantic: "tenor" } : {},
        ...$.absoluteSort ? { absolute: !0 } : {}
      });
    } else
      throw new E(`sort by ${$.id}`);
  }
  if (e.expandedAmbiguous) throw new E("expanded path with an empty or NULL member (send rowKey)");
  const l = ($) => $.map((N) => rt(N, e.rowFields, t)).filter((N) => N.length > 0), c = e.expandedAll ? null : l(e.expandedPaths), m = e.expandedAll ? l(e.collapsedPaths) : [];
  return { query: {
    dataset: e.table,
    rows: [...e.rowFields],
    measures: o,
    filters: e.filters.map(($) => st($, t)),
    sort: a,
    totals: "visible",
    expanded: c,
    ...m != null && m.length ? { collapsed: m } : {},
    columns: [...e.colFields],
    columnMembers: [],
    derived: n
  }, families: e.rowFields.map(($) => t[$].family) };
}
function at(e) {
  return e.map((t) => t == null ? "null" : String(t)).join("_");
}
function k(e) {
  if (typeof e == "bigint") {
    const t = Number(e);
    if (!Number.isSafeInteger(t)) throw new E("integer result beyond 2^53", !1);
    return t;
  }
  return e;
}
function lt(e) {
  return e.map((t) => t == null ? "" : String(t)).join("|||");
}
function ct(e, t) {
  return t === "timestamp" && typeof e == "string" ? e.replace("T", " ") : e;
}
function $t(e, t, s) {
  const { query: o, families: n } = t, i = o.rows, a = o.columnMembers || [], l = a.map(at);
  if (new Set(l).size !== l.length) throw new E("ambiguous pivot column labels");
  const c = e.valConfigs.map((p) => p.id || `${p.field}_${p.agg}`), m = e.expandedAll ? null : new Set(e.expandedPaths.map((p) => p.join("|||"))), A = new Set(e.collapsedPaths.map((p) => p.join("|||"))), $ = [];
  let N = null;
  for (const p of s) {
    const f = Number(k(p[R])), h = i.slice(0, f).map((_) => k(p[_])), C = {};
    if (a.length ? (a.forEach((_, F) => o.measures.forEach((j) => {
      C[`${l[F]}_${j.alias}`] = k(p[q(F, j.alias)]);
    })), o.measures.forEach((_) => {
      C[`__RowTotal__${_.alias}`] = k(p[_.alias]);
    })) : c.forEach((_) => {
      C[_] = k(p[_]);
    }), f === 0) {
      i.length === 0 && $.push({ ...C, _id: "All", _path: "All", _rowKey: "[]", depth: 0, _has_children: !1, _is_expanded: !1 }), N = {
        ...C,
        _id: "Grand Total",
        _path: "__grand_total__",
        _rowKey: "[]",
        depth: 0,
        _isTotal: !0,
        __isGrandTotal__: !0,
        _has_children: !1,
        _is_expanded: !1,
        ...i.length ? { [i[0]]: "Grand Total" } : {}
      };
      continue;
    }
    const y = h.map((_, F) => ct(_, n[F])), O = lt(y), I = f < i.length, x = y[f - 1], P = Fe(h.map((_) => _ == null ? null : String(_))), Y = Ae(P) ? P : O, U = {
      ...C,
      _id: x == null ? "null" : String(x),
      _path: O,
      _rowKey: ye(h, n),
      _pathFields: i.slice(0, f),
      depth: f - 1,
      _has_children: I,
      _is_expanded: I && (m === null ? !A.has(Y) : m.has(Y))
    };
    i.slice(0, f).forEach((_, F) => {
      U[_] = h[F];
    }), $.push(U);
  }
  return e.includeGrandTotal || e.showGrandTotal || (N = null), { rows: $, grandTotalRow: N, colCombinations: l };
}
function Z(e) {
  const t = e;
  if (!t || typeof t.toArray != "function") throw new E("connection returned no Arrow table");
  return t.toArray().map((s) => {
    const o = s;
    return typeof o.toJSON == "function" ? o.toJSON() : s;
  });
}
const ft = [
  [/^(VARCHAR|TEXT|STRING|CHAR|BPCHAR)/, "string"],
  [/^(TINYINT|SMALLINT|INTEGER|BIGINT|HUGEINT|UTINYINT|USMALLINT|UINTEGER|UBIGINT|INT)/, "integer"],
  [/^(FLOAT|DOUBLE|REAL)/, "floating"],
  [/^DECIMAL/, "decimal"],
  [/^BOOL/, "boolean"],
  [/^DATE$/, "date"],
  [/^TIMESTAMP/, "timestamp"]
];
function ut(e) {
  const t = e.toUpperCase(), s = ft.find(([o]) => o.test(t));
  return s ? s[1] : "other";
}
async function be(e, t) {
  const s = Z(await e.query(`DESCRIBE ${'"' + t.replace(/"/g, '""') + '"'}`)), o = {};
  for (const n of s) {
    const i = String(n.column_type);
    o[String(n.column_name)] = { sqlType: i, family: ut(i) };
  }
  return o;
}
async function St(e, t, s) {
  const o = await be(t, s), n = Oe(e, o), i = { table: s, columns: o };
  if (n.query.columns && n.query.columns.length) {
    const l = Z(await t.query(Je(n.query, i)));
    n.query.columnMembers = l.map((c) => (n.query.columns || []).map((m) => k(c[m])));
  }
  const a = ze(n.query, i);
  return { ...$t(e, n, Z(await t.query(a))), sql: a };
}
async function Et(e, t, s) {
  const o = s.filter((c) => !c._isTotal && !c._has_children && typeof c._rowKey == "string" && Array.isArray(c._pathFields) && c._pathFields.length === e.rowFields.length), n = /* @__PURE__ */ new Map();
  if (!e.rowFields.length || !o.length) return n;
  const i = await be(t, e.table), { query: a, families: l } = Oe(e, i);
  for (let c = 0; c < o.length; c += 64) {
    const m = o.slice(c, c + 64).map(($) => a.rows.map((N) => $[N])), A = qe(a, { table: e.table, columns: i }, m);
    for (const $ of Z(await t.query(A))) {
      const N = Object.fromEntries(Object.entries($).map(([f, h]) => typeof h == "bigint" ? [f, Number.isSafeInteger(Number(h)) ? Number(h) : String(h)] : [f, h])), p = ye(a.rows.map((f) => N[f]), l);
      n.set(p, N);
    }
  }
  return n;
}
export {
  E as EmitterUnsupported,
  ye as canonicalPath,
  nt as canonicalScalar,
  be as describeColumns,
  ut as familyOf,
  Oe as planToQuery,
  tt as pythonFloatRepr,
  Et as readClientSourceRows,
  St as runClientCore,
  $t as shapeRows
};
