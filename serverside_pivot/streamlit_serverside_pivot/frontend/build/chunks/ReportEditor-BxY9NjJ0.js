import { aG as gl, b6 as vl, x as l, I as S, b7 as jl, T as X, aL as Je, aI as Sl, ar as M, b8 as wl, u as Cl } from "./index-BnjNEZbf.js";
import { a as u } from "./charts-DthW1Q8W.js";
const ne = () => `r${Date.now().toString(36)}${Math.random().toString(36).slice(2, 6)}`, qe = [
  { value: "eq", label: "Equals" },
  { value: "not_eq", label: "Not equals" },
  { value: "in", label: "In list" },
  { value: "not_in", label: "Not in list" },
  { value: "contains", label: "Contains" },
  { value: "not_contains", label: "Does not contain" },
  { value: "gt", label: "Greater than" },
  { value: "gte", label: "Greater or equal" },
  { value: "lt", label: "Less than" },
  { value: "lte", label: "Less or equal" }
], de = /* @__PURE__ */ new Set(["in", "not_in"]), kl = {
  eq: "=",
  not_eq: "!=",
  in: "in",
  not_in: "not in",
  contains: "contains",
  not_contains: "not contains",
  gt: ">",
  gte: ">=",
  lt: "<",
  lte: "<="
}, Al = /* @__PURE__ */ new Set([
  "depth",
  "_id",
  "_path",
  "_levelLabel",
  "_levelField",
  "_pathFields",
  "_has_children",
  "_is_expanded",
  "__col_schema"
]), _ = "default", me = "branch:", Ye = ["", "solid", "dashed", "dotted", "double"], Ze = (e = "") => ({ _id: ne(), field: e, operator: "eq", value: "", values: [] }), Re = () => ({ op: "AND", clauses: [] }), ml = () => ({ _id: ne(), label: "", condition: Re(), child: null }), ve = (e = {}) => {
  const t = e && typeof e == "object" ? e : {}, n = Number(t.indent), o = Number(t.borderWidth), r = typeof t.borderStyle == "string" && Ye.includes(t.borderStyle) ? t.borderStyle : "";
  return {
    indent: Number.isFinite(n) && n >= 0 ? Math.floor(n) : "",
    bold: t.bold === !0,
    showSubtotal: t.showSubtotal !== !1,
    rowColor: typeof t.rowColor == "string" ? t.rowColor : "",
    labelPrefix: typeof t.labelPrefix == "string" ? t.labelPrefix : "",
    labelSuffix: typeof t.labelSuffix == "string" ? t.labelSuffix : "",
    numberFormat: typeof t.numberFormat == "string" ? t.numberFormat : "",
    borderStyle: r,
    borderColor: typeof t.borderColor == "string" ? t.borderColor : "",
    borderWidth: Number.isFinite(o) && o > 0 ? Math.floor(o) : ""
  };
}, J = (e = "") => ({
  _id: ne(),
  field: e,
  label: "",
  topN: null,
  sortBy: null,
  sortDir: "desc",
  sortAbs: !1,
  filters: null,
  format: ve(),
  defaultChild: null,
  branches: []
}), $l = (e) => !e || typeof e.field != "string" || !e.field ? null : {
  _id: typeof e._id == "string" ? e._id : ne(),
  field: e.field,
  operator: qe.some((t) => t.value === e.operator) ? e.operator : "eq",
  value: e.value !== void 0 && e.value !== null ? String(e.value) : "",
  values: Array.isArray(e.values) ? e.values.map(String).filter(Boolean) : []
}, Ie = (e) => ({
  op: e && e.op === "OR" ? "OR" : "AND",
  clauses: Array.isArray(e && e.clauses) ? e.clauses.map($l).filter(Boolean) : []
}), $e = (e) => !e || typeof e != "object" ? null : {
  _id: typeof e._id == "string" ? e._id : ne(),
  label: typeof e.label == "string" ? e.label : "",
  condition: Ie(e.condition),
  sourceRowPath: Array.isArray(e.sourceRowPath) ? e.sourceRowPath.map(String).filter(Boolean) : [],
  sourcePathFields: Array.isArray(e.sourcePathFields) ? e.sourcePathFields.map(String).filter(Boolean) : [],
  child: e.child ? H(e.child) : null
};
function H(e) {
  if (!e || typeof e != "object") return null;
  let t = Array.isArray(e.branches) ? e.branches.map($e).filter(Boolean) : [];
  t.length === 0 && e.childrenByValue && typeof e.childrenByValue == "object" && (t = Object.entries(e.childrenByValue).filter(([o]) => o).map(([o, r]) => $e({
    label: o,
    condition: { op: "AND", clauses: [{ field: e.field || "", operator: "eq", value: o, values: [] }] },
    child: r
  })).filter(Boolean));
  const n = e.filters && typeof e.filters == "object" ? Ie(e.filters) : null;
  return {
    _id: typeof e._id == "string" ? e._id : ne(),
    field: typeof e.field == "string" ? e.field : "",
    label: typeof e.label == "string" ? e.label : "",
    topN: Number.isFinite(Number(e.topN)) && Number(e.topN) > 0 ? Math.floor(Number(e.topN)) : null,
    sortBy: typeof e.sortBy == "string" && e.sortBy.trim() ? e.sortBy.trim() : null,
    sortDir: e.sortDir === "asc" ? "asc" : "desc",
    sortAbs: e.sortAbs === !0,
    filters: n && n.clauses.length > 0 ? n : null,
    format: ve(e.format),
    defaultChild: e.defaultChild ? H(e.defaultChild) : null,
    branches: t
  };
}
const Pe = (e) => `${me}${e}`, Se = (e) => {
  if (typeof e != "string" || !e.startsWith(me)) return -1;
  const t = parseInt(e.slice(me.length), 10);
  return Number.isFinite(t) ? t : -1;
}, Bl = (e, t) => {
  const n = new Set(
    (t || []).filter(
      /** @param {any} [config] @returns {any} */
      (o) => o && o.field && o.agg
    ).flatMap(
      /** @param {any} [config] @returns {any} */
      (o) => o.agg === "formula" ? [o.field] : [`${o.field}_${o.agg}`, Je(o)]
    )
  );
  return (e || []).filter(
    /** @param {any} [field] @returns {any} */
    (o) => o && typeof o == "string" && !Al.has(o) && (!o.startsWith("_") || Sl(o)) && !n.has(o)
  );
}, Fl = (e) => {
  const t = [
    { value: "", label: "(default)" },
    { value: "__field__", label: "Field value (A→Z / Z→A)" }
  ];
  return (e || []).forEach(
    /** @param {any} [config] @returns {any} */
    (n) => {
      if (!n || !n.field || !n.agg) return;
      const o = n.agg === "formula" ? n.field : `${n.field}_${n.agg}`, r = t.some((a) => a.value === o) ? Je(n) : o, i = n.agg === "formula" ? n.label || M(n.field) : `${M(n.field)} (${wl(n.agg, n.weightField)})`;
      t.push({ value: r, label: i });
    }
  ), t;
}, we = (e) => !e || !e.clauses || e.clauses.length === 0 ? "No filter" : e.clauses.map(
  /** @param {any} [clause] @returns {any} */
  (t) => {
    const n = M(t.field), o = kl[t.operator] || t.operator;
    if (de.has(t.operator)) {
      const r = t.values.slice(0, 3), i = t.values.length > 3 ? ` +${t.values.length - 3}` : "";
      return `${n} ${o} [${r.join(", ")}${i}]`;
    }
    return `${n} ${o} ${t.value || "..."}`;
  }
).join(` ${e.op} `), Xe = (e, t) => {
  if (!e) return "";
  const n = (t || []).find(
    /** @param {any} [item] @returns {any} */
    (o) => o.value === e
  );
  return n ? n.label : M(e);
}, Qe = (e) => e ? e.label && e.label.trim() ? e.label.trim() : e.field ? M(e.field) : "Select field" : "Select field", Dl = (e) => !e || !e.field ? !1 : de.has(e.operator) ? Array.isArray(e.values) && e.values.length > 0 : e.value !== void 0 && e.value !== null && String(e.value).trim() !== "", Be = (e) => !!(e && Array.isArray(e.clauses) && e.clauses.length > 0) && e.clauses.every(Dl), Ve = (e, t) => {
  if (!Be(e) || !Array.isArray(t) || t.length === 0) return !0;
  const n = t.filter((r) => r && typeof r == "object" && !r._isTotal && !r._isOther);
  return n.some(
    /** @param {any} [row] @returns {any} */
    (r) => e.clauses.every(
      /** @param {any} [clause] @returns {any} */
      (i) => Object.prototype.hasOwnProperty.call(r, i.field)
    )
  ) ? n.some(
    /** @param {any} [row] @returns {any} */
    (r) => Cl(e, (i) => r[i])
  ) : !0;
}, Rl = (e, t) => {
  if (!Array.isArray(e) || e.length === 0 || !Array.isArray(t) || t.length === 0) return !0;
  const n = e.map(String).join("|||");
  return t.some((o) => o && typeof o == "object" && o._path === n);
}, Ke = (e, {
  allFields: t = [],
  valConfigs: n = [],
  data: o = []
} = {}) => {
  const r = [], i = [], a = (n || []).some(
    /** @param {any} [config] @returns {any} */
    (h) => h && h.field && h.agg
  ), f = new Set(Array.isArray(t) ? t : []), C = Array.isArray(o) ? o : [], b = (h, D, A = /* @__PURE__ */ new Set(), R = /* @__PURE__ */ new Map()) => {
    if (!h) return;
    const d = h._id || `${D}:${h.field || ""}`;
    if (A.has(d)) {
      r.push(`Circular row override detected at ${D}.`);
      return;
    }
    const j = new Set(A);
    j.add(d), h.field ? f.size > 0 && !f.has(h.field) && r.push(`Field "${M(h.field)}" at ${D} is no longer available.`) : r.push(`Missing field at ${D}.`);
    const w = Qe(h), y = w.toLowerCase();
    R.has(y) && r.push(`Duplicate header "${w}" at ${D}; already used at ${R.get(y)}.`);
    const I = new Map(R).set(y, D);
    h.topN && !a && r.push(`Top-N at ${D} needs at least one measure selected.`), h.filters && !Be(h.filters) ? r.push(`Level filter at ${D} has incomplete rules.`) : h.filters && !Ve(h.filters, C) && i.push(`Level filter at ${D} does not match any loaded rows.`), h.defaultChild && b(h.defaultChild, `${D} > Default children`, j, I), (h.branches || []).forEach(
      /** @param {any} [branch] @param {any} [index] @returns {any} */
      (F, x) => {
        const g = F.label && F.label.trim() ? F.label.trim() : `Row override ${x + 1}`, W = `${D} > ${g}`;
        Be(F.condition) ? Ve(F.condition, C) || i.push(`Row override "${g}" does not match any loaded rows.`) : r.push(`Row override "${g}" needs a complete row rule.`), Array.isArray(F.sourcePathFields) && F.sourcePathFields.length > 0 && F.sourcePathFields[F.sourcePathFields.length - 1] !== h.field && r.push(`Row override "${g}" was created for another level and no longer points to this row path.`), Rl(F.sourceRowPath, C) || i.push(`Row override "${g}" points to a row path that is not in the current loaded rows.`), F.child && b(F.child, `${W} > Custom children`, j, I), F.child || i.push(`Row override "${g}" has no Custom children; it only renames the matching row.`);
      }
    );
  };
  return e ? b(e, "Level 1") : r.push("Report needs at least Level 1."), { errors: r, warnings: i, valid: r.length === 0 };
}, Il = (e) => !e || !e.branchBadge ? `Level ${e ? e.levelNumber : 1}` : e.branchDepth === 0 ? `Override children ${e.branchBadge}` : `Override child level ${e.branchBadge}.${e.branchDepth + 1}`, re = (e, t) => {
  let n = e;
  for (let o = 0; n && o < t.length; o += 1) {
    const r = t[o];
    if (r === _)
      n = n.defaultChild || null;
    else {
      const i = Se(r);
      n = i >= 0 && n.branches[i] ? n.branches[i].child : null;
    }
  }
  return n || null;
}, Ae = (e, t, n) => {
  const o = re(e, t);
  return o && o.branches[n] ? o.branches[n] : null;
}, z = (e, t, n) => {
  if (!e) return e;
  const o = (r, i) => {
    if (!r) return r;
    if (i >= t.length) return H(n(r));
    const a = t[i];
    if (a === _)
      return H({
        ...r,
        defaultChild: o(r.defaultChild, i + 1)
      });
    const f = Se(a);
    return f < 0 || f >= r.branches.length ? r : H({
      ...r,
      branches: r.branches.map(
        /** @param {any} [branch] @param {any} [index] @returns {any} */
        (C, b) => b === f ? { ...C, child: o(C.child, i + 1) } : C
      )
    });
  };
  return o(e, 0);
}, ge = (e, t, n, o) => e && z(
  e,
  t,
  /** @param {any} [node] @returns {any} */
  (r) => n < 0 || n >= r.branches.length ? r : {
    ...r,
    branches: r.branches.map(
      /** @param {any} [branch] @param {any} [index] @returns {any} */
      (i, a) => a === n ? $e(o(i)) : i
    )
  }
), Pl = (e) => {
  if (!e) return [];
  const t = [], n = (o, r) => {
    o && (t.push({
      kind: "node",
      node: o,
      nodePath: r.nodePath,
      depth: r.depth,
      levelNumber: r.levelNumber,
      branchBadge: r.branchBadge,
      branchDepth: r.branchDepth
    }), o.branches.forEach(
      /** @param {any} [branch] @param {any} [index] @returns {any} */
      (i, a) => {
        const f = `${r.levelNumber}.${a + 1}`;
        t.push({
          kind: "branch",
          branch: i,
          nodePath: r.nodePath,
          branchIndex: a,
          depth: r.depth + 1,
          badge: f
        }), i.child && n(i.child, {
          nodePath: [...r.nodePath, Pe(a)],
          depth: r.depth + 2,
          levelNumber: r.levelNumber + 1,
          branchBadge: f,
          branchDepth: 0
        });
      }
    ), o.defaultChild && n(o.defaultChild, {
      nodePath: [...r.nodePath, _],
      depth: r.depth + 1,
      levelNumber: r.levelNumber + 1,
      branchBadge: r.branchBadge,
      branchDepth: r.branchBadge ? r.branchDepth + 1 : 0
    }));
  };
  return n(e, {
    nodePath: [],
    depth: 0,
    levelNumber: 1,
    branchBadge: null,
    branchDepth: 0
  }), t;
}, le = (e = []) => e.join(">"), Ce = (e = [], t = []) => le(e) === le(t), Z = (e) => e == null ? "" : String(e), q = (e) => e ? e.type === "node" ? `node:${le(e.path)}` : e.type === "branch" ? `branch:${le(e.nodePath)}:${e.branchIndex}` : e.type === "rowPath" ? `rowPath:${le(e.nodePath)}:${e.field}:${Z(e.value)}` : "" : "", je = (e, t) => (e || []).find(
  /** @param {any} [item] @returns {any} */
  (n) => n.kind === "node" && Ce(n.nodePath, t)
) || null, Ue = (e, t, n) => (e || []).find(
  /** @param {any} [item] @returns {any} */
  (o) => o.kind === "branch" && Ce(o.nodePath, t) && o.branchIndex === n
) || null, Ge = (e, t, n) => {
  if (!e || !t) return !1;
  const o = Z(n);
  return (e.condition && Array.isArray(e.condition.clauses) ? e.condition.clauses : []).some(
    /** @param {any} [clause] @returns {any} */
    (i) => !i || i.field !== t ? !1 : i.operator === "eq" || i.operator === "=" ? Z(i.value) === o : i.operator === "in" ? Array.isArray(i.values) && i.values.map(Z).includes(o) : !1
  );
}, Nl = (e, t, n, o = "") => ({
  ...ml(),
  label: Z(n || t),
  condition: {
    op: "AND",
    clauses: [{
      ...Ze(e),
      operator: "eq",
      value: Z(t),
      values: []
    }]
  },
  child: J(o)
}), Ne = (e) => {
  if (!e) return null;
  try {
    return H(JSON.parse(JSON.stringify(e)));
  } catch {
    return H(e);
  }
}, Fe = (e) => Array.from({ length: Math.max(0, e) }, () => _), Ee = (e, t = 1, n = []) => {
  const o = [];
  let r = e, i = 0, a = Array.isArray(n) ? [...n] : [];
  for (; r; )
    o.push({
      node: r,
      path: [...a],
      index: i,
      levelNumber: t + i
    }), r = r.defaultChild || null, a = [...a, _], i += 1;
  return o;
}, El = (e) => e ? { ...Ne(e), defaultChild: null } : null, Ll = (e) => {
  if (!Array.isArray(e) || e.length === 0) return null;
  let t = null;
  for (let n = e.length - 1; n >= 0; n -= 1)
    t = H({
      ...El(e[n]),
      defaultChild: t
    });
  return t;
}, el = (e, t, n) => {
  const o = Ee(e).map(
    /** @param {any} [item] @returns {any} */
    (a) => a.node
  );
  if (t < 0 || n < 0 || t >= o.length || n >= o.length || t === n)
    return e;
  const r = [...o], [i] = r.splice(t, 1);
  return r.splice(n, 0, i), Ll(r);
}, zl = (e) => {
  const t = Ne(e);
  return !t || !t.field ? null : t;
}, Wl = (e, t) => t ? t.type === "node" ? je(e, t.path) : t.type === "branch" ? Ue(e, t.nodePath, t.branchIndex) : null : null, Ol = (e, t) => {
  if (!t) return [];
  const n = [], o = (a) => {
    const f = je(e, a);
    f && n.push(f);
  }, r = (a, f) => {
    const C = Ue(e, a, f);
    C && n.push(C);
  }, i = (a) => {
    if (o([]), !Array.isArray(a) || a.length === 0) return;
    let f = [];
    a.forEach((C) => {
      if (C === _) {
        f = [...f, C], o(f);
        return;
      }
      const b = Se(C);
      b >= 0 && (r(f, b), f = [...f, C], o(f));
    });
  };
  return t.type === "node" ? (i(t.path), n) : (i(t.nodePath), r(t.nodePath, t.branchIndex), n);
}, _l = (e, t) => {
  if (!t) return [];
  if (t.type === "node") {
    const o = [], r = je(e, [...t.path, _]);
    r && o.push(r);
    const i = (e || []).filter(
      /** @param {any} [item] @returns {any} */
      (a) => a.kind === "branch" && Ce(a.nodePath, t.path)
    ).sort(
      /** @param {any} [left] @param {any} [right] @returns {any} */
      (a, f) => a.branchIndex - f.branchIndex
    );
    return [...o, ...i];
  }
  const n = je(e, [...t.nodePath, Pe(t.branchIndex)]);
  return n ? [n] : [];
}, V = (e, t = {}) => ({
  border: `1px solid ${e.border}`,
  borderRadius: "10px",
  padding: "8px 10px",
  fontSize: "12px",
  lineHeight: 1.4,
  background: e.background || "#fff",
  color: e.text,
  outline: "none",
  width: "100%",
  ...t
}), T = (e, t = !1, n = !1) => ({
  display: "inline-flex",
  alignItems: "center",
  justifyContent: "center",
  gap: "6px",
  background: n ? "#FEF2F2" : t ? `${e.primary || "#2563EB"}12` : e.hover || "#F9FAFB",
  border: `1px solid ${n ? "#FECACA" : t ? `${e.primary || "#2563EB"}45` : e.border}`,
  borderRadius: "9px",
  padding: "7px 11px",
  fontSize: "11px",
  fontWeight: 700,
  color: n ? "#B91C1C" : t ? e.primary || "#2563EB" : e.textSec,
  cursor: "pointer"
}), E = (e) => ({
  fontSize: "9px",
  fontWeight: 800,
  textTransform: "uppercase",
  letterSpacing: "0.08em",
  color: e.textSec,
  display: "flex",
  alignItems: "center",
  gap: "6px",
  marginBottom: "10px"
}), ce = (e) => ({
  border: `1px solid ${e.border}`,
  borderRadius: "14px",
  background: e.surfaceBg || e.background || "#fff",
  padding: "14px",
  display: "flex",
  flexDirection: "column",
  gap: "12px"
}), Tl = (e) => ({
  borderTop: `2px solid ${e.textSec || "#334155"}`,
  paddingTop: "14px",
  display: "flex",
  flexDirection: "column",
  gap: "12px"
}), ll = (e, t, n) => ({
  width: `calc(100% - ${n * 14}px)`,
  marginLeft: `${n * 14}px`,
  border: `1px solid ${t ? e.primary || "#2563EB" : e.border}`,
  borderRadius: "12px",
  background: t ? e.select || `${e.primary || "#2563EB"}14` : e.surfaceBg || e.background || "#fff",
  padding: "12px",
  textAlign: "left",
  cursor: "pointer",
  display: "flex",
  flexDirection: "column",
  gap: "7px"
});
function Y({ children: e, theme: t, tone: n = "neutral" }) {
  const o = n === "primary" ? { background: `${t.primary || "#2563EB"}12`, border: `${t.primary || "#2563EB"}30`, color: t.primary || "#2563EB" } : { background: t.hover || "#F3F4F6", border: t.border, color: t.textSec };
  return /* @__PURE__ */ l.jsx(
    "span",
    {
      style: {
        display: "inline-flex",
        alignItems: "center",
        gap: "4px",
        padding: "3px 7px",
        borderRadius: "999px",
        fontSize: "10px",
        fontWeight: 700,
        border: `1px solid ${o.border}`,
        background: o.background,
        color: o.color
      },
      children: e
    }
  );
}
function te({
  theme: e,
  title: t,
  description: n,
  icon: o,
  action: r = null,
  sectionId: i,
  children: a
}) {
  return /* @__PURE__ */ l.jsxs("section", { "data-report-section": i || t, style: Tl(e), children: [
    /* @__PURE__ */ l.jsxs("div", { style: { display: "flex", flexWrap: "wrap", alignItems: "flex-start", justifyContent: "space-between", gap: "8px 12px" }, children: [
      /* @__PURE__ */ l.jsxs("div", { style: { display: "flex", alignItems: "flex-start", gap: "8px", flex: "1 1 220px", minWidth: 0 }, children: [
        /* @__PURE__ */ l.jsx("div", { style: { color: e.textSec, display: "flex", alignItems: "center", paddingTop: "1px", flexShrink: 0 }, children: o }),
        /* @__PURE__ */ l.jsxs("div", { style: { minWidth: 0 }, children: [
          /* @__PURE__ */ l.jsx("div", { style: { fontSize: "13px", fontWeight: 900, color: e.text }, children: t }),
          n && /* @__PURE__ */ l.jsx("div", { style: { fontSize: "11px", color: e.textSec, lineHeight: 1.45, marginTop: "2px" }, children: n })
        ] })
      ] }),
      r && /* @__PURE__ */ l.jsx("div", { style: { maxWidth: "100%" }, children: r })
    ] }),
    /* @__PURE__ */ l.jsx("div", { style: { display: "flex", flexDirection: "column", gap: "10px" }, children: a })
  ] });
}
function De({ condition: e, allFields: t, getFieldLabel: n = M, onSave: o, onClose: r, theme: i, title: a, description: f }) {
  const [C, b] = u.useState(() => Ie(e)), h = V(i), D = u.useCallback(() => {
    b(
      /** @param {any} [prev] @returns {any} */
      (d) => ({ ...d, clauses: [...d.clauses, Ze(t[0] || "")] })
    );
  }, [t]), A = u.useCallback((d, j) => {
    b(
      /** @param {any} [prev] @returns {any} */
      (w) => ({
        ...w,
        clauses: w.clauses.map(
          /** @param {any} [clause] @param {any} [clauseIndex] @returns {any} */
          (y, I) => I === d ? { ...y, ...j } : y
        )
      })
    );
  }, []), R = u.useCallback((d) => {
    b(
      /** @param {any} [prev] @returns {any} */
      (j) => ({
        ...j,
        clauses: j.clauses.filter(
          /** @param {any} [_] @param {any} [clauseIndex] @returns {any} */
          (w, y) => y !== d
        )
      })
    );
  }, []);
  return u.useEffect(() => {
    if (typeof r != "function") return;
    const d = (j) => {
      j.key === "Escape" && !j.defaultPrevented && (j.preventDefault(), r());
    };
    return window.addEventListener("keydown", d), () => window.removeEventListener("keydown", d);
  }, [r]), /* @__PURE__ */ l.jsx(
    "div",
    {
      className: "sp-dialog-backdrop",
      style: {
        position: "fixed",
        inset: 0,
        zIndex: 9999,
        background: "rgba(15, 23, 42, 0.38)",
        display: "flex",
        alignItems: "center",
        justifyContent: "center"
      },
      onClick: r,
      children: /* @__PURE__ */ l.jsxs(
        "div",
        {
          className: "sp-dialog-surface",
          role: "dialog",
          "aria-modal": "true",
          style: {
            ...ce(i),
            width: "520px",
            maxWidth: "95vw",
            maxHeight: "85vh",
            overflowY: "auto",
            boxShadow: i.shadow || "0 24px 64px rgba(15, 23, 42, 0.26)"
          },
          onClick: (d) => d.stopPropagation(),
          children: [
            /* @__PURE__ */ l.jsxs("div", { style: { display: "flex", alignItems: "center", justifyContent: "space-between", gap: "10px" }, children: [
              /* @__PURE__ */ l.jsxs("div", { children: [
                /* @__PURE__ */ l.jsx("div", { style: { fontSize: "14px", fontWeight: 800, letterSpacing: "-0.01em", color: i.text }, children: a || "Edit row override rule" }),
                /* @__PURE__ */ l.jsx("div", { style: { fontSize: "12px", color: i.textSec, marginTop: "2px" }, children: f || "Add one or more clauses to decide when this row override should be used." })
              ] }),
              /* @__PURE__ */ l.jsx("button", { type: "button", className: "sp-btn sp-btn-ghost", onClick: r, style: { background: "transparent", border: "none", borderRadius: "6px", cursor: "pointer", color: i.textSec, padding: "4px", display: "inline-flex", alignItems: "center" }, children: /* @__PURE__ */ l.jsx(S.Close, {}) })
            ] }),
            C.clauses.length > 1 && /* @__PURE__ */ l.jsxs("div", { style: { display: "flex", gap: "6px", alignItems: "center", flexWrap: "wrap" }, children: [
              /* @__PURE__ */ l.jsx("span", { style: { fontSize: "11px", color: i.textSec, fontWeight: 700 }, children: "Match:" }),
              ["AND", "OR"].map((d) => /* @__PURE__ */ l.jsx(
                "button",
                {
                  type: "button",
                  onClick: () => b(
                    /** @param {any} [prev] @returns {any} */
                    (j) => ({ ...j, op: d })
                  ),
                  style: {
                    padding: "5px 12px",
                    borderRadius: "999px",
                    fontSize: "11px",
                    fontWeight: 800,
                    border: "none",
                    cursor: "pointer",
                    background: C.op === d ? i.primary || "#2563EB" : i.hover || "#F3F4F6",
                    color: C.op === d ? "#fff" : i.textSec
                  },
                  children: d
                },
                d
              ))
            ] }),
            /* @__PURE__ */ l.jsxs("div", { style: { display: "flex", flexDirection: "column", gap: "8px" }, children: [
              C.clauses.length === 0 && /* @__PURE__ */ l.jsx("div", { style: { fontSize: "12px", color: i.textSec, fontStyle: "italic" }, children: "No clauses means this row override matches every row at this level." }),
              C.clauses.map(
                /** @param {any} [clause] @param {any} [index] @returns {any} */
                (d, j) => /* @__PURE__ */ l.jsxs(
                  "div",
                  {
                    style: {
                      border: `1px solid ${i.border}`,
                      borderRadius: "12px",
                      background: i.hover || "#F8FAFC",
                      padding: "10px",
                      display: "flex",
                      gap: "8px",
                      alignItems: "flex-start"
                    },
                    children: [
                      /* @__PURE__ */ l.jsx("div", { style: { width: "32px", paddingTop: "6px", textAlign: "center", fontSize: "10px", fontWeight: 800, color: i.textSec }, children: j > 0 ? C.op : "" }),
                      /* @__PURE__ */ l.jsxs("div", { style: { flex: 1, display: "flex", flexDirection: "column", gap: "8px" }, children: [
                        /* @__PURE__ */ l.jsxs("div", { style: { display: "flex", gap: "8px", flexWrap: "wrap" }, children: [
                          /* @__PURE__ */ l.jsx(
                            X,
                            {
                              size: "sm",
                              "aria-label": "Filter field",
                              value: d.field,
                              onChange: (w) => A(j, { field: w.target.value }),
                              style: { ...h, flex: 1, minWidth: "140px" },
                              children: t.map(
                                /** @param {any} [field] @returns {any} */
                                (w) => /* @__PURE__ */ l.jsx("option", { value: w, children: n(w) }, w)
                              )
                            }
                          ),
                          /* @__PURE__ */ l.jsx(
                            X,
                            {
                              size: "sm",
                              "aria-label": "Filter operator",
                              value: d.operator,
                              onChange: (w) => {
                                const y = w.target.value, I = de.has(y), F = de.has(d.operator);
                                A(j, {
                                  operator: y,
                                  values: I ? F ? d.values : d.value ? [d.value] : [] : d.values,
                                  value: I ? d.value : d.values[0] || d.value || ""
                                });
                              },
                              style: { ...h, width: "160px", flexShrink: 0 },
                              children: qe.map((w) => /* @__PURE__ */ l.jsx("option", { value: w.value, children: w.label }, w.value))
                            }
                          )
                        ] }),
                        de.has(d.operator) ? /* @__PURE__ */ l.jsxs("div", { style: { display: "flex", flexDirection: "column", gap: "8px" }, children: [
                          d.values.length > 0 && /* @__PURE__ */ l.jsx("div", { style: { display: "flex", flexWrap: "wrap", gap: "6px" }, children: d.values.map(
                            /** @param {any} [value] @param {any} [valueIndex] @returns {any} */
                            (w, y) => /* @__PURE__ */ l.jsxs(Y, { theme: i, tone: "primary", children: [
                              /* @__PURE__ */ l.jsx("span", { children: w }),
                              /* @__PURE__ */ l.jsx(
                                "button",
                                {
                                  type: "button",
                                  onClick: () => A(j, {
                                    values: d.values.filter(
                                      /** @param {any} [_] @param {any} [currentIndex] @returns {any} */
                                      (I, F) => F !== y
                                    )
                                  }),
                                  style: { background: "none", border: "none", padding: 0, cursor: "pointer", color: "inherit", lineHeight: 1 },
                                  children: "x"
                                }
                              )
                            ] }, `${d._id}-${y}`)
                          ) }),
                          /* @__PURE__ */ l.jsx(
                            "input",
                            {
                              placeholder: "Type a value and press Enter",
                              style: h,
                              onKeyDown: (
                                /** @param {any} event */
                                ((w) => {
                                  const y = w.target.value.trim();
                                  w.key === "Enter" && y && (d.values.includes(y) || A(j, { values: [...d.values, y] }), w.target.value = "", w.preventDefault());
                                })
                              )
                            }
                          )
                        ] }) : /* @__PURE__ */ l.jsx(
                          "input",
                          {
                            value: d.value,
                            onChange: (w) => A(j, { value: w.target.value }),
                            placeholder: "Value",
                            style: h
                          }
                        )
                      ] }),
                      /* @__PURE__ */ l.jsx(
                        "button",
                        {
                          type: "button",
                          onClick: () => R(j),
                          style: { background: "none", border: "none", cursor: "pointer", color: "#B91C1C", padding: "6px" },
                          children: /* @__PURE__ */ l.jsx(S.Delete, {})
                        }
                      )
                    ]
                  },
                  d._id
                )
              )
            ] }),
            /* @__PURE__ */ l.jsxs(
              "button",
              {
                type: "button",
                onClick: D,
                style: {
                  ...T(i),
                  width: "100%",
                  borderStyle: "dashed"
                },
                children: [
                  /* @__PURE__ */ l.jsx(S.Add, {}),
                  " Add clause"
                ]
              }
            ),
            /* @__PURE__ */ l.jsxs("div", { style: { display: "flex", justifyContent: "flex-end", gap: "8px", borderTop: `1px solid ${i.border}`, paddingTop: "12px" }, children: [
              /* @__PURE__ */ l.jsx("button", { type: "button", onClick: r, style: T(i), children: "Cancel" }),
              /* @__PURE__ */ l.jsx(
                "button",
                {
                  type: "button",
                  onClick: () => {
                    o(C), r();
                  },
                  style: {
                    background: i.primary || "#2563EB",
                    border: "none",
                    borderRadius: "9px",
                    padding: "8px 14px",
                    fontSize: "12px",
                    fontWeight: 800,
                    color: "#fff",
                    cursor: "pointer"
                  },
                  children: "Apply"
                }
              )
            ] })
          ]
        }
      )
    }
  );
}
function tl({ value: e, onChange: t, theme: n }) {
  const o = ve(e), r = V(n), i = (a) => t(ve({ ...o, ...a }));
  return /* @__PURE__ */ l.jsxs("div", { style: { display: "flex", flexDirection: "column", gap: "10px" }, children: [
    /* @__PURE__ */ l.jsx("div", { style: E(n), children: "Presentation" }),
    /* @__PURE__ */ l.jsxs("div", { style: { display: "grid", gridTemplateColumns: "1fr 1fr", gap: "8px" }, children: [
      /* @__PURE__ */ l.jsxs("label", { style: { display: "flex", flexDirection: "column", gap: "5px", fontSize: "11px", color: n.textSec }, children: [
        "Indent px",
        /* @__PURE__ */ l.jsx("input", { type: "number", min: "0", value: o.indent, onChange: (a) => i({ indent: a.target.value }), placeholder: "Auto", style: r })
      ] }),
      /* @__PURE__ */ l.jsxs("label", { style: { display: "flex", flexDirection: "column", gap: "5px", fontSize: "11px", color: n.textSec }, children: [
        "Row color",
        /* @__PURE__ */ l.jsx("input", { value: o.rowColor, onChange: (a) => i({ rowColor: a.target.value }), placeholder: "#F8FAFC", style: r })
      ] }),
      /* @__PURE__ */ l.jsxs("label", { style: { display: "flex", flexDirection: "column", gap: "5px", fontSize: "11px", color: n.textSec }, children: [
        "Label prefix",
        /* @__PURE__ */ l.jsx("input", { value: o.labelPrefix, onChange: (a) => i({ labelPrefix: a.target.value }), placeholder: "Optional", style: r })
      ] }),
      /* @__PURE__ */ l.jsxs("label", { style: { display: "flex", flexDirection: "column", gap: "5px", fontSize: "11px", color: n.textSec }, children: [
        "Label suffix",
        /* @__PURE__ */ l.jsx("input", { value: o.labelSuffix, onChange: (a) => i({ labelSuffix: a.target.value }), placeholder: "Optional", style: r })
      ] }),
      /* @__PURE__ */ l.jsxs("label", { style: { display: "flex", flexDirection: "column", gap: "5px", fontSize: "11px", color: n.textSec, gridColumn: "1 / -1" }, children: [
        "Number format override",
        /* @__PURE__ */ l.jsx("input", { value: o.numberFormat, onChange: (a) => i({ numberFormat: a.target.value }), placeholder: "fixed:2, percent, currency:$", style: r })
      ] })
    ] }),
    /* @__PURE__ */ l.jsxs("div", { style: { display: "grid", gridTemplateColumns: "1fr 1fr 1fr", gap: "8px" }, children: [
      /* @__PURE__ */ l.jsxs("label", { style: { display: "flex", flexDirection: "column", gap: "5px", fontSize: "11px", color: n.textSec }, children: [
        "Border",
        /* @__PURE__ */ l.jsx(X, { size: "sm", "aria-label": "Border", value: o.borderStyle, onChange: (a) => i({ borderStyle: a.target.value }), style: { ...r, width: "100%" }, children: Ye.map((a) => /* @__PURE__ */ l.jsx("option", { value: a, children: a || "None" }, a || "none")) })
      ] }),
      /* @__PURE__ */ l.jsxs("label", { style: { display: "flex", flexDirection: "column", gap: "5px", fontSize: "11px", color: n.textSec }, children: [
        "Border color",
        /* @__PURE__ */ l.jsx("input", { value: o.borderColor, onChange: (a) => i({ borderColor: a.target.value }), placeholder: "#CBD5E1", style: r })
      ] }),
      /* @__PURE__ */ l.jsxs("label", { style: { display: "flex", flexDirection: "column", gap: "5px", fontSize: "11px", color: n.textSec }, children: [
        "Width",
        /* @__PURE__ */ l.jsx("input", { type: "number", min: "1", value: o.borderWidth, onChange: (a) => i({ borderWidth: a.target.value }), placeholder: "1", style: r })
      ] })
    ] }),
    /* @__PURE__ */ l.jsxs("div", { style: { display: "flex", gap: "14px", flexWrap: "wrap" }, children: [
      /* @__PURE__ */ l.jsxs("label", { style: { display: "inline-flex", alignItems: "center", gap: "7px", fontSize: "12px", color: n.text, fontWeight: 700 }, children: [
        /* @__PURE__ */ l.jsx("input", { type: "checkbox", checked: o.bold, onChange: (a) => i({ bold: a.target.checked }) }),
        "Bold row"
      ] }),
      /* @__PURE__ */ l.jsxs("label", { style: { display: "inline-flex", alignItems: "center", gap: "7px", fontSize: "12px", color: n.text, fontWeight: 700 }, children: [
        /* @__PURE__ */ l.jsx("input", { type: "checkbox", checked: o.showSubtotal, onChange: (a) => i({ showSubtotal: a.target.checked }) }),
        "Show subtotal/other rows"
      ] })
    ] })
  ] });
}
function Ml({ validation: e, theme: t, empty: n = !1 }) {
  const o = e && Array.isArray(e.errors) ? e.errors : [], r = e && Array.isArray(e.warnings) ? e.warnings : [];
  if (o.length === 0 && r.length === 0) return null;
  const i = !!(t && t.isDark);
  if (n)
    return /* @__PURE__ */ l.jsx("div", { "data-report-validation": "true", "data-report-validation-tone": "hint", style: { border: `1px dashed ${t.border}`, borderRadius: "12px", padding: "10px 12px", color: t.textSec, fontSize: "11px", lineHeight: 1.45 }, children: "Choose a field for Level 1 to start the report." });
  const a = o.length > 0 ? i ? { border: "rgba(248,113,113,0.45)", bg: "rgba(239,68,68,0.12)", fg: "#FCA5A5" } : { border: "#FCA5A5", bg: "#FEF2F2", fg: "#991B1B" } : i ? { border: "rgba(251,191,36,0.40)", bg: "rgba(245,158,11,0.10)", fg: "#FCD34D" } : { border: "#FDE68A", bg: "#FFFBEB", fg: "#92400E" };
  return /* @__PURE__ */ l.jsxs("div", { "data-report-validation": "true", style: { border: `1px solid ${a.border}`, borderRadius: "12px", padding: "10px 12px", background: a.bg, color: a.fg, fontSize: "11px", lineHeight: 1.45, display: "flex", flexDirection: "column", gap: "6px" }, children: [
    o.length > 0 && /* @__PURE__ */ l.jsxs("div", { children: [
      /* @__PURE__ */ l.jsx("div", { style: { fontWeight: 900, marginBottom: "4px" }, children: "Fix before applying or saving" }),
      o.map(
        /** @param {any} [message] @returns {any} */
        (f) => /* @__PURE__ */ l.jsx("div", { children: f }, `err:${f}`)
      )
    ] }),
    r.length > 0 && /* @__PURE__ */ l.jsxs("div", { children: [
      /* @__PURE__ */ l.jsx("div", { style: { fontWeight: 900, marginBottom: "4px" }, children: "Warnings" }),
      r.map(
        /** @param {any} [message] @returns {any} */
        (f) => /* @__PURE__ */ l.jsx("div", { children: f }, `warn:${f}`)
      )
    ] })
  ] });
}
function Hl({ debug: e, theme: t }) {
  if (!e || typeof e != "object") return null;
  const n = [
    ["Matched level", e.matchedLevel || e.levelLabel || ""],
    ["Field", e.levelField || ""],
    ["Row path", Array.isArray(e.pathValues) ? e.pathValues.join(" > ") : e.rowPath || ""],
    ["Children source", e.childrenSource || "Default children"],
    ["Rule", e.matchedCondition || ""]
  ].filter(([, o]) => o);
  return n.length === 0 ? null : /* @__PURE__ */ l.jsxs("div", { "data-report-debug-inspector": "true", style: { border: `1px solid ${t.border}`, borderRadius: "12px", padding: "10px", background: t.hover || "#F8FAFC", display: "flex", flexDirection: "column", gap: "7px" }, children: [
    /* @__PURE__ */ l.jsx("div", { style: E(t), children: "Why Is This Row Here?" }),
    n.map(
      /** @param {any} p0 @returns {any} */
      ([o, r]) => /* @__PURE__ */ l.jsxs("div", { style: { display: "flex", justifyContent: "space-between", gap: "10px", fontSize: "11px" }, children: [
        /* @__PURE__ */ l.jsx("span", { style: { color: t.textSec, fontWeight: 800 }, children: o }),
        /* @__PURE__ */ l.jsx("span", { style: { color: t.text, textAlign: "right", overflowWrap: "anywhere" }, children: r })
      ] }, o)
    )
  ] });
}
function rl({
  title: e,
  summary: t,
  theme: n,
  defaultOpen: o = !1,
  children: r
}) {
  const [i, a] = u.useState(o);
  return /* @__PURE__ */ l.jsxs(
    "div",
    {
      "data-report-level-collapsible": "true",
      "data-report-level-collapsed": i ? "false" : "true",
      style: {
        border: `1px solid ${n.border}`,
        borderRadius: "12px",
        background: n.surfaceBg || n.background || "#fff",
        overflow: "hidden"
      },
      children: [
        /* @__PURE__ */ l.jsxs(
          "button",
          {
            type: "button",
            onClick: () => a(
              /** @param {any} [current] @returns {any} */
              (f) => !f
            ),
            style: {
              width: "100%",
              border: "none",
              background: i ? n.hover || "#F8FAFC" : "transparent",
              color: n.text,
              cursor: "pointer",
              padding: "10px 12px",
              display: "flex",
              alignItems: "center",
              gap: "8px",
              textAlign: "left"
            },
            "aria-expanded": i,
            children: [
              /* @__PURE__ */ l.jsx("span", { style: { display: "inline-flex", color: n.textSec, flexShrink: 0 }, children: i ? /* @__PURE__ */ l.jsx(S.ChevronDown, {}) : /* @__PURE__ */ l.jsx(S.ChevronRight, {}) }),
              /* @__PURE__ */ l.jsxs("span", { style: { flex: 1, minWidth: 0 }, children: [
                /* @__PURE__ */ l.jsx("span", { style: { display: "block", fontSize: "12px", fontWeight: 900, color: n.text }, children: e }),
                t && /* @__PURE__ */ l.jsx("span", { style: { display: "block", fontSize: "11px", color: n.textSec, overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap", marginTop: "2px" }, children: t })
              ] })
            ]
          }
        ),
        i && /* @__PURE__ */ l.jsx("div", { style: { borderTop: `1px solid ${n.border}`, padding: "12px", display: "flex", flexDirection: "column", gap: "12px" }, children: r })
      ]
    }
  );
}
function Vl({ item: e, selected: t, theme: n, sortByOptions: o, getFieldLabel: r = M, onSelect: i }) {
  const a = e.node, f = Il(e), C = a.field ? r(a.field) : "Select field", b = Qe(a), h = Xe(a.sortBy, o);
  return /* @__PURE__ */ l.jsx("button", { type: "button", onClick: i, style: ll(n, t, e.depth), children: /* @__PURE__ */ l.jsxs("div", { style: { display: "flex", alignItems: "flex-start", justifyContent: "space-between", gap: "10px" }, children: [
    /* @__PURE__ */ l.jsxs("div", { style: { minWidth: 0, display: "flex", flexDirection: "column", gap: "7px" }, children: [
      /* @__PURE__ */ l.jsxs("div", { style: { display: "flex", alignItems: "center", gap: "6px", flexWrap: "wrap" }, children: [
        /* @__PURE__ */ l.jsx(Y, { theme: n, tone: e.branchBadge ? "primary" : "neutral", children: f }),
        /* @__PURE__ */ l.jsx("span", { style: { fontSize: "12px", fontWeight: 800, color: n.text }, children: C })
      ] }),
      /* @__PURE__ */ l.jsxs("div", { style: { fontSize: "11px", color: n.textSec }, children: [
        "Header: ",
        b
      ] }),
      /* @__PURE__ */ l.jsxs("div", { style: { display: "flex", gap: "6px", flexWrap: "wrap" }, children: [
        /* @__PURE__ */ l.jsx(Y, { theme: n, children: a.topN ? `Top ${a.topN}` : "All rows" }),
        /* @__PURE__ */ l.jsx(Y, { theme: n, children: h ? `Sort ${a.sortDir}${a.sortAbs ? " |abs|" : ""} by ${h}` : "Default sort" }),
        a.defaultChild && /* @__PURE__ */ l.jsx(Y, { theme: n, children: "Has next level" }),
        a.branches.length > 0 && /* @__PURE__ */ l.jsxs(Y, { theme: n, tone: "primary", children: [
          a.branches.length,
          " row override",
          a.branches.length === 1 ? "" : "s"
        ] })
      ] })
    ] }),
    /* @__PURE__ */ l.jsx("span", { style: { color: t ? n.primary || "#2563EB" : n.textSec, flexShrink: 0 }, children: /* @__PURE__ */ l.jsx(S.ChevronRight, {}) })
  ] }) });
}
function Kl({ item: e, selected: t, theme: n, onSelect: o }) {
  const r = e.branch, i = r.label && r.label.trim() ? r.label.trim() : "Display original label";
  return /* @__PURE__ */ l.jsx("button", { type: "button", onClick: o, style: ll(n, t, e.depth), children: /* @__PURE__ */ l.jsxs("div", { style: { display: "flex", alignItems: "flex-start", justifyContent: "space-between", gap: "10px" }, children: [
    /* @__PURE__ */ l.jsxs("div", { style: { minWidth: 0, display: "flex", flexDirection: "column", gap: "7px" }, children: [
      /* @__PURE__ */ l.jsxs("div", { style: { display: "flex", alignItems: "center", gap: "6px", flexWrap: "wrap" }, children: [
        /* @__PURE__ */ l.jsx(Y, { theme: n, tone: "primary", children: `Row override ${e.badge}` }),
        /* @__PURE__ */ l.jsx("span", { style: { fontSize: "12px", fontWeight: 800, color: n.text }, children: i })
      ] }),
      /* @__PURE__ */ l.jsx("div", { style: { fontSize: "11px", color: n.textSec, overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }, children: we(r.condition) }),
      /* @__PURE__ */ l.jsx("div", { style: { display: "flex", gap: "6px", flexWrap: "wrap" }, children: /* @__PURE__ */ l.jsx(Y, { theme: n, children: r.child ? "Custom children" : "Default children" }) })
    ] }),
    /* @__PURE__ */ l.jsx("span", { style: { color: t ? n.primary || "#2563EB" : n.textSec, flexShrink: 0 }, children: /* @__PURE__ */ l.jsx(S.ChevronRight, {}) })
  ] }) });
}
function nl({
  item: e,
  selected: t,
  theme: n,
  sortByOptions: o,
  getFieldLabel: r = M,
  onSelect: i,
  onDragStart: a,
  onDragOver: f,
  onDrop: C
}) {
  const b = e.node, h = b.field ? r(b.field) : "Select field", D = b.label && b.label.trim() ? b.label.trim() : h, A = Xe(b.sortBy, o);
  return /* @__PURE__ */ l.jsxs(
    "button",
    {
      type: "button",
      draggable: !0,
      onDragStart: a,
      onDragOver: f,
      onDrop: C,
      onClick: i,
      style: {
        width: "100%",
        border: `1px solid ${t ? n.primary || "#2563EB" : n.border}`,
        borderRadius: "12px",
        background: t ? n.select || `${n.primary || "#2563EB"}14` : n.surfaceBg || n.background || "#fff",
        padding: "10px 12px",
        textAlign: "left",
        cursor: "pointer",
        display: "flex",
        alignItems: "center",
        gap: "10px"
      },
      children: [
        /* @__PURE__ */ l.jsx("span", { style: { cursor: "grab", display: "inline-flex" }, children: /* @__PURE__ */ l.jsx(S.DragIndicator, {}) }),
        /* @__PURE__ */ l.jsxs("div", { style: { flex: 1, minWidth: 0 }, children: [
          /* @__PURE__ */ l.jsxs("div", { style: { display: "flex", alignItems: "center", gap: "7px", minWidth: 0 }, children: [
            /* @__PURE__ */ l.jsxs("span", { style: { fontSize: "11px", fontWeight: 800, color: n.textSec, flexShrink: 0 }, children: [
              "Level ",
              e.levelNumber
            ] }),
            /* @__PURE__ */ l.jsx("span", { style: { fontSize: "12px", fontWeight: 800, color: n.text, overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }, children: D })
          ] }),
          /* @__PURE__ */ l.jsxs("div", { style: { fontSize: "11px", color: n.textSec, marginTop: "3px", overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }, children: [
            h,
            A ? ` · ${b.sortDir === "asc" ? "Asc" : "Desc"}${b.sortAbs ? " |abs|" : ""} by ${A}` : "",
            b.topN ? ` · Top ${b.topN}` : "",
            b.filters && b.filters.clauses && b.filters.clauses.length > 0 ? ` · ${b.filters.clauses.length} filter${b.filters.clauses.length === 1 ? "" : "s"}` : ""
          ] })
        ] }),
        /* @__PURE__ */ l.jsx("span", { style: { color: t ? n.primary || "#2563EB" : n.textSec, flexShrink: 0 }, children: /* @__PURE__ */ l.jsx(S.ChevronRight, {}) })
      ]
    }
  );
}
function Gl({
  item: e,
  node: t,
  allFields: n,
  getFieldLabel: o = M,
  sortByOptions: r,
  theme: i,
  onUpdate: a,
  onApply: f,
  onRemove: C,
  onEditFilter: b,
  titleLabel: h = "Title",
  canRemove: D = !0
}) {
  const A = V(i), R = e && e.levelNumber ? `Level ${e.levelNumber}` : "Level", d = !!(t.filters && t.filters.clauses && t.filters.clauses.length > 0), w = [
    t.field ? o(t.field) : "Select field",
    t.label && t.label.trim() ? `Title: ${t.label.trim()}` : null,
    t.topN ? `Top ${t.topN}` : null,
    d ? `${t.filters.clauses.length} filter${t.filters.clauses.length === 1 ? "" : "s"}` : null
  ].filter(Boolean);
  return /* @__PURE__ */ l.jsxs("div", { style: ce(i), children: [
    /* @__PURE__ */ l.jsxs("div", { style: { display: "flex", alignItems: "flex-start", justifyContent: "space-between", gap: "12px" }, children: [
      /* @__PURE__ */ l.jsx("div", { children: /* @__PURE__ */ l.jsx("div", { style: { fontSize: "14px", fontWeight: 800, color: i.text }, children: R }) }),
      /* @__PURE__ */ l.jsxs("div", { style: { display: "flex", gap: "8px", flexShrink: 0 }, children: [
        /* @__PURE__ */ l.jsx(
          "button",
          {
            type: "button",
            onClick: f,
            style: {
              background: i.primary || "#2563EB",
              border: "none",
              borderRadius: "9px",
              padding: "8px 14px",
              fontSize: "12px",
              fontWeight: 800,
              color: "#fff",
              cursor: "pointer"
            },
            children: "Apply"
          }
        ),
        D && /* @__PURE__ */ l.jsxs("button", { type: "button", onClick: C, style: T(i, !1, !0), children: [
          /* @__PURE__ */ l.jsx(S.Delete, {}),
          " ",
          e && e.path && e.path.length === 0 ? "Clear report" : "Remove level"
        ] })
      ] })
    ] }),
    /* @__PURE__ */ l.jsxs(
      rl,
      {
        title: `${R} settings`,
        summary: w.join(" · "),
        theme: i,
        defaultOpen: !1,
        children: [
          /* @__PURE__ */ l.jsxs("div", { children: [
            /* @__PURE__ */ l.jsx("div", { style: E(i), children: "Break Down By" }),
            /* @__PURE__ */ l.jsxs(
              X,
              {
                size: "sm",
                "aria-label": "Break down by",
                value: t.field,
                onChange: (y) => a({ ...t, field: y.target.value }),
                style: { ...A, width: "100%" },
                children: [
                  /* @__PURE__ */ l.jsx("option", { value: "", children: "Select field..." }),
                  n.map(
                    /** @param {any} [field] @returns {any} */
                    (y) => /* @__PURE__ */ l.jsx("option", { value: y, children: o(y) }, y)
                  )
                ]
              }
            )
          ] }),
          /* @__PURE__ */ l.jsxs("div", { children: [
            /* @__PURE__ */ l.jsx("div", { style: E(i), children: h }),
            /* @__PURE__ */ l.jsx(
              "input",
              {
                value: t.label,
                onChange: (y) => a({ ...t, label: y.target.value }),
                placeholder: t.field ? o(t.field) : "Label for this level",
                style: A
              }
            )
          ] }),
          /* @__PURE__ */ l.jsxs("div", { children: [
            /* @__PURE__ */ l.jsx("div", { style: E(i), children: "Ranking And Sort" }),
            /* @__PURE__ */ l.jsxs("div", { style: { display: "grid", gridTemplateColumns: "82px 1fr 42px 42px", gap: "8px", alignItems: "stretch" }, children: [
              /* @__PURE__ */ l.jsx(
                "input",
                {
                  type: "number",
                  min: "1",
                  value: t.topN || "",
                  onChange: (y) => {
                    const I = y.target.value === "" ? null : parseInt(y.target.value, 10);
                    a({ ...t, topN: I && I > 0 ? I : null });
                  },
                  placeholder: "All",
                  style: { ...A, textAlign: "center" }
                }
              ),
              /* @__PURE__ */ l.jsx(
                X,
                {
                  size: "sm",
                  "aria-label": "Sort by",
                  value: t.sortBy || "",
                  onChange: (y) => a({ ...t, sortBy: y.target.value || null }),
                  style: { ...A, width: "100%" },
                  children: r.map(
                    /** @param {any} [option] @returns {any} */
                    (y) => /* @__PURE__ */ l.jsx("option", { value: y.value, children: y.label }, y.value)
                  )
                }
              ),
              /* @__PURE__ */ l.jsx(
                "button",
                {
                  type: "button",
                  onClick: () => a({ ...t, sortAbs: !t.sortAbs }),
                  style: {
                    border: `1px solid ${t.sortAbs ? i.primary || "#2563EB" : i.border}`,
                    borderRadius: "10px",
                    background: t.sortAbs ? `${i.primary || "#2563EB"}18` : i.hover || "#F3F4F6",
                    color: t.sortAbs ? i.primary || "#2563EB" : i.text,
                    cursor: "pointer",
                    display: "flex",
                    alignItems: "center",
                    justifyContent: "center",
                    fontSize: "11px",
                    fontWeight: 700
                  },
                  title: "Sort by absolute value (ignores sign)",
                  children: "|a|"
                }
              ),
              /* @__PURE__ */ l.jsx(
                "button",
                {
                  type: "button",
                  onClick: () => a({ ...t, sortDir: t.sortDir === "asc" ? "desc" : "asc" }),
                  style: {
                    border: `1px solid ${i.border}`,
                    borderRadius: "10px",
                    background: i.hover || "#F3F4F6",
                    color: i.text,
                    cursor: "pointer",
                    display: "flex",
                    alignItems: "center",
                    justifyContent: "center"
                  },
                  title: t.sortDir === "asc" ? "Ascending" : "Descending",
                  children: t.sortDir === "asc" ? /* @__PURE__ */ l.jsx(S.SortAsc, {}) : /* @__PURE__ */ l.jsx(S.SortDesc, {})
                }
              )
            ] })
          ] }),
          /* @__PURE__ */ l.jsxs("div", { children: [
            /* @__PURE__ */ l.jsx("div", { style: E(i), children: "Level Filter" }),
            /* @__PURE__ */ l.jsxs("div", { style: { display: "flex", gap: "8px", alignItems: "stretch" }, children: [
              /* @__PURE__ */ l.jsxs(
                "button",
                {
                  type: "button",
                  onClick: b,
                  style: V(i, {
                    flex: 1,
                    display: "flex",
                    alignItems: "center",
                    gap: "8px",
                    textAlign: "left",
                    cursor: "pointer",
                    background: d ? `${i.primary || "#2563EB"}08` : i.hover || "#F8FAFC",
                    borderColor: d ? `${i.primary || "#2563EB"}45` : void 0
                  }),
                  children: [
                    /* @__PURE__ */ l.jsx(S.Filter, {}),
                    /* @__PURE__ */ l.jsx("span", { style: { overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap", flex: 1 }, children: d ? we(t.filters) : "No filter (show all rows)" })
                  ]
                }
              ),
              d && /* @__PURE__ */ l.jsx(
                "button",
                {
                  type: "button",
                  onClick: () => a({ ...t, filters: null }),
                  style: {
                    border: `1px solid ${i.border}`,
                    borderRadius: "10px",
                    background: i.hover || "#F3F4F6",
                    color: "#B91C1C",
                    cursor: "pointer",
                    display: "flex",
                    alignItems: "center",
                    justifyContent: "center",
                    padding: "0 10px",
                    flexShrink: 0
                  },
                  title: "Clear filter",
                  children: /* @__PURE__ */ l.jsx(S.Close, {})
                }
              )
            ] }),
            /* @__PURE__ */ l.jsx("div", { style: { fontSize: "11px", color: i.textSec, marginTop: "6px", lineHeight: 1.4 }, children: `Rows that don't match the filter are grouped into "Others" to keep totals intact.` })
          ] }),
          /* @__PURE__ */ l.jsx(
            tl,
            {
              value: t.format,
              theme: i,
              onChange: (
                /** @param {any} [format] @returns {any} */
                ((y) => a({ ...t, format: y }))
              )
            }
          )
        ]
      }
    )
  ] });
}
function Jl({
  draft: e,
  allFields: t,
  getFieldLabel: n = M,
  sortByOptions: o,
  theme: r,
  onChange: i,
  onApply: a,
  onCancel: f
}) {
  const [C, b] = u.useState(null), [h, D] = u.useState(!1), A = e && e.child ? e.child : J(""), R = Array.isArray(e && e.selectedPath) ? e.selectedPath : [], d = re(A, R) || A, j = !!(d.filters && d.filters.clauses && d.filters.clauses.length > 0), w = Ee(A, e.childLevelNumber || 2), y = Math.max(0, R.length), I = (e && Number.isFinite(Number(e.childLevelNumber)) ? Number(e.childLevelNumber) : 2) + R.length, F = V(r), x = [
    d.field ? n(d.field) : "Select field",
    e.title && e.title.trim() ? `Title: ${e.title.trim()}` : null,
    d.topN ? `Top ${d.topN}` : null,
    j ? `${d.filters.clauses.length} filter${d.filters.clauses.length === 1 ? "" : "s"}` : null
  ].filter(Boolean), g = (c) => {
    i({
      ...e,
      child: z(A, R, () => c)
    });
  }, W = (c) => {
    i({
      ...e,
      selectedPath: Fe(c)
    });
  }, pe = () => {
    const c = [...R, _];
    i({
      ...e,
      child: z(
        A,
        R,
        /** @param {any} [node] @returns {any} */
        ($) => ({
          ...$,
          defaultChild: $.defaultChild || J("")
        })
      ),
      selectedPath: c
    });
  }, ie = () => {
    i({
      ...e,
      child: z(
        A,
        R,
        /** @param {any} [node] @returns {any} */
        (c) => ({
          ...c,
          defaultChild: null
        })
      )
    });
  }, ue = (c, $) => {
    c === null || c === $ || (i({
      ...e,
      child: el(A, c, $),
      selectedPath: Fe($)
    }), b(null));
  };
  return /* @__PURE__ */ l.jsxs(l.Fragment, { children: [
    /* @__PURE__ */ l.jsxs("div", { style: ce(r), children: [
      /* @__PURE__ */ l.jsxs("div", { style: { display: "flex", alignItems: "flex-start", justifyContent: "space-between", gap: "12px" }, children: [
        /* @__PURE__ */ l.jsxs("div", { children: [
          /* @__PURE__ */ l.jsx("div", { style: { fontSize: "14px", fontWeight: 800, color: r.text }, children: e.rowLabel || "Selected row" }),
          /* @__PURE__ */ l.jsx("div", { style: { fontSize: "12px", color: r.textSec, marginTop: "2px" }, children: "Override applies to this row only." })
        ] }),
        /* @__PURE__ */ l.jsxs("div", { style: { display: "flex", gap: "8px", flexShrink: 0 }, children: [
          /* @__PURE__ */ l.jsxs("button", { type: "button", onClick: f, style: T(r), children: [
            /* @__PURE__ */ l.jsx(S.Close, {}),
            " Close"
          ] }),
          /* @__PURE__ */ l.jsx(
            "button",
            {
              type: "button",
              onClick: a,
              style: {
                background: r.primary || "#2563EB",
                border: "none",
                borderRadius: "9px",
                padding: "8px 14px",
                fontSize: "12px",
                fontWeight: 800,
                color: "#fff",
                cursor: "pointer"
              },
              children: "Apply"
            }
          )
        ] })
      ] }),
      /* @__PURE__ */ l.jsxs("div", { children: [
        /* @__PURE__ */ l.jsx("div", { style: E(r), children: "Level" }),
        /* @__PURE__ */ l.jsx("div", { style: { fontSize: "12px", fontWeight: 800, color: r.text }, children: `Level ${I}` })
      ] }),
      /* @__PURE__ */ l.jsx(Hl, { debug: e.request && e.request.debug, theme: r }),
      w.length > 1 && /* @__PURE__ */ l.jsx("div", { style: { display: "flex", flexDirection: "column", gap: "8px" }, children: w.map(
        /** @param {any} [item] @returns {any} */
        (c) => /* @__PURE__ */ l.jsx(
          nl,
          {
            item: c,
            selected: y === c.index,
            theme: r,
            sortByOptions: o,
            getFieldLabel: n,
            onSelect: () => W(c.index),
            onDragStart: (
              /** @param {any} [event] @returns {any} */
              (($) => {
                b(c.index), $.dataTransfer.effectAllowed = "move";
              })
            ),
            onDragOver: (
              /** @param {any} [event] @returns {any} */
              (($) => $.preventDefault())
            ),
            onDrop: (
              /** @param {any} [event] @returns {any} */
              (($) => {
                $.preventDefault(), ue(C, c.index);
              })
            )
          },
          `draft-level:${c.index}:${c.node._id}`
        )
      ) }),
      /* @__PURE__ */ l.jsxs(
        rl,
        {
          title: `Level ${I} settings`,
          summary: x.join(" · "),
          theme: r,
          defaultOpen: !1,
          children: [
            /* @__PURE__ */ l.jsxs("div", { children: [
              /* @__PURE__ */ l.jsx("div", { style: E(r), children: "Title" }),
              /* @__PURE__ */ l.jsx(
                "input",
                {
                  value: e.title,
                  onChange: (c) => i({ ...e, title: c.target.value }),
                  placeholder: e.rowLabel || "Row title",
                  style: F
                }
              )
            ] }),
            /* @__PURE__ */ l.jsxs("div", { children: [
              /* @__PURE__ */ l.jsx("div", { style: E(r), children: "Break Down By" }),
              /* @__PURE__ */ l.jsxs(
                X,
                {
                  size: "sm",
                  "aria-label": "Break down by",
                  value: d.field,
                  onChange: (c) => g({ ...d, field: c.target.value }),
                  style: { ...F, width: "100%" },
                  children: [
                    /* @__PURE__ */ l.jsx("option", { value: "", children: "Select field..." }),
                    t.map(
                      /** @param {any} [field] @returns {any} */
                      (c) => /* @__PURE__ */ l.jsx("option", { value: c, children: n(c) }, c)
                    )
                  ]
                }
              )
            ] }),
            /* @__PURE__ */ l.jsxs("div", { children: [
              /* @__PURE__ */ l.jsx("div", { style: E(r), children: "Ranking And Sort" }),
              /* @__PURE__ */ l.jsxs("div", { style: { display: "grid", gridTemplateColumns: "82px 1fr 42px 42px", gap: "8px", alignItems: "stretch" }, children: [
                /* @__PURE__ */ l.jsx(
                  "input",
                  {
                    type: "number",
                    min: "1",
                    value: d.topN || "",
                    onChange: (c) => {
                      const $ = c.target.value === "" ? null : parseInt(c.target.value, 10);
                      g({ ...d, topN: $ && $ > 0 ? $ : null });
                    },
                    placeholder: "All",
                    style: { ...F, textAlign: "center" }
                  }
                ),
                /* @__PURE__ */ l.jsx(
                  X,
                  {
                    size: "sm",
                    "aria-label": "Sort by",
                    value: d.sortBy || "",
                    onChange: (c) => g({ ...d, sortBy: c.target.value || null }),
                    style: { ...F, width: "100%" },
                    children: o.map(
                      /** @param {any} [option] @returns {any} */
                      (c) => /* @__PURE__ */ l.jsx("option", { value: c.value, children: c.label }, c.value)
                    )
                  }
                ),
                /* @__PURE__ */ l.jsx(
                  "button",
                  {
                    type: "button",
                    onClick: () => g({ ...d, sortAbs: !d.sortAbs }),
                    style: {
                      border: `1px solid ${d.sortAbs ? r.primary || "#2563EB" : r.border}`,
                      borderRadius: "10px",
                      background: d.sortAbs ? `${r.primary || "#2563EB"}18` : r.hover || "#F3F4F6",
                      color: d.sortAbs ? r.primary || "#2563EB" : r.text,
                      cursor: "pointer",
                      display: "flex",
                      alignItems: "center",
                      justifyContent: "center",
                      fontSize: "11px",
                      fontWeight: 700
                    },
                    title: "Sort by absolute value (ignores sign)",
                    children: "|a|"
                  }
                ),
                /* @__PURE__ */ l.jsx(
                  "button",
                  {
                    type: "button",
                    onClick: () => g({ ...d, sortDir: d.sortDir === "asc" ? "desc" : "asc" }),
                    style: {
                      border: `1px solid ${r.border}`,
                      borderRadius: "10px",
                      background: r.hover || "#F3F4F6",
                      color: r.text,
                      cursor: "pointer",
                      display: "flex",
                      alignItems: "center",
                      justifyContent: "center"
                    },
                    title: d.sortDir === "asc" ? "Ascending" : "Descending",
                    children: d.sortDir === "asc" ? /* @__PURE__ */ l.jsx(S.SortAsc, {}) : /* @__PURE__ */ l.jsx(S.SortDesc, {})
                  }
                )
              ] })
            ] }),
            /* @__PURE__ */ l.jsxs("div", { children: [
              /* @__PURE__ */ l.jsx("div", { style: E(r), children: "Filter (this row's children only)" }),
              /* @__PURE__ */ l.jsxs("div", { style: { display: "flex", gap: "8px", alignItems: "stretch" }, children: [
                /* @__PURE__ */ l.jsxs(
                  "button",
                  {
                    type: "button",
                    onClick: () => D(!0),
                    style: V(r, {
                      flex: 1,
                      display: "flex",
                      alignItems: "center",
                      gap: "8px",
                      textAlign: "left",
                      cursor: "pointer",
                      background: j ? `${r.primary || "#2563EB"}08` : r.hover || "#F8FAFC",
                      borderColor: j ? `${r.primary || "#2563EB"}45` : void 0
                    }),
                    children: [
                      /* @__PURE__ */ l.jsx(S.Filter, {}),
                      /* @__PURE__ */ l.jsx("span", { style: { overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap", flex: 1 }, children: j ? we(d.filters) : "No filter (show all children)" })
                    ]
                  }
                ),
                j && /* @__PURE__ */ l.jsx(
                  "button",
                  {
                    type: "button",
                    onClick: () => g({ ...d, filters: null }),
                    style: {
                      border: `1px solid ${r.border}`,
                      borderRadius: "10px",
                      background: r.hover || "#F3F4F6",
                      color: "#B91C1C",
                      cursor: "pointer",
                      display: "flex",
                      alignItems: "center",
                      justifyContent: "center",
                      padding: "0 10px",
                      flexShrink: 0
                    },
                    title: "Clear filter",
                    children: /* @__PURE__ */ l.jsx(S.Close, {})
                  }
                )
              ] }),
              /* @__PURE__ */ l.jsx("div", { style: { fontSize: "11px", color: r.textSec, marginTop: "6px", lineHeight: 1.4 }, children: 'Filtered-out children are grouped into "Others" to keep totals intact.' })
            ] }),
            /* @__PURE__ */ l.jsx(
              tl,
              {
                value: d.format,
                theme: r,
                onChange: (
                  /** @param {any} [format] @returns {any} */
                  ((c) => g({ ...d, format: c }))
                )
              }
            ),
            /* @__PURE__ */ l.jsxs("div", { style: { display: "flex", flexWrap: "wrap", gap: "8px" }, children: [
              /* @__PURE__ */ l.jsxs(
                "button",
                {
                  type: "button",
                  onClick: pe,
                  disabled: !d.field,
                  style: { ...T(r, !!d.defaultChild), opacity: d.field ? 1 : 0.5 },
                  children: [
                    /* @__PURE__ */ l.jsx(S.Add, {}),
                    " ",
                    d.defaultChild ? "Open next level" : "Add next level"
                  ]
                }
              ),
              d.defaultChild && /* @__PURE__ */ l.jsxs("button", { type: "button", onClick: ie, style: T(r, !1, !0), children: [
                /* @__PURE__ */ l.jsx(S.Delete, {}),
                " Remove next level"
              ] })
            ] })
          ]
        }
      )
    ] }),
    h && /* @__PURE__ */ l.jsx(
      De,
      {
        title: `Filter children of "${e.rowLabel || "this row"}"`,
        description: "Only children matching this filter are shown. Filtered-out rows are grouped into 'Others' to keep totals intact.",
        condition: d.filters || Re(),
        allFields: t,
        getFieldLabel: n,
        theme: r,
        onSave: (
          /** @param {any} [nextCondition] @returns {any} */
          ((c) => {
            g({
              ...d,
              filters: c.clauses.length > 0 ? c : null
            });
          })
        ),
        onClose: () => D(!1)
      }
    )
  ] });
}
function ql({
  item: e,
  branch: t,
  theme: n,
  onUpdate: o,
  onEditCondition: r,
  onOpenCustomChildren: i,
  onRemoveCustomChildren: a,
  onRemove: f
}) {
  const C = V(n), b = we(t.condition);
  return /* @__PURE__ */ l.jsxs("div", { style: ce(n), children: [
    /* @__PURE__ */ l.jsxs("div", { style: { display: "flex", alignItems: "flex-start", justifyContent: "space-between", gap: "12px" }, children: [
      /* @__PURE__ */ l.jsxs("div", { children: [
        /* @__PURE__ */ l.jsx("div", { style: { fontSize: "14px", fontWeight: 800, color: n.text }, children: `Row override ${e.badge}` }),
        /* @__PURE__ */ l.jsx("div", { style: { fontSize: "12px", color: n.textSec, marginTop: "2px" }, children: "Use a row override when matching rows need a different label or child breakdown." })
      ] }),
      /* @__PURE__ */ l.jsxs("button", { type: "button", onClick: f, style: T(n, !1, !0), children: [
        /* @__PURE__ */ l.jsx(S.Delete, {}),
        " Remove override"
      ] })
    ] }),
    /* @__PURE__ */ l.jsxs("div", { children: [
      /* @__PURE__ */ l.jsx("div", { style: E(n), children: "Display As" }),
      /* @__PURE__ */ l.jsx(
        "input",
        {
          value: t.label,
          onChange: (h) => o({ ...t, label: h.target.value }),
          placeholder: "Label to show for matching rows",
          style: C
        }
      )
    ] }),
    /* @__PURE__ */ l.jsxs("div", { children: [
      /* @__PURE__ */ l.jsx("div", { style: E(n), children: "Rule" }),
      /* @__PURE__ */ l.jsxs(
        "button",
        {
          type: "button",
          onClick: r,
          title: b,
          style: {
            ...V(n),
            display: "flex",
            alignItems: "center",
            gap: "8px",
            textAlign: "left",
            cursor: "pointer",
            background: n.hover || "#F8FAFC"
          },
          children: [
            /* @__PURE__ */ l.jsx(S.Filter, {}),
            /* @__PURE__ */ l.jsx("span", { style: { overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }, children: b })
          ]
        }
      )
    ] }),
    /* @__PURE__ */ l.jsxs("div", { style: { display: "flex", flexWrap: "wrap", gap: "8px" }, children: [
      /* @__PURE__ */ l.jsxs("button", { type: "button", onClick: i, style: T(n, !!t.child), children: [
        /* @__PURE__ */ l.jsx(S.Add, {}),
        " ",
        t.child ? "Open Custom children" : "Add Custom children"
      ] }),
      t.child && /* @__PURE__ */ l.jsxs("button", { type: "button", onClick: a, style: T(n, !1, !0), children: [
        /* @__PURE__ */ l.jsx(S.Delete, {}),
        " Remove Custom children"
      ] })
    ] }),
    /* @__PURE__ */ l.jsx(
      "div",
      {
        style: {
          borderRadius: "10px",
          padding: "10px 12px",
          background: n.hover || "#F8FAFC",
          color: n.textSec,
          fontSize: "11px",
          lineHeight: 1.5
        },
        children: "Override applies to this row only. Rows without this override continue with Default children."
      }
    )
  ] });
}
function Xl({
  reportDef: e,
  setReportDef: t,
  availableFields: n,
  customDimensions: o = [],
  theme: r,
  data: i = [],
  valConfigs: a,
  colFields: f,
  setColFields: C,
  setValConfigs: b,
  savedReports: h,
  setSavedReports: D,
  activeReportId: A,
  setActiveReportId: R,
  showNotification: d,
  requestedSelection: j = null,
  showReportConfigColumn: w = !0,
  setShowReportConfigColumn: y
}) {
  const [I, F] = u.useState(""), [x, g] = u.useState(null), [W, pe] = u.useState(null), [ie, ue] = u.useState(null), [c, $] = u.useState(null), [il, Le] = u.useState(null), xe = u.useRef(null), se = u.useRef(!1), ze = u.useRef(null), v = u.useMemo(
    () => e && e.root ? H(e.root) : null,
    [e]
  ), O = u.useMemo(
    () => Bl(n, a),
    [n, a]
  ), Q = u.useCallback(
    (s) => gl(s, o),
    [o]
  ), fe = u.useMemo(
    () => Fl(a),
    [a]
  ), K = u.useMemo(
    () => Ke(v, { allFields: O, valConfigs: a, data: i }),
    [v, O, a, i]
  ), B = u.useCallback((s) => {
    t(
      /** @param {any} [prev] @returns {any} */
      (p) => {
        const k = p && typeof p == "object" ? p : {}, m = k.root ? H(k.root) : null, N = typeof s == "function" ? s(m) : s;
        return { ...k, root: N };
      }
    );
  }, [t]), U = u.useMemo(() => Pl(v), [v]), P = u.useMemo(() => Ee(v), [v]), oe = u.useMemo(
    () => Wl(U, x),
    [U, x]
  );
  u.useMemo(
    () => Ol(U, x),
    [U, x]
  ), u.useMemo(
    () => _l(U, x),
    [U, x]
  );
  const ee = u.useMemo(() => {
    if (!v || !x) return null;
    if (x.type === "node") {
      const s = re(v, x.path);
      return s ? { type: "node", node: s } : null;
    }
    if (x.type === "branch") {
      const s = Ae(v, x.nodePath, x.branchIndex);
      return s ? { type: "branch", branch: s } : null;
    }
    return null;
  }, [v, x]), ke = u.useMemo(() => !W || !v ? null : Ae(v, W.nodePath, W.branchIndex), [W, v]), We = u.useCallback((s) => {
    if (!s || s.type !== "rowPath" || !v) return !1;
    const p = Array.isArray(s.nodePath) ? s.nodePath : [], k = re(v, p);
    if (!k) return !1;
    const m = Array.isArray(k.branches) ? k.branches : [], N = m.findIndex(
      /** @param {any} [branch] @returns {any} */
      (ae) => Ge(ae, s.field, s.value)
    ), L = N >= 0 ? m[N] : null, ye = L && L.child ? L.child : k.defaultChild || J(""), G = Z(s.label || s.value);
    return $({
      request: s,
      nodePath: p,
      branchIndex: N,
      rowLabel: G,
      title: L && L.label ? L.label : G,
      child: Ne(ye) || J(""),
      selectedPath: [],
      childLevelNumber: Number.isFinite(Number(s.levelNumber)) ? Number(s.levelNumber) + 1 : 2
    }), g({ type: "node", path: p }), !0;
  }, [v]);
  u.useEffect(() => {
    if (!v) {
      x !== null && g(null);
      return;
    }
    if (x) {
      if (x.type === "node") {
        re(v, x.path) || g({ type: "node", path: [] });
        return;
      }
      Ae(v, x.nodePath, x.branchIndex) || g({ type: "node", path: x.nodePath });
    }
  }, [v, x]);
  const he = u.useCallback(() => {
    const s = xe.current;
    !s || typeof s.scrollIntoView != "function" || window.requestAnimationFrame(() => {
      const p = typeof window < "u" && typeof window.matchMedia == "function" && window.matchMedia("(prefers-reduced-motion: reduce)").matches;
      s.scrollIntoView({ block: "start", behavior: p ? "auto" : "smooth" });
    });
  }, []);
  u.useEffect(() => {
    if (j && ze.current !== j) {
      if (ze.current = j, se.current = !0, j.type === "rowPath") {
        We(j) || (se.current = !1);
        return;
      }
      if (q(j) === q(x)) {
        se.current = !1, he();
        return;
      }
      g(j);
    }
  }, [We, j, he, x]), u.useEffect(() => {
    se.current && (se.current = !1, he());
  }, [he, x]);
  const Oe = u.useCallback((s, p) => {
    B(
      /** @param {any} [prevRoot] @returns {any} */
      (k) => z(k, s, () => p)
    );
  }, [B]), _e = u.useCallback((s, p, k) => {
    B(
      /** @param {any} [prevRoot] @returns {any} */
      (m) => ge(m, s, p, () => k)
    );
  }, [B]), sl = u.useCallback((s) => {
    const p = J(s);
    B(p), $(null), g({ type: "node", path: [] });
  }, [B]);
  u.useCallback((s, p) => {
    p || B(
      /** @param {any} [prevRoot] @returns {any} */
      (k) => z(
        k,
        s,
        /** @param {any} [node] @returns {any} */
        (m) => ({
          ...m,
          defaultChild: J("")
        })
      )
    ), g({ type: "node", path: [...s, _] });
  }, [B]), u.useCallback((s) => {
    B(
      /** @param {any} [prevRoot] @returns {any} */
      (p) => z(
        p,
        s,
        /** @param {any} [node] @returns {any} */
        (k) => ({
          ...k,
          defaultChild: null
        })
      )
    ), g({ type: "node", path: s });
  }, [B]);
  const ol = u.useCallback((s, p, k) => {
    k || B(
      /** @param {any} [prevRoot] @returns {any} */
      (m) => ge(
        m,
        s,
        p,
        /** @param {any} [branch] @returns {any} */
        (N) => ({
          ...N,
          child: J(O[0] || "")
        })
      )
    ), g({ type: "node", path: [...s, Pe(p)] });
  }, [O, B]), al = u.useCallback((s, p) => {
    B(
      /** @param {any} [prevRoot] @returns {any} */
      (k) => ge(
        k,
        s,
        p,
        /** @param {any} [branch] @returns {any} */
        (m) => ({
          ...m,
          child: null
        })
      )
    ), g({ type: "branch", nodePath: s, branchIndex: p });
  }, [B]), dl = u.useCallback((s) => {
    if (s.length === 0) {
      B(null), $(null), g(null);
      return;
    }
    const p = s.slice(0, -1), k = s[s.length - 1];
    if (k === _) {
      B(
        /** @param {any} [prevRoot] @returns {any} */
        (N) => z(
          N,
          p,
          /** @param {any} [node] @returns {any} */
          (L) => ({
            ...L,
            defaultChild: null
          })
        )
      ), g({ type: "node", path: p });
      return;
    }
    const m = Se(k);
    m >= 0 && (B(
      /** @param {any} [prevRoot] @returns {any} */
      (N) => ge(
        N,
        p,
        m,
        /** @param {any} [branch] @returns {any} */
        (L) => ({
          ...L,
          child: null
        })
      )
    ), g({ type: "branch", nodePath: p, branchIndex: m }));
  }, [B]), cl = u.useCallback((s, p) => {
    B(
      /** @param {any} [prevRoot] @returns {any} */
      (k) => z(
        k,
        s,
        /** @param {any} [node] @returns {any} */
        (m) => ({
          ...m,
          branches: m.branches.filter(
            /** @param {any} [_] @param {any} [index] @returns {any} */
            (N, L) => L !== p
          )
        })
      )
    ), g({ type: "node", path: s });
  }, [B]), pl = u.useCallback((s) => {
    $(null), g({ type: "node", path: s });
  }, []), Te = u.useCallback((s) => {
    if (s) {
      if ($(null), s.kind === "branch") {
        g({ type: "branch", nodePath: s.nodePath, branchIndex: s.branchIndex });
        return;
      }
      g({ type: "node", path: s.nodePath });
    }
  }, []), ul = u.useCallback(() => {
    if (!v || !P.length) return;
    const s = P[P.length - 1];
    if (!s || !s.node || !s.node.field) return;
    const p = [...s.path, _];
    $(null), B(
      /** @param {any} [prevRoot] @returns {any} */
      (k) => z(
        k,
        s.path,
        /** @param {any} [node] @returns {any} */
        (m) => ({
          ...m,
          defaultChild: m.defaultChild || J("")
        })
      )
    ), g({ type: "node", path: p });
  }, [P, v, B]), xl = u.useCallback((s, p) => {
    s === null || s === p || (B(
      /** @param {any} [prevRoot] @returns {any} */
      (k) => el(k, s, p)
    ), g({ type: "node", path: Fe(p) }), Le(null));
  }, [B]), fl = u.useCallback(() => {
    $(null), g(null);
  }, []), hl = u.useCallback(() => {
    if (!K.valid) {
      d && d(K.errors[0] || "Fix report validation errors before applying.", "error");
      return;
    }
    g(null);
  }, [K, d]), yl = u.useCallback(() => {
    if (!c || !c.request) return;
    const s = c.request, p = Array.isArray(c.nodePath) ? c.nodePath : [], k = zl(c.child), m = {
      ...Nl(s.field, s.value, c.title || c.rowLabel, ""),
      label: Z(c.title || c.rowLabel || s.value),
      sourceRowPath: Array.isArray(s.pathValues) ? s.pathValues.map(String).filter(Boolean) : [],
      sourcePathFields: Array.isArray(s.pathFields) ? s.pathFields.map(String).filter(Boolean) : [],
      child: k
    }, N = (G) => {
      const ae = Array.isArray(G.branches) ? G.branches : [], He = ae.findIndex(
        /** @param {any} [branch] @returns {any} */
        (be) => Ge(be, s.field, s.value)
      );
      return He >= 0 ? {
        ...G,
        branches: ae.map(
          /** @param {any} [branch] @param {any} [index] @returns {any} */
          (be, bl) => bl === He ? { ...m, _id: be._id || m._id } : be
        )
      } : {
        ...G,
        branches: [...ae, m]
      };
    }, L = z(v, p, N), ye = Ke(L, { allFields: O, valConfigs: a, data: i });
    if (!ye.valid) {
      d && d(ye.errors[0] || "Fix report validation errors before applying.", "error");
      return;
    }
    B(
      /** @param {any} [prevRoot] @returns {any} */
      (G) => z(G, p, N)
    ), $(null), g(null), d && d(`Applied settings for ${c.rowLabel || "row"}`, "info");
  }, [O, i, v, c, B, d, a]), Me = u.useCallback(() => {
    if (!v || !v.field) return;
    if (!K.valid) {
      d && d(K.errors[0] || "Fix report validation errors before saving.", "error");
      return;
    }
    const s = `report-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 6)}`, p = I.trim() || `Report ${(h || []).length + 1}`;
    D([
      ...h || [],
      {
        id: s,
        name: p,
        reportDef: JSON.parse(JSON.stringify(e)),
        layout: vl(f, a),
        createdAt: (/* @__PURE__ */ new Date()).toISOString()
      }
    ]), R(s), F(""), d && d(`Report "${p}" saved`, "info");
  }, [f, a, e, I, K, v, h, R, D, d]);
  return /* @__PURE__ */ l.jsxs("div", { style: { display: "flex", flexDirection: "column", gap: "18px", padding: "2px 0 8px" }, children: [
    (h || []).length > 0 && /* @__PURE__ */ l.jsxs("div", { children: [
      /* @__PURE__ */ l.jsxs("div", { style: E(r), children: [
        /* @__PURE__ */ l.jsx(S.Save, {}),
        " Saved Reports"
      ] }),
      /* @__PURE__ */ l.jsx("div", { style: { display: "flex", flexDirection: "column", gap: "6px" }, children: (h || []).map(
        /** @param {any} [report] @returns {any} */
        (s) => /* @__PURE__ */ l.jsxs(
          "div",
          {
            onClick: () => {
              jl(s, { setReportDef: t, setActiveReportId: R, setColFields: C, setValConfigs: b }), $(null), g({ type: "node", path: [] });
            },
            style: {
              display: "flex",
              alignItems: "center",
              gap: "8px",
              padding: "8px 10px",
              borderRadius: "10px",
              cursor: "pointer",
              background: s.id === A ? r.select || `${r.primary || "#2563EB"}14` : r.hover || "#F9FAFB",
              border: `1px solid ${s.id === A ? r.primary || "#2563EB" : r.border}`
            },
            children: [
              /* @__PURE__ */ l.jsx(S.Report, {}),
              /* @__PURE__ */ l.jsx("div", { style: { flex: 1, minWidth: 0, fontSize: "12px", fontWeight: 700, color: r.text, overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }, children: s.name }),
              /* @__PURE__ */ l.jsx(
                "button",
                {
                  type: "button",
                  onClick: (p) => {
                    p.stopPropagation(), D(
                      /** @param {any} [prev] @returns {any} */
                      (k) => (k || []).filter(
                        /** @param {any} [current] @returns {any} */
                        (m) => m.id !== s.id
                      )
                    ), A === s.id && R(null);
                  },
                  style: { background: "none", border: "none", cursor: "pointer", color: "#B91C1C", padding: "2px", flexShrink: 0 },
                  children: /* @__PURE__ */ l.jsx(S.Delete, {})
                }
              )
            ]
          },
          s.id
        )
      ) })
    ] }),
    /* @__PURE__ */ l.jsx(
      te,
      {
        theme: r,
        sectionId: "report-levels",
        title: "Report Levels",
        description: "Default hierarchy applied to every row unless a row override changes its children.",
        icon: /* @__PURE__ */ l.jsx(S.ReportLevel, {}),
        action: v && /* @__PURE__ */ l.jsxs("div", { style: { display: "flex", gap: "8px", flexWrap: "wrap" }, children: [
          typeof y == "function" && /* @__PURE__ */ l.jsxs(
            "button",
            {
              type: "button",
              onClick: () => y((s) => s === !1),
              style: T(r, w !== !1, !1),
              title: w !== !1 ? "Hide row gear column" : "Show row gear column",
              children: [
                /* @__PURE__ */ l.jsx(S.Settings, {}),
                " ",
                w !== !1 ? "Hide row gears" : "Show row gears"
              ]
            }
          ),
          /* @__PURE__ */ l.jsxs(
            "button",
            {
              type: "button",
              onClick: ul,
              disabled: !P.length || !P[P.length - 1].node.field,
              style: {
                ...T(r, !1, !1),
                opacity: !P.length || !P[P.length - 1].node.field ? 0.5 : 1,
                pointerEvents: !P.length || !P[P.length - 1].node.field ? "none" : "auto"
              },
              children: [
                /* @__PURE__ */ l.jsx(S.Add, {}),
                " Add next level"
              ]
            }
          )
        ] }),
        children: v ? /* @__PURE__ */ l.jsx("div", { style: { display: "flex", flexDirection: "column", gap: "8px" }, children: P.map(
          /** @param {any} [item] @returns {any} */
          (s) => /* @__PURE__ */ l.jsx(
            nl,
            {
              item: s,
              selected: !c && q(x) === q({ type: "node", path: s.path }),
              theme: r,
              sortByOptions: fe,
              getFieldLabel: Q,
              onSelect: () => pl(s.path),
              onDragStart: (
                /** @param {any} [event] @returns {any} */
                ((p) => {
                  Le(s.index), p.dataTransfer.effectAllowed = "move";
                })
              ),
              onDragOver: (
                /** @param {any} [event] @returns {any} */
                ((p) => p.preventDefault())
              ),
              onDrop: (
                /** @param {any} [event] @returns {any} */
                ((p) => {
                  p.preventDefault(), xl(il, s.index);
                })
              )
            },
            `default-level:${s.index}:${s.node._id}`
          )
        ) }) : /* @__PURE__ */ l.jsxs("div", { style: ce(r), children: [
          /* @__PURE__ */ l.jsx("div", { style: { fontSize: "14px", fontWeight: 800, color: r.text }, children: "Level 1" }),
          /* @__PURE__ */ l.jsxs("div", { children: [
            /* @__PURE__ */ l.jsx("div", { style: E(r), children: "Break Down By" }),
            /* @__PURE__ */ l.jsxs(
              X,
              {
                size: "sm",
                "aria-label": "Level 1 field",
                value: "",
                onChange: (s) => {
                  s.target.value && sl(s.target.value);
                },
                style: { ...V(r), width: "100%" },
                children: [
                  /* @__PURE__ */ l.jsx("option", { value: "", children: "Select field..." }),
                  O.map(
                    /** @param {any} [field] @returns {any} */
                    (s) => /* @__PURE__ */ l.jsx("option", { value: s, children: Q(s) }, s)
                  )
                ]
              }
            )
          ] })
        ] })
      }
    ),
    v && /* @__PURE__ */ l.jsx(
      te,
      {
        theme: r,
        sectionId: "report-outline",
        title: "Report Outline",
        description: "Default levels plus every row override, shown as a separate map of Default children.",
        icon: /* @__PURE__ */ l.jsx(S.Report, {}),
        children: /* @__PURE__ */ l.jsx("div", { style: { display: "flex", flexDirection: "column", gap: "8px" }, children: U.map(
          /** @param {any} [item] @returns {any} */
          (s) => s.kind === "branch" ? /* @__PURE__ */ l.jsx(
            Kl,
            {
              item: s,
              selected: !c && q(x) === q({
                type: "branch",
                nodePath: s.nodePath,
                branchIndex: s.branchIndex
              }),
              theme: r,
              onSelect: () => Te(s)
            },
            `outline-branch:${le(s.nodePath)}:${s.branchIndex}:${s.branch._id}`
          ) : /* @__PURE__ */ l.jsx(
            Vl,
            {
              item: s,
              selected: !c && q(x) === q({ type: "node", path: s.nodePath }),
              theme: r,
              sortByOptions: fe,
              getFieldLabel: Q,
              onSelect: () => Te(s)
            },
            `outline-node:${le(s.nodePath)}:${s.node._id}`
          )
        ) })
      }
    ),
    v && c && /* @__PURE__ */ l.jsx("div", { ref: xe, children: /* @__PURE__ */ l.jsx(
      te,
      {
        theme: r,
        sectionId: "selected-row",
        title: "Selected Row",
        description: "Configure Custom children for the row gear you clicked.",
        icon: /* @__PURE__ */ l.jsx(S.Settings, {}),
        children: /* @__PURE__ */ l.jsx(
          Jl,
          {
            draft: c,
            allFields: O,
            getFieldLabel: Q,
            sortByOptions: fe,
            theme: r,
            onChange: $,
            onApply: yl,
            onCancel: fl
          }
        )
      }
    ) }),
    v && !c && x && ee && ee.type === "node" && /* @__PURE__ */ l.jsx("div", { ref: xe, children: /* @__PURE__ */ l.jsx(
      te,
      {
        theme: r,
        sectionId: "selected-level",
        title: "Selected Level",
        description: "Edit the selected default level or override child level.",
        icon: /* @__PURE__ */ l.jsx(S.Edit, {}),
        children: /* @__PURE__ */ l.jsx(
          Gl,
          {
            item: P.find(
              /** @param {any} [item] @returns {any} */
              (s) => Ce(s.path, x.path)
            ) || (oe ? { ...oe, path: oe.nodePath } : { path: x.path, levelNumber: x.path.length + 1 }),
            node: ee.node,
            allFields: O,
            getFieldLabel: Q,
            sortByOptions: fe,
            theme: r,
            onUpdate: (
              /** @param {any} [nextNode] @returns {any} */
              ((s) => Oe(x.path, s))
            ),
            onApply: hl,
            onRemove: () => dl(x.path),
            onEditFilter: () => ue(x.path),
            titleLabel: "Title"
          }
        )
      }
    ) }),
    v && !c && x && ee && ee.type === "branch" && oe && /* @__PURE__ */ l.jsx("div", { ref: xe, children: /* @__PURE__ */ l.jsx(
      te,
      {
        theme: r,
        sectionId: "row-override",
        title: "Row Override",
        description: "Override applies to this row only. Configure its rule and Custom children.",
        icon: /* @__PURE__ */ l.jsx(S.Settings, {}),
        children: /* @__PURE__ */ l.jsx(
          ql,
          {
            item: oe,
            branch: ee.branch,
            theme: r,
            onUpdate: (
              /** @param {any} [nextBranch] @returns {any} */
              ((s) => _e(x.nodePath, x.branchIndex, s))
            ),
            onEditCondition: () => pe({ nodePath: x.nodePath, branchIndex: x.branchIndex }),
            onOpenCustomChildren: () => ol(x.nodePath, x.branchIndex, !!ee.branch.child),
            onRemoveCustomChildren: () => al(x.nodePath, x.branchIndex),
            onRemove: () => cl(x.nodePath, x.branchIndex)
          }
        )
      }
    ) }),
    /* @__PURE__ */ l.jsxs(
      te,
      {
        theme: r,
        sectionId: "save-report",
        title: "Save Report",
        description: "Store the current report levels and row overrides.",
        icon: /* @__PURE__ */ l.jsx(S.Save, {}),
        children: [
          /* @__PURE__ */ l.jsx(Ml, { validation: K, theme: r, empty: !v }),
          /* @__PURE__ */ l.jsxs("div", { style: { display: "flex", gap: "8px" }, children: [
            /* @__PURE__ */ l.jsx(
              "input",
              {
                value: I,
                onChange: (s) => F(s.target.value),
                onKeyDown: (s) => {
                  s.key === "Enter" && Me();
                },
                placeholder: "Report name...",
                style: { ...V(r), flex: 1 }
              }
            ),
            /* @__PURE__ */ l.jsxs(
              "button",
              {
                type: "button",
                onClick: Me,
                disabled: !v || !v.field || !K.valid,
                style: {
                  display: "inline-flex",
                  alignItems: "center",
                  gap: "6px",
                  background: r.primary || "#2563EB",
                  border: "none",
                  borderRadius: "9px",
                  padding: "8px 14px",
                  fontSize: "12px",
                  fontWeight: 800,
                  color: "#fff",
                  cursor: "pointer",
                  opacity: !v || !v.field || !K.valid ? 0.5 : 1
                },
                children: [
                  /* @__PURE__ */ l.jsx(S.Save, {}),
                  " Save"
                ]
              }
            )
          ] })
        ]
      }
    ),
    W && ke && /* @__PURE__ */ l.jsx(
      De,
      {
        condition: ke.condition,
        allFields: O,
        getFieldLabel: Q,
        theme: r,
        onSave: (
          /** @param {any} [nextCondition] @returns {any} */
          ((s) => {
            _e(W.nodePath, W.branchIndex, {
              ...ke,
              condition: s
            });
          })
        ),
        onClose: () => pe(null)
      }
    ),
    ie && (() => {
      const s = re(v, ie);
      return s ? /* @__PURE__ */ l.jsx(
        De,
        {
          title: "Edit level filter",
          description: "Rows that don't match are grouped into 'Others' to keep totals intact. Applies to this level and all its children.",
          condition: s.filters || Re(),
          allFields: O,
          getFieldLabel: Q,
          theme: r,
          onSave: (
            /** @param {any} [nextCondition] @returns {any} */
            ((p) => {
              Oe(ie, {
                ...s,
                filters: p.clauses.length > 0 ? p : null
              });
            })
          ),
          onClose: () => ue(null)
        }
      ) : null;
    })()
  ] });
}
export {
  Xl as ReportEditor,
  Ke as validateReportDefinition
};
