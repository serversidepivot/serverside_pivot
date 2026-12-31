import { s as U, d as X, e as Y, h as Z, j as B, k as v, l as tt, m as st, n as D, o as ot, p as et, b as nt, t as rt, q as at, u as it, v as lt, w as ct } from "./index-BnjNEZbf.js";
const G = (s) => s == null ? "" : String(s);
function dt(s, N) {
  var M;
  const { colCombinations: h, filteredRows: w } = N, { naturalSort: V } = s.sortOptions, S = (M = s.reportDef) == null ? void 0 : M.root, q = new Set((s.expandedAll ? s.collapsedPaths : s.expandedPaths).map((t) => t.join("|||"))), R = {}, O = { ...s, showRowTotals: !0 }, b = (t) => tt(t, O, h, R), d = b(w), z = new Set(Object.keys(d)), T = U(s, h), H = s.valConfigs.filter(X).flatMap((t) => Y(t, s, h)), C = (t) => {
    const e = s.valConfigs.find((n) => lt(n) === t) ?? s.valConfigs.find((n) => (n.agg === "formula" ? n.field : `${n.field}_${n.agg}`) === t);
    return e ? ct(e, s) : t;
  }, I = ({ field: t, sortBy: e, sortDir: n, sortAbs: l }) => rt(e ? at([{
    id: e === "__field__" ? t : C(e),
    desc: n !== "asc",
    ...l ? { absoluteSort: !0 } : {}
  }], s.sortOptions) : s.sorting.filter(({ id: a }) => a === t || z.has(a)), w), j = (t, { fields: e, members: n }, l) => {
    const a = n.map(G);
    return {
      ...l,
      ...Object.fromEntries(e.map((u, f) => [u, n[f]])),
      _id: a[a.length - 1],
      _path: a.join("|||"),
      _pathFields: e,
      _pivotPath: n,
      _levelField: t.field,
      _levelLabel: t.label || t.field,
      depth: e.length - 1,
      _has_children: !1,
      _is_expanded: !1
    };
  }, _ = [], y = (t, e, n) => {
    Object.assign(e, n);
    const { labelPrefix: l = "", labelSuffix: a = "" } = t.format || {};
    e._reportFormat = t.format || {}, e._reportDisplayLabel = `${l}${G(e._label ?? e._id)}${a}`, _.push(e);
  }, k = (t, e, n) => {
    var A, E, L;
    const { field: l, topN: a } = t, u = [...e.fields, l], f = /* @__PURE__ */ new Map();
    for (const o of st(n, [l], 0, [])) {
      const i = [...e.members, o.rows[0][l] ?? null];
      f.set(j(t, { fields: u, members: i }, b(o.rows)), o.rows);
    }
    const P = new Map([...f.keys()].map((o) => [o, D(o, T, d, !0)])), K = [...I(t), { id: l, desc: !1 }], g = [...f.keys()].sort((o, i) => ot(P.get(o), P.get(i), K, V));
    B(g, null, d, O, h);
    const $ = (o, i) => it(o, (r) => i[u.includes(r) ? r : C(r)]), F = new Set(g.filter((o) => $(t.filters, o)).slice(0, a ?? void 0));
    for (const o of F) {
      const i = o._pivotPath, r = (A = t.branches) == null ? void 0 : A.find(({ condition: c }) => $(c, o)), J = t.branches || (E = Object.entries(t.childrenByValue || {}).find(([c]) => et(c, i[i.length - 1]))) == null ? void 0 : E[1], m = [r == null ? void 0 : r.child, J, t.defaultChild].find((c) => c == null ? void 0 : c.field), Q = nt(i.map((c) => c === null ? null : String(c))), W = !!m && q.has(Q) !== s.expandedAll;
      y(t, o, {
        _has_children: !!m,
        _is_expanded: W,
        ...r != null && r.label ? { _label: r.label } : {},
        ...a ? { _levelTopN: a, ...g.length > a ? { _groupTotalCount: g.length } : {} } : {}
      }), m && W && k(m, { fields: u, members: i }, f.get(o));
    }
    const x = g.filter((o) => !F.has(o));
    if (x.length > 0 && ((L = t.format) == null ? void 0 : L.showSubtotal) !== !1) {
      const o = D(b(x.flatMap((r) => f.get(r))), T, d);
      H.forEach((r) => {
        o[r] = null;
      });
      const i = { fields: u, members: [...e.members, "__other__"] };
      y(t, j(t, i, o), {
        [l]: "Other",
        _id: "Other",
        _label: "Other",
        _isOther: !0,
        _otherCount: x.length
      });
    }
  };
  k(S, { fields: [], members: [] }, w);
  const p = s.includeGrandTotal ? Z(d, S.field) : null;
  return B([], p, d, O, h), s.showRowTotals || v(p ? [..._, p] : _, s), { rows: _, grandTotalRow: p, formulaErrors: R };
}
export {
  dt as buildReportRows
};
