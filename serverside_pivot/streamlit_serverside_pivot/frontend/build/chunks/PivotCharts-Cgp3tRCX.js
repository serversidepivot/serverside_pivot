import { x as e, I as nt, T as et, y as rr, z as Gr, A as on, B as Nr, D as Pt, E as Ct, F as xe, G as an, H as Ae, J as ln, K as Pr, L as cn, M as cr, N as Ir, O as Hr, P as fr, Q as Fr, R as dn, U as At, V as Yr, W as Or, X as $r, Y as un, Z as xn, _ as pn, $ as fn, a0 as Ur, a1 as Kr, a2 as hn, a3 as gn, a4 as bn, a5 as yn, a6 as vn, a7 as hr, a8 as mn, a9 as jn, aa as kn, ab as wn, ac as Vr, ad as Sn, ae as Mn, af as Cn, ag as _r, ah as An, ai as $n, aj as Wn } from "./index-BnjNEZbf.js";
import { a as v, R as pt } from "./charts-DthW1Q8W.js";
function zn(t, n, c) {
  const g = Math.min(n.width, Math.max(0, c.width - 16)), m = Math.max(0, c.height - 8 - t.bottom - 6), C = Math.max(0, t.top - 6 - 8), S = n.height > m && C > m, E = S ? C : m, W = Math.min(n.height, E);
  return {
    left: Math.max(8, Math.min(t.right - g, c.width - 8 - g)),
    top: S ? t.top - 6 - W : t.bottom + 6,
    maxWidth: Math.max(0, c.width - 16),
    maxHeight: E
  };
}
function Ln(t, n) {
  var S;
  const c = v.useRef(null), i = v.useRef(null), [r, g] = v.useState(null), m = (S = c.current) == null ? void 0 : S.ownerDocument, C = (m == null ? void 0 : m.fullscreenElement) || (m == null ? void 0 : m.body);
  return v.useLayoutEffect(() => {
    if (!t || !c.current || !i.current) return;
    const E = c.current, W = i.current, O = E.ownerDocument, Q = O.defaultView, Z = () => g(zn(
      E.getBoundingClientRect(),
      { width: W.offsetWidth, height: W.scrollHeight + 2 },
      { width: O.documentElement.clientWidth, height: O.documentElement.clientHeight }
    )), s = () => Array.from(W.querySelectorAll('[role="menuitem"]:not(:disabled)')), _ = (Y = !1) => {
      n(!1), g(null), Y && E.focus();
    }, X = (Y) => {
      var de;
      const T = ((de = Y.composedPath) == null ? void 0 : de.call(Y)) || [];
      [E, W].some((ee) => T.includes(ee) || ee.contains(Y.target)) || _();
    }, pe = (Y) => {
      var T, de;
      if (Y.key === "Escape")
        Y.preventDefault(), Y.stopPropagation(), _(!0);
      else if (["ArrowDown", "ArrowUp", "Home", "End"].includes(Y.key)) {
        if (!W.contains(Y.target) && !((T = Y.composedPath) != null && T.call(Y).includes(E))) return;
        Y.preventDefault();
        const ee = s(), ae = ee.indexOf(O.activeElement), Fe = Y.key === "Home" ? 0 : Y.key === "End" ? ee.length - 1 : (ae + (Y.key === "ArrowUp" ? -1 : 1) + ee.length) % ee.length;
        (de = ee[Fe]) == null || de.focus();
      } else Y.key === "Tab" && _(!0);
    };
    Z(), O.addEventListener("mousedown", X, !0), O.addEventListener("keydown", pe, !0), O.addEventListener("scroll", Z, !0), Q.addEventListener("resize", Z);
    const z = typeof Q.ResizeObserver == "function" ? new Q.ResizeObserver(Z) : null;
    return z == null || z.observe(E), z == null || z.observe(W), () => {
      O.removeEventListener("mousedown", X, !0), O.removeEventListener("keydown", pe, !0), O.removeEventListener("scroll", Z, !0), Q.removeEventListener("resize", Z), z == null || z.disconnect();
    };
  }, [t, C, n]), v.useLayoutEffect(() => {
    var E, W;
    t && r && ((W = (E = i.current) == null ? void 0 : E.querySelector('[role="menuitem"]:not(:disabled)')) == null || W.focus());
  }, [t, !!r]), { anchorRef: c, menuRef: i, position: r, portalTarget: C };
}
const zr = [
  { value: "solid", label: "Solid", dash: "none" },
  { value: "dashed", label: "Dashed", dash: "8 4" },
  { value: "dotted", label: "Dotted", dash: "2 4" },
  { value: "dot-dash", label: "Dot-Dash", dash: "8 4 2 4" }
], gr = (t) => {
  const n = zr.find((c) => c.value === t);
  return n && n.dash !== "none" ? n.dash : void 0;
}, Wr = [
  { value: "vertical", label: "Vertical", x1: "0", y1: "0", x2: "0", y2: "1" },
  { value: "horizontal", label: "Horizontal", x1: "0", y1: "0", x2: "1", y2: "0" },
  { value: "diagonal", label: "Diagonal", x1: "0", y1: "0", x2: "1", y2: "1" }
], Bn = (t, n) => {
  const c = (Number(n) || 70) / 100;
  return [
    { offset: "0%", stopOpacity: String(Math.min(1, c + 0.2)) },
    { offset: "100%", stopOpacity: String(c) }
  ];
}, En = ["bottom", "top", "none"], Rn = ({ legendPosition: t, onChange: n, theme: c }) => {
  const i = (r, g) => ({
    border: `1px solid ${r === t ? c.primary : c.border}`,
    background: r === t ? c.select : c.headerSubtleBg || c.hover,
    color: r === t ? c.primary : c.text,
    borderRadius: c.radiusSm || "8px",
    padding: "5px 10px",
    fontSize: "11px",
    fontWeight: 700,
    cursor: "pointer"
  });
  return /* @__PURE__ */ e.jsx("div", { style: { display: "flex", gap: "5px" }, children: En.map((r) => /* @__PURE__ */ e.jsx("button", { type: "button", onClick: () => n(r), style: i(r), children: r.charAt(0).toUpperCase() + r.slice(1) }, r)) });
}, Dn = [
  { value: "none", label: "Natural" },
  { value: "value_desc", label: "Val ↓" },
  { value: "value_asc", label: "Val ↑" },
  { value: "alpha_asc", label: "A→Z" },
  { value: "alpha_desc", label: "Z→A" }
], Nn = (t, n) => {
  if (!Array.isArray(t) || n === "none" || !n) return t;
  const c = [...t];
  if (n === "alpha_asc") return c.sort((r, g) => String(r.name || "").localeCompare(String(g.name || "")));
  if (n === "alpha_desc") return c.sort((r, g) => String(g.name || "").localeCompare(String(r.name || "")));
  const i = (r) => (r.values || []).reduce(
    /** @param {any} [acc] @param {any} [v] @returns {any} */
    (g, m) => g + (Number.isFinite(Number(m)) ? Number(m) : 0),
    0
  );
  return n === "value_desc" ? c.sort((r, g) => i(g) - i(r)) : n === "value_asc" ? c.sort((r, g) => i(r) - i(g)) : c;
}, Pn = ({ series: t, lineDashStyles: n, onChange: c, seriesColors: i, paletteColors: r, getColorForIndex: g, theme: m, compactInputStyle: C }) => !Array.isArray(t) || t.length === 0 ? null : /* @__PURE__ */ e.jsx("div", { style: { display: "flex", flexDirection: "column", gap: "5px" }, children: t.slice(0, 16).map((S, E) => {
  const W = i && i[S.name] || g(E, m, r), O = n && n[S.name] || "solid";
  return /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", alignItems: "center", gap: "6px" }, children: [
    /* @__PURE__ */ e.jsx("span", { style: { width: "10px", height: "10px", borderRadius: "50%", background: W, flexShrink: 0 } }),
    /* @__PURE__ */ e.jsx("span", { style: { fontSize: "11px", color: m.text, flex: 1, overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }, children: S.name || `Series ${E + 1}` }),
    /* @__PURE__ */ e.jsx(
      et,
      {
        size: "sm",
        "aria-label": `${S.name || "Series"} dash style`,
        value: O,
        onChange: (Q) => c({ ...n, [S.name]: Q.target.value }),
        style: { ...C, width: "88px", flexShrink: 0 },
        children: zr.map((Q) => /* @__PURE__ */ e.jsx("option", { value: Q.value, children: Q.label }, Q.value))
      }
    )
  ] }, S.name || E);
}) }), In = ({ customColors: t, onChange: n, theme: c, compactInputStyle: i }) => {
  const r = Array.isArray(t) && t.length > 0 ? t : ["#2563EB", "#F97316", "#0F766E", "#7C3AED", "#DC2626", "#0891B2"], g = (S, E) => {
    const W = [...r];
    W[S] = E, n(W);
  }, m = () => n([...r, "#888888"]), C = (S) => n(r.filter(
    /** @param {any} [_] @param {any} [i] @returns {any} */
    (E, W) => W !== S
  ));
  return /* @__PURE__ */ e.jsx("div", { style: { display: "flex", flexDirection: "column", gap: "5px" }, children: /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", flexWrap: "wrap", gap: "4px", alignItems: "center" }, children: [
    r.map(
      /** @param {any} [hex] @param {any} [i] @returns {any} */
      (S, E) => /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", flexDirection: "column", alignItems: "center", gap: "2px" }, children: [
        /* @__PURE__ */ e.jsx(
          "input",
          {
            type: "color",
            value: S,
            onChange: (W) => g(E, W.target.value),
            style: { width: "28px", height: "28px", padding: 0, border: `1px solid ${c.border}`, borderRadius: "4px", cursor: "pointer", background: "none" },
            title: `Color ${E + 1}`
          }
        ),
        r.length > 2 && /* @__PURE__ */ e.jsx("button", { type: "button", onClick: () => C(E), title: "Remove color", style: { border: "none", background: "none", color: c.textSec, cursor: "pointer", padding: 0, lineHeight: 1, display: "inline-flex", alignItems: "center" }, children: /* @__PURE__ */ e.jsx("span", { style: { display: "inline-flex", transform: "scale(0.72)" }, children: /* @__PURE__ */ e.jsx(nt.Close, {}) }) })
      ] }, E)
    ),
    r.length < 12 && /* @__PURE__ */ e.jsx("button", { type: "button", onClick: m, style: { ...i, padding: "5px 8px", flexShrink: 0 }, children: "+" })
  ] }) });
}, ze = 16, Hn = ({ color: t }) => /* @__PURE__ */ e.jsxs("svg", { width: ze, height: ze, viewBox: "0 0 16 16", fill: "none", children: [
  /* @__PURE__ */ e.jsx("rect", { x: "1", y: "9", width: "4", height: "6", fill: t, opacity: "0.85", rx: "0.5" }),
  /* @__PURE__ */ e.jsx("rect", { x: "6", y: "5", width: "4", height: "10", fill: t, opacity: "0.85", rx: "0.5" }),
  /* @__PURE__ */ e.jsx("rect", { x: "11", y: "7", width: "4", height: "8", fill: t, opacity: "0.85", rx: "0.5" })
] }), Fn = ({ color: t }) => /* @__PURE__ */ e.jsxs("svg", { width: ze, height: ze, viewBox: "0 0 16 16", fill: "none", children: [
  /* @__PURE__ */ e.jsx("polyline", { points: "1,13 5,7 9,10 15,3", stroke: t, strokeWidth: "1.8", strokeLinecap: "round", strokeLinejoin: "round" }),
  /* @__PURE__ */ e.jsx("circle", { cx: "1", cy: "13", r: "1.4", fill: t }),
  /* @__PURE__ */ e.jsx("circle", { cx: "5", cy: "7", r: "1.4", fill: t }),
  /* @__PURE__ */ e.jsx("circle", { cx: "9", cy: "10", r: "1.4", fill: t }),
  /* @__PURE__ */ e.jsx("circle", { cx: "15", cy: "3", r: "1.4", fill: t })
] }), Yn = ({ color: t }) => /* @__PURE__ */ e.jsxs("svg", { width: ze, height: ze, viewBox: "0 0 16 16", fill: "none", children: [
  /* @__PURE__ */ e.jsx("path", { d: "M8,8 L8,1 A7,7 0 0,1 15,8 Z", fill: t, opacity: "0.9" }),
  /* @__PURE__ */ e.jsx("path", { d: "M8,8 L15,8 A7,7 0 0,1 6,15 Z", fill: t, opacity: "0.55" }),
  /* @__PURE__ */ e.jsx("path", { d: "M8,8 L6,15 A7,7 1 1,1 8,1 Z", fill: t, opacity: "0.3" })
] }), On = ({ color: t }) => /* @__PURE__ */ e.jsxs("svg", { width: ze, height: ze, viewBox: "0 0 16 16", fill: "none", children: [
  /* @__PURE__ */ e.jsx("circle", { cx: "3", cy: "12", r: "1.8", fill: t, opacity: "0.85" }),
  /* @__PURE__ */ e.jsx("circle", { cx: "7", cy: "5", r: "1.8", fill: t, opacity: "0.85" }),
  /* @__PURE__ */ e.jsx("circle", { cx: "12", cy: "9", r: "1.8", fill: t, opacity: "0.85" }),
  /* @__PURE__ */ e.jsx("circle", { cx: "13", cy: "3", r: "1.8", fill: t, opacity: "0.85" }),
  /* @__PURE__ */ e.jsx("circle", { cx: "5", cy: "11", r: "1.8", fill: t, opacity: "0.85" })
] }), Vn = ({ color: t }) => /* @__PURE__ */ e.jsxs("svg", { width: ze, height: ze, viewBox: "0 0 16 16", fill: "none", children: [
  /* @__PURE__ */ e.jsx("rect", { x: "1", y: "9", width: "4", height: "6", fill: t, opacity: "0.5", rx: "0.5" }),
  /* @__PURE__ */ e.jsx("rect", { x: "6", y: "5", width: "4", height: "10", fill: t, opacity: "0.5", rx: "0.5" }),
  /* @__PURE__ */ e.jsx("rect", { x: "11", y: "8", width: "4", height: "7", fill: t, opacity: "0.5", rx: "0.5" }),
  /* @__PURE__ */ e.jsx("polyline", { points: "1,9 5,4 9,7 15,2", stroke: t, strokeWidth: "1.8", strokeLinecap: "round", strokeLinejoin: "round" })
] }), _n = ({ color: t }) => /* @__PURE__ */ e.jsxs("svg", { width: ze, height: ze, viewBox: "0 0 16 16", fill: "none", children: [
  /* @__PURE__ */ e.jsx("rect", { x: "1", y: "4", width: "3", height: "7", fill: t, opacity: "0.85", rx: "0.5" }),
  /* @__PURE__ */ e.jsx("rect", { x: "5", y: "8", width: "3", height: "3", fill: t, opacity: "0.5", rx: "0.5" }),
  /* @__PURE__ */ e.jsx("rect", { x: "9", y: "5", width: "3", height: "6", fill: t, opacity: "0.85", rx: "0.5" }),
  /* @__PURE__ */ e.jsx("rect", { x: "13", y: "10", width: "3", height: "1", fill: t, opacity: "0.4", rx: "0.5" }),
  /* @__PURE__ */ e.jsx("line", { x1: "0", y1: "15", x2: "16", y2: "15", stroke: t, strokeWidth: "0.7", opacity: "0.35" })
] }), Xn = ({ color: t }) => /* @__PURE__ */ e.jsxs("svg", { width: ze, height: ze, viewBox: "0 0 16 16", fill: "none", children: [
  /* @__PURE__ */ e.jsx("rect", { x: "2", y: "6", width: "12", height: "5", fill: "none", stroke: t, strokeWidth: "1.2", rx: "1", opacity: "0.85" }),
  /* @__PURE__ */ e.jsx("line", { x1: "8", y1: "6", x2: "8", y2: "11", stroke: t, strokeWidth: "1.2", opacity: "0.85" }),
  /* @__PURE__ */ e.jsx("line", { x1: "5", y1: "3", x2: "5", y2: "13", stroke: t, strokeWidth: "1.1", opacity: "0.55" }),
  /* @__PURE__ */ e.jsx("line", { x1: "11", y1: "3", x2: "11", y2: "13", stroke: t, strokeWidth: "1.1", opacity: "0.55" }),
  /* @__PURE__ */ e.jsx("line", { x1: "4", y1: "3", x2: "6", y2: "3", stroke: t, strokeWidth: "1.1", opacity: "0.55" }),
  /* @__PURE__ */ e.jsx("line", { x1: "10", y1: "3", x2: "12", y2: "3", stroke: t, strokeWidth: "1.1", opacity: "0.55" }),
  /* @__PURE__ */ e.jsx("line", { x1: "4", y1: "13", x2: "6", y2: "13", stroke: t, strokeWidth: "1.1", opacity: "0.55" }),
  /* @__PURE__ */ e.jsx("line", { x1: "10", y1: "13", x2: "12", y2: "13", stroke: t, strokeWidth: "1.1", opacity: "0.55" })
] }), Tn = ({ color: t }) => /* @__PURE__ */ e.jsxs("svg", { width: ze, height: ze, viewBox: "0 0 16 16", fill: "none", children: [
  /* @__PURE__ */ e.jsx("polygon", { points: "8,2 14,6 12,13 4,13 2,6", fill: "none", stroke: t, strokeWidth: "1", opacity: "0.35" }),
  /* @__PURE__ */ e.jsx("polygon", { points: "8,5 11,7.5 9.5,11 6.5,11 5,7.5", fill: t, opacity: "0.65" })
] }), Gn = ({ color: t }) => /* @__PURE__ */ e.jsxs("svg", { width: ze, height: ze, viewBox: "0 0 16 16", fill: "none", children: [
  /* @__PURE__ */ e.jsx("rect", { x: "1", y: "1", width: "4", height: "4", fill: t, opacity: "0.9", rx: "0.5" }),
  /* @__PURE__ */ e.jsx("rect", { x: "6", y: "1", width: "4", height: "4", fill: t, opacity: "0.4", rx: "0.5" }),
  /* @__PURE__ */ e.jsx("rect", { x: "11", y: "1", width: "4", height: "4", fill: t, opacity: "0.7", rx: "0.5" }),
  /* @__PURE__ */ e.jsx("rect", { x: "1", y: "6", width: "4", height: "4", fill: t, opacity: "0.3", rx: "0.5" }),
  /* @__PURE__ */ e.jsx("rect", { x: "6", y: "6", width: "4", height: "4", fill: t, opacity: "0.85", rx: "0.5" }),
  /* @__PURE__ */ e.jsx("rect", { x: "11", y: "6", width: "4", height: "4", fill: t, opacity: "0.5", rx: "0.5" }),
  /* @__PURE__ */ e.jsx("rect", { x: "1", y: "11", width: "4", height: "4", fill: t, opacity: "0.6", rx: "0.5" }),
  /* @__PURE__ */ e.jsx("rect", { x: "6", y: "11", width: "4", height: "4", fill: t, opacity: "0.95", rx: "0.5" }),
  /* @__PURE__ */ e.jsx("rect", { x: "11", y: "11", width: "4", height: "4", fill: t, opacity: "0.35", rx: "0.5" })
] }), Un = ({ color: t }) => /* @__PURE__ */ e.jsxs("svg", { width: ze, height: ze, viewBox: "0 0 16 16", fill: "none", children: [
  /* @__PURE__ */ e.jsx("rect", { x: "1", y: "9", width: "5", height: "6", fill: t, opacity: "0.65", rx: "0.5" }),
  /* @__PURE__ */ e.jsx("rect", { x: "7", y: "4", width: "5", height: "11", fill: t, opacity: "0.85", rx: "0.5" }),
  /* @__PURE__ */ e.jsx("polygon", { points: "1,9 4,5 9,5 7,9", fill: t, opacity: "0.45" }),
  /* @__PURE__ */ e.jsx("polygon", { points: "7,4 12,4 12,9 7,9", fill: t, opacity: "0.55" })
] }), Kn = ({ color: t }) => /* @__PURE__ */ e.jsxs("svg", { width: ze, height: ze, viewBox: "0 0 16 16", fill: "none", children: [
  /* @__PURE__ */ e.jsx("rect", { x: "4", y: "1", width: "8", height: "5", fill: t, opacity: "0.85", rx: "1" }),
  /* @__PURE__ */ e.jsx("rect", { x: "1", y: "10", width: "6", height: "5", fill: t, opacity: "0.6", rx: "1" }),
  /* @__PURE__ */ e.jsx("rect", { x: "9", y: "10", width: "6", height: "5", fill: t, opacity: "0.6", rx: "1" }),
  /* @__PURE__ */ e.jsx("line", { x1: "8", y1: "6", x2: "4", y2: "10", stroke: t, strokeWidth: "1", opacity: "0.45" }),
  /* @__PURE__ */ e.jsx("line", { x1: "8", y1: "6", x2: "12", y2: "10", stroke: t, strokeWidth: "1", opacity: "0.45" })
] }), Xr = [
  { name: "Bar", Icon: Hn, types: [{ value: "bar", label: "Bar / Column" }] },
  { name: "Line / Area", Icon: Fn, types: [{ value: "line", label: "Line" }, { value: "area", label: "Area" }, { value: "sparkline", label: "Sparkline" }] },
  { name: "Pie / Donut", Icon: Yn, types: [{ value: "pie", label: "Pie" }, { value: "donut", label: "Donut" }] },
  { name: "Scatter", Icon: On, types: [{ value: "scatter", label: "Scatter" }, { value: "bubble", label: "Bubble" }] },
  { name: "Combo", Icon: Vn, types: [{ value: "combo", label: "Combo" }] },
  { name: "Waterfall", Icon: _n, types: [{ value: "waterfall", label: "Waterfall" }, { value: "range", label: "Range" }] },
  { name: "Statistical", Icon: Xn, types: [{ value: "histogram", label: "Histogram" }, { value: "boxplot", label: "Box Plot" }, { value: "funnel", label: "Funnel" }] },
  { name: "Radial", Icon: Tn, types: [{ value: "radar", label: "Radar" }, { value: "nightingale", label: "Nightingale" }] },
  { name: "Heatmap", Icon: Gn, types: [{ value: "heatmap", label: "Heatmap" }] },
  { name: "3D", Icon: Un, types: [{ value: "bar3d", label: "3D Bar" }, { value: "line3d", label: "3D Line" }, { value: "scatter3d", label: "3D Scatter" }] },
  { name: "Hierarchical", Icon: Kn, types: [{ value: "icicle", label: "Icicle" }, { value: "sunburst", label: "Sunburst" }, { value: "sankey", label: "Sankey" }], hierarchyOnly: !0 }
], Zn = ({ chartType: t, onChange: n, theme: c, includeHierarchyCharts: i = !0 }) => {
  const [r, g] = v.useState(null), m = i ? Xr : Xr.filter((C) => !C.hierarchyOnly);
  return /* @__PURE__ */ e.jsx("div", { style: { display: "flex", flexDirection: "column", gap: "3px" }, children: m.map(
    /** @param {any} p0 @returns {any} */
    ({ name: C, Icon: S, types: E }) => {
      const W = E.some(
        /** @param {any} [t] @returns {any} */
        (_) => _.value === t
      ), O = E.find(
        /** @param {any} [t] @returns {any} */
        (_) => _.value === t
      ), Q = E.length === 1, Z = r === C || W, s = W ? c.primary : c.textSec || c.text;
      return /* @__PURE__ */ e.jsxs("div", { children: [
        /* @__PURE__ */ e.jsxs(
          "button",
          {
            type: "button",
            "aria-expanded": Q ? void 0 : Z,
            onClick: () => {
              Q ? n(E[0].value) : g(Z && !W ? null : C);
            },
            style: {
              width: "100%",
              display: "flex",
              alignItems: "center",
              gap: "7px",
              padding: "5px 8px",
              border: `1px solid ${W ? c.primary : c.border}`,
              background: W ? c.select : c.headerSubtleBg || c.hover,
              color: W ? c.primary : c.text,
              borderRadius: c.radiusSm || "8px",
              fontSize: "11px",
              fontWeight: W ? 700 : 600,
              cursor: "pointer",
              textAlign: "left"
            },
            children: [
              /* @__PURE__ */ e.jsx(S, { color: s }),
              /* @__PURE__ */ e.jsx("span", { style: { flex: 1 }, children: O ? O.label : C }),
              !Q && /* @__PURE__ */ e.jsx("span", { style: { display: "inline-flex", alignItems: "center", color: s, transform: Z ? "scale(0.8) rotate(0deg)" : "scale(0.8) rotate(-90deg)", transition: "transform 0.15s", flexShrink: 0 }, children: /* @__PURE__ */ e.jsx(nt.ChevronDown, {}) })
            ]
          }
        ),
        !Q && Z && /* @__PURE__ */ e.jsx("div", { style: { display: "flex", flexWrap: "wrap", gap: "3px", padding: "4px 0 2px 24px" }, children: E.map(
          /** @param {any} [t] @returns {any} */
          (_) => /* @__PURE__ */ e.jsx(
            "button",
            {
              type: "button",
              "aria-pressed": t === _.value,
              onClick: () => {
                n(_.value), g(null);
              },
              style: {
                border: `1px solid ${t === _.value ? c.primary : c.border}`,
                background: t === _.value ? c.select : c.headerSubtleBg || c.hover,
                color: t === _.value ? c.primary : c.text,
                borderRadius: c.radiusSm || "8px",
                padding: "4px 9px",
                fontSize: "10px",
                fontWeight: t === _.value ? 700 : 600,
                cursor: "pointer"
              },
              children: _.label
            },
            _.value
          )
        ) })
      ] }, C);
    }
  ) });
}, qn = ({ line: t, onUpdate: n, onRemove: c, exportButtonStyle: i, compactInputStyle: r, theme: g }) => /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", gap: "4px", alignItems: "center", flexWrap: "wrap" }, children: [
  /* @__PURE__ */ e.jsx(
    "button",
    {
      type: "button",
      onClick: () => n({ ...t, orient: t.orient === "v" ? "h" : "v" }),
      style: { ...i, padding: "4px 7px", flexShrink: 0, fontWeight: 800, color: t.orient === "v" ? g.primary : g.textSec },
      title: t.orient === "v" ? "Vertical (click for horizontal)" : "Horizontal (click for vertical)",
      children: t.orient === "v" ? "|" : "—"
    }
  ),
  /* @__PURE__ */ e.jsx(
    "input",
    {
      type: "number",
      value: t.value,
      onChange: (m) => n({ ...t, value: m.target.value }),
      placeholder: t.orient === "v" ? "Cat index" : "Value",
      style: { ...r, width: "60px", flexShrink: 0 }
    }
  ),
  /* @__PURE__ */ e.jsx(
    "input",
    {
      type: "text",
      value: t.label,
      onChange: (m) => n({ ...t, label: m.target.value }),
      placeholder: "Label",
      style: { ...r, flex: 1, minWidth: 0 }
    }
  ),
  /* @__PURE__ */ e.jsx(
    "input",
    {
      type: "color",
      value: t.color || g.primary || "#2563EB",
      onChange: (m) => n({ ...t, color: m.target.value }),
      style: { width: "28px", height: "28px", padding: 0, border: `1px solid ${g.border}`, borderRadius: "4px", cursor: "pointer", background: "none", flexShrink: 0 },
      title: "Line color"
    }
  ),
  /* @__PURE__ */ e.jsx(
    et,
    {
      size: "sm",
      value: t.dash || "dashed",
      onChange: (m) => n({ ...t, dash: m.target.value }),
      style: { ...r, width: "80px", flexShrink: 0 },
      title: "Line style",
      children: zr.map((m) => /* @__PURE__ */ e.jsx("option", { value: m.value, children: m.label }, m.value))
    }
  ),
  /* @__PURE__ */ e.jsx("button", { type: "button", onClick: c, title: "Remove reference line", style: { ...i, padding: "4px 7px", color: g.danger || "#ef4444", flexShrink: 0, display: "inline-flex", alignItems: "center" }, children: /* @__PURE__ */ e.jsx("span", { style: { display: "inline-flex", transform: "scale(0.8)" }, children: /* @__PURE__ */ e.jsx(nt.Close, {}) }) })
] }), Tr = (t, n = 430, c, i) => {
  const r = Number(t), g = Number(n), m = Number.isFinite(r) ? r : Number.isFinite(g) ? g : 430;
  return Math.max(c, Math.min(i, Math.floor(m)));
}, Qn = (t) => {
  const n = t.map(
    /** @param {any} [value] @param {any} [index] @returns {any} */
    (W, O) => [O, Number(W)]
  ).filter(
    /** @param {any} p0 @returns {any} */
    ([, W]) => Number.isFinite(W)
  );
  if (n.length < 2) return null;
  const c = n.length, i = n.reduce(
    /** @param {any} sum @param {any} p1 @returns {any} */
    (W, [O]) => W + O,
    0
  ), r = n.reduce(
    /** @param {any} sum @param {any} p1 @returns {any} */
    (W, [, O]) => W + O,
    0
  ), g = n.reduce(
    /** @param {any} sum @param {any} p1 @returns {any} */
    (W, [O, Q]) => W + O * Q,
    0
  ), m = n.reduce(
    /** @param {any} sum @param {any} p1 @returns {any} */
    (W, [O]) => W + O * O,
    0
  ), C = c * m - i * i;
  if (C === 0) return null;
  const S = (c * g - i * r) / C, E = (r - S * i) / c;
  return t.map(
    /** @param {any} [_] @param {any} [index] @returns {any} */
    (W, O) => S * O + E
  );
}, Jn = (t, n) => {
  const c = Math.max(2, Math.floor(Number(n) || 3));
  return t.map(
    /** @param {any} [_] @param {any} [index] @returns {any} */
    (i, r) => {
      const g = t.slice(Math.max(0, r - c + 1), r + 1).map(Number).filter(Number.isFinite);
      return g.length > 0 ? g.reduce(
        /** @param {any} [sum] @param {any} [value] @returns {any} */
        (m, C) => m + C,
        0
      ) / g.length : null;
    }
  );
}, Zr = (t) => Array.isArray(t && t.series) && t.series.length > 1, yr = (t, n) => {
  if (typeof window > "u" || !t) return;
  const c = window.URL.createObjectURL(t), i = document.createElement("a");
  i.href = c, i.download = n, document.body.appendChild(i), i.click(), document.body.removeChild(i), window.URL.revokeObjectURL(c);
}, vr = (t = {}) => ({
  title: String(t.title || "").trim(),
  legendPosition: t.legendPosition === "top" ? "top" : "bottom",
  legendItems: Array.isArray(t.legendItems) ? t.legendItems.filter(
    /** @param {any} [item] @returns {any} */
    (n) => n && n.label
  ) : [],
  background: t.background || "#ffffff",
  textColor: t.textColor || "#111827",
  secondaryTextColor: t.secondaryTextColor || "#4b5563"
}), es = (t, n, c, i) => {
  const r = t ? Array.from(t.querySelectorAll('[data-chart-export-legend-item="true"]')).map((g) => ({
    label: g.getAttribute("data-chart-export-label") || g.textContent || "",
    color: g.getAttribute("data-chart-export-color") || i.primary || "#2563eb",
    hidden: g.getAttribute("data-chart-export-hidden") === "true"
  })).filter((g) => g.label) : [];
  return vr({
    title: n,
    legendPosition: c,
    legendItems: r,
    background: i.chartBg || i.surfaceBg || i.background || "#ffffff",
    textColor: i.text || "#111827",
    secondaryTextColor: i.textSec || i.text || "#4b5563"
  });
}, qr = (t, n, c) => {
  const i = [];
  let r = [], g = 0;
  return t.forEach(
    /** @param {any} [item] @returns {any} */
    (m) => {
      const C = Math.max(48, c(m.label) + 30);
      r.length > 0 && g + C > Math.max(80, n - 24) && (i.push(r), r = [], g = 0), r.push({ ...m, width: C }), g += C;
    }
  ), r.length > 0 && i.push(r), i;
}, br = (t) => {
  const n = String(t ?? ""), c = typeof t == "string" && /^[=+\-@]/.test(n) ? `'${n}` : n;
  return c.includes(",") || c.includes('"') || c.includes(`
`) ? `"${c.replace(/"/g, '""')}"` : c;
}, ts = (t, n, c) => {
  if (!t) return;
  const i = Array.isArray(t.categories) ? t.categories : [], r = Array.isArray(t.series) ? t.series : [];
  if (i.length === 0 || r.length === 0) return;
  const g = ["Category", ...r.map(
    /** @param {any} [seriesItem] @returns {any} */
    (W) => W.name
  )].map(br).join(","), m = i.map(
    /** @param {any} [category] @param {any} [index] @returns {any} */
    (W, O) => [W, ...r.map(
      /** @param {any} [seriesItem] @returns {any} */
      (Q) => Q.values[O] ?? ""
    )].map(br).join(",")
  ), C = vr(c), S = C.legendItems.length > 0 ? C.legendItems.map(
    /** @param {any} [item] @returns {any} */
    (W) => W.label
  ) : r.map(
    /** @param {any} [item] @returns {any} */
    (W) => W.name
  ).filter(Boolean), E = [];
  C.title && E.push(["Title", C.title].map(br).join(",")), S.length > 0 && E.push(["Legend", ...S].map(br).join(",")), E.length > 0 && E.push(""), yr(new Blob([`\uFEFF${[...E, g, ...m].join(`
`)}`], { type: "text/csv;charset=utf-8" }), `${n}.csv`);
}, rs = /* @__PURE__ */ new Set(["bar3d", "line3d", "scatter3d", "range", "boxplot", "nightingale"]), ns = /* @__PURE__ */ new Set(["bar3d", "line3d", "scatter3d"]), ss = pt.lazy(() => import(
  /* webpackChunkName: "pivot-echarts-2d" */
  "./ECharts2dRenderer-Poe7aLet.js"
)), os = pt.lazy(() => import(
  /* webpackChunkName: "pivot-echarts-3d" */
  "./ECharts3dRenderer-CHJIKmjD.js"
)), er = ({ chartType: t, echartsRef: n, option: c }) => {
  const i = ns.has(t) ? os : ss;
  return /* @__PURE__ */ e.jsx(pt.Suspense, { fallback: /* @__PURE__ */ e.jsx("div", { "aria-label": "Loading chart", style: { width: "100%", height: "100%" } }), children: /* @__PURE__ */ e.jsx(i, { echartsRef: n, option: c }) });
}, Se = ({ message: t, theme: n, chartHeight: c = rr }) => /* @__PURE__ */ e.jsx("div", { style: {
  minHeight: `${c}px`,
  border: `1px dashed ${n.border}`,
  borderRadius: n.radius || "14px",
  background: n.headerSubtleBg || n.hover,
  display: "flex",
  alignItems: "center",
  justifyContent: "center",
  padding: "16px",
  color: n.textSec,
  fontSize: "12px",
  textAlign: "center"
}, children: t }), is = ({ model: t, theme: n }) => {
  const c = v.useMemo(() => {
    const r = [];
    return (t && t.series ? t.series : []).forEach(
      /** @param {any} [series] @returns {any} */
      (g) => {
        (g.values || []).forEach(
          /** @param {any} [value] @returns {any} */
          (m) => {
            typeof m == "number" && Number.isFinite(m) && r.push(m);
          }
        );
      }
    ), r.length === 0 && t && Array.isArray(t.icicleNodes) && t.icicleNodes.forEach(
      /** @param {any} [node] @returns {any} */
      (g) => {
        const m = Number(g && g.value);
        Number.isFinite(m) && r.push(m);
      }
    ), r.length === 0 ? null : {
      categories: Array.isArray(t.categories) ? t.categories.length : 0,
      seriesCount: Array.isArray(t.series) ? t.series.length : 0,
      hierarchyNodes: Array.isArray(t.icicleNodes) ? t.icicleNodes.length : 0,
      min: Math.min(...r),
      max: Math.max(...r)
    };
  }, [t]);
  if (!c) return null;
  const i = {
    border: `1px solid ${n.border}`,
    background: n.headerSubtleBg || n.hover,
    color: n.textSec,
    borderRadius: n.radiusSm || "8px",
    padding: "5px 8px",
    fontSize: "11px",
    fontWeight: 700
  };
  return /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", gap: "6px", flexWrap: "wrap" }, children: [
    /* @__PURE__ */ e.jsxs("span", { style: i, children: [
      c.categories,
      " categories"
    ] }),
    /* @__PURE__ */ e.jsxs("span", { style: i, children: [
      c.seriesCount,
      " series"
    ] }),
    c.hierarchyNodes > 0 ? /* @__PURE__ */ e.jsxs("span", { style: i, children: [
      c.hierarchyNodes,
      " nodes"
    ] }) : null,
    /* @__PURE__ */ e.jsxs("span", { style: i, children: [
      "Min ",
      Fr(c.min)
    ] }),
    /* @__PURE__ */ e.jsxs("span", { style: i, children: [
      "Max ",
      Fr(c.max)
    ] })
  ] });
}, vt = ({ items: t, theme: n, hiddenSet: c, onToggle: i, position: r = "bottom", onElementSelect: g }) => {
  if (r === "none" || !Array.isArray(t) || t.length === 0) return null;
  const m = typeof i == "function" && c;
  return /* @__PURE__ */ e.jsx("div", { "data-chart-export-legend": "true", style: {
    display: "flex",
    gap: "10px",
    flexWrap: "wrap",
    alignItems: "center",
    justifyContent: "flex-start",
    order: r === "top" ? -1 : 1,
    padding: r === "top" ? "0 0 6px 0" : "6px 0 0 0"
  }, children: t.map((C) => {
    const S = m && c.has(C.label);
    return /* @__PURE__ */ e.jsxs(
      "div",
      {
        "data-chart-export-legend-item": "true",
        "data-chart-export-label": C.label,
        "data-chart-export-color": S ? n.border : C.color,
        "data-chart-export-hidden": S ? "true" : "false",
        onClick: () => {
          m && i(C.label), typeof g == "function" && g("legend", C.label);
        },
        role: "button",
        tabIndex: 0,
        onKeyDown: (E) => {
          (E.key === "Enter" || E.key === " ") && (E.preventDefault(), m && i(C.label), typeof g == "function" && g("legend", C.label));
        },
        "aria-pressed": m ? !S : void 0,
        style: {
          display: "flex",
          alignItems: "center",
          gap: "6px",
          fontSize: "11px",
          color: n.textSec,
          cursor: "pointer",
          opacity: S ? 0.35 : 1,
          textDecoration: S ? "line-through" : "none",
          userSelect: "none"
        },
        children: [
          /* @__PURE__ */ e.jsx("span", { style: { width: "10px", height: "10px", borderRadius: "999px", background: S ? n.border : C.color, display: "inline-block" } }),
          /* @__PURE__ */ e.jsx("span", { children: C.label })
        ]
      },
      C.label
    );
  }) });
}, as = (t, n, c, i = 10) => {
  const g = (Array.isArray(t) ? t.map((X) => Number.isFinite(Number(X)) ? Number(X) : null) : []).map(
    /** @param {any} [value] @param {any} [index] @returns {any} */
    (X, pe) => X === null ? null : { value: X, index: pe }
  ).filter(Boolean);
  if (g.length === 0)
    return {
      linePath: "",
      areaPath: "",
      currentPoint: null,
      minPoint: null,
      maxPoint: null,
      minValue: null,
      maxValue: null,
      firstValue: null,
      lastValue: null
    };
  const m = Math.min(...g.map(
    /** @param {any} [point] @returns {any} */
    (X) => X.value
  )), C = Math.max(...g.map(
    /** @param {any} [point] @returns {any} */
    (X) => X.value
  )), S = Math.max(1, C - m), E = g.length > 1 ? (n - i * 2) / (g.length - 1) : 0, W = g.map(
    /** @param {any} [point] @param {any} [pointIndex] @returns {any} */
    (X, pe) => {
      const z = i + pe * E, Y = (X.value - m) / S, T = c - i - Y * Math.max(1, c - i * 2);
      return {
        ...X,
        x: z,
        y: T
      };
    }
  ), O = W.map(
    /** @param {any} [point] @param {any} [pointIndex] @returns {any} */
    (X, pe) => `${pe === 0 ? "M" : "L"} ${X.x.toFixed(2)} ${X.y.toFixed(2)}`
  ).join(" "), Q = W.length > 1 ? `${O} L ${W[W.length - 1].x.toFixed(2)} ${(c - i).toFixed(2)} L ${W[0].x.toFixed(2)} ${(c - i).toFixed(2)} Z` : "", Z = W.find(
    /** @param {any} [point] @returns {any} */
    (X) => X.value === m
  ) || W[0], s = W.find(
    /** @param {any} [point] @returns {any} */
    (X) => X.value === C
  ) || W[0], _ = W[W.length - 1];
  return {
    linePath: O,
    areaPath: Q,
    currentPoint: _,
    minPoint: Z,
    maxPoint: s,
    minValue: m,
    maxValue: C,
    firstValue: W[0] ? W[0].value : null,
    lastValue: _ ? _.value : null
  };
}, ls = ({
  model: t,
  theme: n,
  chartHeight: c,
  paletteColors: i,
  valueFormat: r,
  referenceLines: g = []
}) => {
  const m = Array.isArray(t && t.series) ? t.series : [], C = Array.isArray(t && t.categories) ? t.categories : [];
  if (m.length === 0)
    return /* @__PURE__ */ e.jsx(Se, { message: t && t.emptyMessage ? t.emptyMessage : "No sparkline data available.", theme: n, chartHeight: c });
  const S = 110, E = 240, W = 64;
  return /* @__PURE__ */ e.jsx(
    "div",
    {
      "data-chart-sparkline-board": "true",
      style: {
        display: "grid",
        gridTemplateColumns: "repeat(auto-fit, minmax(240px, 1fr))",
        gap: "10px",
        minHeight: 0,
        maxHeight: `${c}px`,
        overflowY: "auto",
        paddingRight: "2px"
      },
      children: m.map(
        /** @param {any} [series] @param {any} [index] @returns {any} */
        (O, Q) => {
          const Z = Ae(Q, n, i), s = as(O.values || [], E, W, 10), _ = Array.isArray(O.values) && O.values.length > 1 ? Number(O.values[O.values.length - 2]) : null, X = s.lastValue, pe = Number.isFinite(_) && Number.isFinite(X) ? X - _ : null, z = pe === null ? n.textSec : pe >= 0 ? n.isDark ? "#7DD3A7" : "#2E7D5B" : n.isDark ? "#F7A3A3" : "#B45353";
          return /* @__PURE__ */ e.jsxs(
            "div",
            {
              "data-chart-sparkline-card": O.id || O.name || `spark-${Q}`,
              style: {
                minHeight: `${S}px`,
                border: `1px solid ${n.border}`,
                borderRadius: n.radiusSm || "10px",
                background: n.surfaceBg || n.background || "#fff",
                boxShadow: n.shadowInset || "none",
                padding: "10px 12px",
                display: "flex",
                flexDirection: "column",
                gap: "8px"
              },
              children: [
                /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", alignItems: "flex-start", justifyContent: "space-between", gap: "10px" }, children: [
                  /* @__PURE__ */ e.jsxs("div", { style: { minWidth: 0 }, children: [
                    /* @__PURE__ */ e.jsx("div", { style: { fontSize: "12px", fontWeight: 800, color: n.text, whiteSpace: "nowrap", overflow: "hidden", textOverflow: "ellipsis" }, children: O.name || `Series ${Q + 1}` }),
                    /* @__PURE__ */ e.jsx("div", { style: { fontSize: "10px", color: n.textSec }, children: C.length > 0 ? `${C.length} points` : "Trend" })
                  ] }),
                  /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", flexDirection: "column", alignItems: "flex-end", gap: "2px", flexShrink: 0 }, children: [
                    /* @__PURE__ */ e.jsx("div", { style: { fontSize: "12px", fontWeight: 800, color: n.text }, children: X === null ? "—" : At(X, r) }),
                    /* @__PURE__ */ e.jsx("div", { style: { fontSize: "10px", fontWeight: 700, color: z }, children: pe === null ? "No delta" : `${pe >= 0 ? "+" : ""}${At(pe, r)}` })
                  ] })
                ] }),
                /* @__PURE__ */ e.jsxs(
                  "svg",
                  {
                    viewBox: `0 0 ${E} ${W}`,
                    style: { width: "100%", height: "64px", display: "block" },
                    "aria-label": `${O.name || `Series ${Q + 1}`} sparkline`,
                    children: [
                      s.areaPath ? /* @__PURE__ */ e.jsx("path", { d: s.areaPath, fill: Z, opacity: "0.12" }) : null,
                      s.linePath ? /* @__PURE__ */ e.jsx(
                        "path",
                        {
                          d: s.linePath,
                          fill: "none",
                          stroke: Z,
                          strokeWidth: "2.5",
                          strokeLinecap: "round",
                          strokeLinejoin: "round"
                        }
                      ) : null,
                      s.minPoint ? /* @__PURE__ */ e.jsx("circle", { cx: s.minPoint.x, cy: s.minPoint.y, r: "2.6", fill: n.surfaceBg || n.background || "#fff", stroke: Z, strokeWidth: "1.4", opacity: "0.7" }) : null,
                      s.maxPoint ? /* @__PURE__ */ e.jsx("circle", { cx: s.maxPoint.x, cy: s.maxPoint.y, r: "2.8", fill: n.surfaceBg || n.background || "#fff", stroke: Z, strokeWidth: "1.6", opacity: "0.9" }) : null,
                      s.currentPoint ? /* @__PURE__ */ e.jsx("circle", { cx: s.currentPoint.x, cy: s.currentPoint.y, r: "3.2", fill: Z }) : null,
                      g.map(
                        /** @param {any} [rl] @param {any} [rli] @returns {any} */
                        (Y, T) => {
                          const de = Number(Y.value);
                          if (!Number.isFinite(de) || Y.orient === "v" || s.minValue === null || s.maxValue === null) return null;
                          const ee = s.maxValue - s.minValue || 1, ae = W - 10 - (de - s.minValue) / ee * (W - 20);
                          if (ae < 0 || ae > W) return null;
                          const Fe = Y.color || n.primary;
                          return /* @__PURE__ */ e.jsxs("g", { children: [
                            /* @__PURE__ */ e.jsx("line", { x1: 10, y1: ae, x2: E - 10, y2: ae, stroke: Fe, strokeWidth: "1", strokeDasharray: "4 2", style: { pointerEvents: "none" } }),
                            Y.label ? /* @__PURE__ */ e.jsx("text", { x: E - 11, y: ae - 2, textAnchor: "end", fontSize: "8", fontWeight: "700", fill: Fe, style: { pointerEvents: "none" }, children: Y.label }) : null
                          ] }, `spark-rl-${T}`);
                        }
                      )
                    ]
                  }
                ),
                /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", alignItems: "center", justifyContent: "space-between", gap: "8px", fontSize: "10px", color: n.textSec }, children: [
                  /* @__PURE__ */ e.jsx("span", { children: C[0] ? xe(String(C[0]), 14) : "Start" }),
                  /* @__PURE__ */ e.jsxs("span", { children: [
                    "Min ",
                    s.minValue === null ? "—" : At(s.minValue, r),
                    " · ",
                    "Max ",
                    s.maxValue === null ? "—" : At(s.maxValue, r)
                  ] }),
                  /* @__PURE__ */ e.jsx("span", { children: C.length > 0 ? xe(String(C[C.length - 1]), 14) : "End" })
                ] })
              ]
            },
            O.id || O.name || `spark-${Q}`
          );
        }
      )
    }
  );
}, cs = ({
  model: t,
  chartType: n,
  barLayout: c,
  axisMode: i,
  theme: r,
  chartHeight: g = rr,
  showLegend: m = !0,
  showDataLabels: C = !1,
  onCategoryActivate: S = null,
  svgRef: E = null,
  echartsRef: W = null,
  colorPalette: O = "default",
  valueFormat: Q = "auto",
  yAxisTitle: Z = "",
  yAxisMin: s = "",
  yAxisMax: _ = "",
  referenceLines: X = [],
  labelAngle: pe = 0,
  chartTitle: z = "",
  onTitleChange: Y = null,
  tickCount: T = 5,
  markerShape: de = "circle",
  markerSize: ee = 4,
  showGradient: ae = !1,
  seriesColors: Fe = {},
  showAnimations: fe = !1,
  showCalloutLabels: Xe = !1,
  subtitle: Le = "",
  onReferenceLinesChange: tt = null,
  showTrendline: Ze = !1,
  trendlineMode: It = "linear",
  trendlinePeriod: ct = 3,
  // new props
  legendPosition: We = "bottom",
  labelPosition: Ht = "outside",
  decimalPlaces: ke = -1,
  gradientDirection: nr = "vertical",
  gradientOpacity: sr = 70,
  trendlineColor: st = "",
  trendlineWidth: Xt = 2,
  seriesSort: $t = "none",
  lineDashStyles: Wt = {},
  yAxisMinRight: ft = "",
  yAxisMaxRight: Ft = "",
  customPaletteColors: B = [],
  onElementSelect: we = null
}) => {
  const le = O === "custom" && B.length >= 2 ? B : Gr(O), P = (o) => {
    if (ke >= 0 && typeof o == "number" && Number.isFinite(o)) {
      const l = At(o, Q);
      if (!/[KMB%$]/.test(l) || Q === "number")
        return o.toFixed(ke);
    }
    return At(o, Q);
  };
  v.useMemo(() => !t || !Array.isArray(t.series) || $t === "none" ? t : { ...t, series: Nn(t.series, $t) }, [t, $t]);
  const Ke = n === "bar" && c === "stacked" && Array.isArray(t.stackedGroups) && t.stackedGroups.length > 0, ot = n === "bar" && c === "stacked" && !Ke && on(t), zt = n === "area" && c === "stacked" && Zr(t), dt = n === "bar" && i === "horizontal", Be = c === "stacked100", qe = Number.isFinite(Number(pe)) ? Number(pe) : 0, L = g, Te = /* @__PURE__ */ new Map(), ye = (o, l) => {
    if (Fe && Fe[o]) return Fe[o];
    const a = String(o);
    return Te.has(a) || Te.set(a, Number.isFinite(l) ? l : Te.size), Ae(
      /** @type {number} */
      Te.get(a),
      r,
      le
    );
  }, Yt = (o, l, a, u, p = {}) => {
    if (de === "none") return null;
    const h = ee || 4, k = r.surfaceBg || r.background || "#fff", f = { fill: a, stroke: k, strokeWidth: "1.5", opacity: "0.82", ...u, ...p };
    switch (de) {
      case "square":
        return /* @__PURE__ */ e.jsx("rect", { x: o - h, y: l - h, width: h * 2, height: h * 2, rx: "2", ...f });
      case "diamond":
        return /* @__PURE__ */ e.jsx("polygon", { points: `${o},${l - h} ${o + h},${l} ${o},${l + h} ${o - h},${l}`, ...f });
      case "cross":
        return /* @__PURE__ */ e.jsx("path", { d: `M${o - h},${l} L${o + h},${l} M${o},${l - h} L${o},${l + h}`, fill: "none", stroke: a, strokeWidth: "2.5", strokeLinecap: "round", ...u, ...p });
      case "triangle":
        return /* @__PURE__ */ e.jsx("polygon", { points: `${o},${l - h} ${o + h},${l + h * 0.85} ${o - h},${l + h * 0.85}`, ...f });
      default:
        return /* @__PURE__ */ e.jsx("circle", { cx: o, cy: l, r: h, ...f });
    }
  }, Ye = v.useMemo(() => !Be || !t || !Array.isArray(t.categories) ? null : t.categories.map(
    /** @param {any} [_] @param {any} [catIndex] @returns {any} */
    (o, l) => {
      let a = 0;
      return (t.series || []).forEach(
        /** @param {any} [s] @returns {any} */
        (u) => {
          const p = u.values && u.values[l];
          typeof p == "number" && Number.isFinite(p) && (a += Math.abs(p));
        }
      ), a || 1;
    }
  ), [Be, t]), Ee = Array.isArray(t && t.icicleNodes) ? t.icicleNodes : [], it = Math.max(1, Number(t && t.icicleDepth) || 1), Oe = v.useRef(null), [mt, or] = v.useState(Nr), K = Math.max(dn, Number.isFinite(mt) ? Math.floor(mt) : Nr);
  v.useEffect(() => {
    const o = Oe.current;
    if (!o) return;
    const l = () => {
      const u = o.clientWidth;
      u > 0 && or(u);
    };
    if (l(), typeof ResizeObserver > "u") return;
    const a = new ResizeObserver(l);
    return a.observe(o), () => a.disconnect();
  }, []);
  const [be, ve] = v.useState(/* @__PURE__ */ new Set()), Qe = v.useCallback((o) => {
    ve(
      /** @param {any} [prev] @returns {any} */
      (l) => {
        const a = new Set(l);
        return a.has(o) ? a.delete(o) : a.add(o), a;
      }
    );
  }, []), [$e, ht] = v.useState(null), De = v.useCallback((o) => {
    const l = o.target, a = l.getAttribute("data-tip-cat");
    if (!a) {
      ht(
        /** @param {any} [prev] @returns {any} */
        (h) => h && null
      );
      return;
    }
    const p = o.currentTarget.getBoundingClientRect();
    ht({
      x: o.clientX - p.left,
      y: o.clientY - p.top,
      category: a,
      series: l.getAttribute("data-tip-ser") || "",
      value: l.getAttribute("data-tip-val") || "",
      color: l.getAttribute("data-tip-color") || ""
    });
  }, []), jt = v.useCallback(() => ht(null), []), at = v.useCallback((o) => {
    if (!we) return;
    let l = o.target;
    for (; l && l !== o.currentTarget; ) {
      const a = l.getAttribute && l.getAttribute("data-chart-element-type");
      if (a) {
        we(a, l.getAttribute("data-chart-element-id") || "");
        return;
      }
      l = l.parentElement;
    }
  }, [we]), Ve = $e ? /* @__PURE__ */ e.jsxs("div", { style: {
    position: "absolute",
    left: $e.x + 14 + 160 > K ? Math.max(0, $e.x - 174) : $e.x + 14,
    top: $e.y - 10 < 0 ? $e.y + 14 : $e.y - 10,
    pointerEvents: "none",
    zIndex: 10,
    background: r.surfaceBg || r.background || "#fff",
    border: `1px solid ${r.border}`,
    borderRadius: r.radiusSm || "8px",
    padding: "6px 10px",
    fontSize: "11px",
    fontWeight: 600,
    color: r.text,
    boxShadow: "0 4px 12px rgba(0,0,0,0.15)",
    whiteSpace: "nowrap"
  }, children: [
    /* @__PURE__ */ e.jsx("div", { style: { fontWeight: 800, marginBottom: $e.series ? "2px" : 0 }, children: $e.category }),
    $e.series ? /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", alignItems: "center", gap: "6px" }, children: [
      $e.color ? /* @__PURE__ */ e.jsx("span", { style: { width: "8px", height: "8px", borderRadius: "50%", background: $e.color, flexShrink: 0 } }) : null,
      /* @__PURE__ */ e.jsxs("span", { children: [
        $e.series,
        ": ",
        $e.value
      ] })
    ] }) : $e.value ? /* @__PURE__ */ e.jsx("div", { children: $e.value }) : null
  ] }) : null, [Ne, Ot] = v.useState(1), [lt, Lt] = v.useState({ x: 0, y: 0 }), me = v.useRef(null), [kt, gt] = v.useState(null), Tt = v.useCallback((o) => {
    o.preventDefault(), Ot(
      /** @param {any} [prev] @returns {any} */
      (l) => {
        const a = o.deltaY < 0 ? l * 1.15 : l / 1.15, u = Math.min(10, Math.max(1, a));
        return u === 1 && Lt({ x: 0, y: 0 }), u;
      }
    );
  }, []), He = v.useCallback((o) => {
    Ne <= 1 || o.button !== 0 || (me.current = { startX: o.clientX, startY: o.clientY, startPan: { ...lt } });
  }, [Ne, lt]), wt = v.useCallback((o) => {
    if (!me.current) return;
    const l = o.clientX - me.current.startX, a = o.clientY - me.current.startY;
    Lt({ x: me.current.startPan.x + l, y: me.current.startPan.y + a });
  }, []), _e = v.useCallback(() => {
    me.current = null;
  }, []), rt = v.useCallback(() => {
    Ot(1), Lt({ x: 0, y: 0 });
  }, []), ut = v.useCallback((o) => {
    De(o), wt(o);
    const l = E && E.current;
    if (l && typeof l.getScreenCTM == "function") {
      const a = l.getScreenCTM();
      if (a) {
        const u = l.createSVGPoint();
        u.x = o.clientX, u.y = o.clientY;
        const p = u.matrixTransform(a.inverse());
        gt({ x: p.x, y: p.y });
      }
    }
  }, [De, wt]), ir = v.useCallback(() => {
    jt(), _e(), gt(null);
  }, [jt, _e]), je = {
    onMouseMove: ut,
    onMouseLeave: ir,
    onWheel: Tt,
    onMouseDown: He,
    onMouseUp: _e,
    onDoubleClick: rt
  }, ar = Ne > 1 ? `scale(${Ne}) translate(${lt.x / Ne}px, ${lt.y / Ne}px)` : void 0, G = Ne > 1 ? { overflow: "hidden", cursor: "grab" } : void 0, Je = Ne > 1 ? { transform: ar, transformOrigin: "center center" } : void 0, Me = kt && n !== "icicle" && n !== "sunburst" && n !== "sankey" ? /* @__PURE__ */ e.jsxs("svg", { style: { position: "absolute", inset: 0, width: "100%", height: "100%", pointerEvents: "none", zIndex: 5 }, viewBox: `0 0 ${K} ${L}`, preserveAspectRatio: "xMidYMid meet", children: [
    /* @__PURE__ */ e.jsx("line", { x1: kt.x, y1: 0, x2: kt.x, y2: L, stroke: r.textSec, strokeOpacity: "0.3", strokeDasharray: "4 3" }),
    /* @__PURE__ */ e.jsx("line", { x1: 0, y1: kt.y, x2: K, y2: kt.y, stroke: r.textSec, strokeOpacity: "0.3", strokeDasharray: "4 3" })
  ] }) : null, Re = Ne > 1.05 ? /* @__PURE__ */ e.jsx("div", { style: { position: "absolute", top: 4, right: 4, zIndex: 12, background: r.surfaceBg || "#fff", border: `1px solid ${r.border}`, borderRadius: r.radiusSm || "8px", padding: "2px 7px", fontSize: "10px", fontWeight: 700, color: r.textSec, pointerEvents: "auto", cursor: "pointer" }, onClick: rt, title: "Reset zoom (or double-click chart)", children: /* @__PURE__ */ e.jsxs("span", { style: { display: "inline-flex", alignItems: "center", gap: "4px" }, children: [
    /* @__PURE__ */ e.jsxs("span", { children: [
      Math.round(Ne * 100),
      "%"
    ] }),
    /* @__PURE__ */ e.jsx("span", { style: { display: "inline-flex", alignItems: "center", transform: "scale(0.75)" }, children: /* @__PURE__ */ e.jsx(nt.Close, {}) })
  ] }) }) : null, [Ge, lr] = v.useState(!1), [bt, dr] = v.useState(""), Bt = v.useRef(null), [Gt, Ut] = v.useState(null), Kt = v.useRef(null);
  v.useEffect(() => {
    const o = (a) => {
      if (!Kt.current) return;
      const { startX: u, startY: p, startPos: h, containerRect: k } = Kt.current, f = a.clientX - u, M = a.clientY - p, w = Math.max(0, Math.min(k.width - 40, h.x + f)), b = Math.max(0, Math.min(k.height - 20, h.y + M));
      Ut({ x: w, y: b });
    }, l = () => {
      Kt.current = null;
    };
    return window.addEventListener("mousemove", o), window.addEventListener("mouseup", l), () => {
      window.removeEventListener("mousemove", o), window.removeEventListener("mouseup", l);
    };
  }, []);
  const Et = (o) => {
    if (Ge) return;
    o.preventDefault();
    const l = o.currentTarget.parentElement;
    if (!l) return;
    const a = l.getBoundingClientRect(), u = Gt || {
      x: a.width / 2 - 40,
      y: 6
    };
    Kt.current = {
      startX: o.clientX,
      startY: o.clientY,
      startPos: u,
      containerRect: a
    };
  }, mr = () => {
    typeof Y == "function" && (dr(z || ""), lr(!0));
  }, Rt = () => {
    typeof Y == "function" && Y(bt), lr(!1);
  };
  v.useEffect(() => {
    Ge && Bt.current && Bt.current.focus();
  }, [Ge]);
  const jr = Gt ? { left: `${Gt.x}px`, top: `${Gt.y}px` } : { left: "50%", top: "6px", transform: "translateX(-50%)" }, Pe = z || Ge ? /* @__PURE__ */ e.jsx(
    "div",
    {
      onMouseDown: Et,
      onDoubleClick: mr,
      onClick: we && !Ge ? () => we("title", "") : void 0,
      "data-chart-element-type": "title",
      style: {
        position: "absolute",
        ...jr,
        zIndex: 6,
        cursor: Ge ? "text" : we ? "pointer" : "grab",
        userSelect: Ge ? "auto" : "none"
      },
      children: Ge ? /* @__PURE__ */ e.jsx(
        "input",
        {
          ref: Bt,
          type: "text",
          value: bt,
          onChange: (o) => dr(o.target.value),
          onBlur: Rt,
          onKeyDown: (o) => {
            o.key === "Enter" && Rt(), o.key === "Escape" && lr(!1);
          },
          onMouseDown: (o) => o.stopPropagation(),
          style: {
            fontSize: "13px",
            fontWeight: 700,
            color: r.text,
            background: r.surfaceBg || r.background || "#fff",
            border: `1.5px solid ${r.primary}`,
            borderRadius: r.radiusSm || "6px",
            padding: "2px 10px",
            outline: "none",
            minWidth: "80px"
          }
        }
      ) : /* @__PURE__ */ e.jsx("span", { style: {
        fontSize: "13px",
        fontWeight: 700,
        color: r.text,
        background: `${r.surfaceBg || r.background || "#fff"}cc`,
        padding: "2px 10px",
        borderRadius: r.radiusSm || "6px",
        whiteSpace: "nowrap",
        display: "inline-block"
      }, children: z })
    }
  ) : null, x = v.useMemo(() => {
    if (n === "heatmap" || n === "icicle" || n === "sunburst" || n === "sankey" || n === "pie" || n === "donut" || n === "scatter" || n === "waterfall" || n === "combo" || n === "sparkline" || n === "bubble" || n === "radar" || n === "funnel" || n === "histogram" || rs.has(n)) return null;
    const o = Ke ? (t.stackedGroups || []).reduce(
      /** @param {any} [acc] @param {any} [group] @returns {any} */
      (D, ie) => {
        let se = 0, re = 0;
        return (ie.segments || []).forEach(
          /** @param {any} [segment] @returns {any} */
          (I) => {
            const te = I && typeof I.value == "number" && Number.isFinite(I.value) ? I.value : null;
            te !== null && (te >= 0 ? se += te : re += te);
          }
        ), D.push(se, re), D;
      },
      []
    ) : ot ? (t.categories || []).reduce(
      /** @param {any} [acc] @param {any} [_] @param {any} [categoryIndex] @returns {any} */
      (D, ie, se) => {
        let re = 0, I = 0;
        return (t.series || []).forEach(
          /** @param {any} [series] @returns {any} */
          (te) => {
            const ue = te && Array.isArray(te.values) ? te.values[se] : null;
            typeof ue != "number" || !Number.isFinite(ue) || (ue >= 0 ? re += ue : I += ue);
          }
        ), D.push(re, I), D;
      },
      []
    ) : zt ? t.categories.reduce(
      /** @param {any} [acc] @param {any} [_] @param {any} [categoryIndex] @returns {any} */
      (D, ie, se) => {
        let re = 0, I = 0;
        return (t.series || []).forEach(
          /** @param {any} [series] @returns {any} */
          (te) => {
            const ue = te && Array.isArray(te.values) ? te.values[se] : null;
            typeof ue != "number" || !Number.isFinite(ue) || (ue >= 0 ? re += ue : I += ue);
          }
        ), D.push(re, I), D;
      },
      []
    ) : (t.series || []).reduce(
      /** @param {any} [acc] @param {any} [series] @returns {any} */
      (D, ie) => ((ie.values || []).forEach(
        /** @param {any} [value] @returns {any} */
        (se) => {
          typeof se == "number" && Number.isFinite(se) && D.push(se);
        }
      ), D),
      []
    );
    if (o.length === 0) return null;
    const l = !Ke && n === "bar" && Array.isArray(t.categoryBands) && t.categoryBands.length === t.categories.length && t.categoryBands.some(
      /** @param {any} [band] @returns {any} */
      (D) => D && D.outerLabel
    );
    let a = Math.min(...o, 0), u = Math.max(...o, 0);
    if (Be)
      a = 0, u = 100;
    else {
      if (a === u) {
        const D = Math.abs(u || 1) * 0.15 || 1;
        a -= D, u += D;
      }
      Number.isFinite(Number(s)) && s !== "" && (a = Number(s)), Number.isFinite(Number(_)) && _ !== "" && (u = Number(_)), a >= u && (u = a + 1);
    }
    const h = Pt(a, u, 5).map(
      /** @param {any} [v] @returns {any} */
      (D) => Be ? `${Math.round(D)}%` : P(D)
    ).reduce(
      /** @param {any} [maxWidth] @param {any} [label] @returns {any} */
      (D, ie) => Math.max(D, Ct(ie)),
      0
    ), k = Ke ? (t.stackedGroups || []).map(
      /** @param {any} [group] @returns {any} */
      (D) => xe(D && D.label, 22)
    ) : l ? (t.categoryBands || []).map(
      /** @param {any} [band] @returns {any} */
      (D) => xe(D && D.innerLabel, 18)
    ) : (t.categories || []).map(
      /** @param {any} [category] @returns {any} */
      (D) => xe(D, 22)
    ), f = l ? (t.categoryBands || []).map(
      /** @param {any} [band] @returns {any} */
      (D) => xe(D && D.outerLabel, 18)
    ) : [], M = k.reduce(
      /** @param {any} [maxWidth] @param {any} [label] @returns {any} */
      (D, ie) => Math.max(D, Ct(ie)),
      0
    ), w = f.reduce(
      /** @param {any} [maxWidth] @param {any} [label] @returns {any} */
      (D, ie) => Math.max(D, Ct(ie, 11)),
      0
    ), b = dt ? Math.max(
      l ? 176 : 132,
      l ? w + M + 38 : M + 22
    ) : Math.max(66, h + 18), H = qe === 0 ? 40 : qe <= 30 ? 62 : qe <= 45 ? 80 : qe <= 60 ? 98 : 118, V = dt ? { top: 24, right: 18, bottom: 42, left: b } : { top: 24, right: 18, bottom: l ? 118 : H, left: b }, A = K - V.left - V.right, j = L - V.top - V.bottom, R = n === "bar" ? 0 : Math.min(Math.max(0, a), u), N = u - a || 1, F = dt ? null : (
      /** @param {any} [value] @returns {any} */
      ((D) => V.top + (u - D) / N * j)
    ), U = dt ? (
      /** @param {any} [value] @returns {any} */
      ((D) => V.left + (D - a) / N * A)
    ) : null, oe = F ? F(R) : null, y = U ? U(R) : null, q = Math.max(t.categories.length, 1), ne = (dt ? j : A) / q, $ = Math.max(10, ne * 0.72);
    return {
      margin: V,
      plotWidth: A,
      plotHeight: j,
      baselineY: oe,
      baselineX: y,
      scaleY: F,
      scaleX: U,
      step: ne,
      groupWidth: $,
      minValue: a,
      maxValue: u,
      hasHierarchicalBands: l,
      horizontalBarMode: dt
    };
  }, [i, t, n, zt, Ke, ot, dt, L, K, Be, s, _, qe, P]), Dt = v.useMemo(() => {
    if (!x || x.horizontalBarMode || x.hasHierarchicalBands)
      return { visibleIndexes: null, maxChars: 20, stride: 1 };
    const o = Array.isArray(t && t.categories) ? t.categories : [];
    if (o.length <= 1) return { visibleIndexes: null, maxChars: 20, stride: 1 };
    const l = x.step < 42 ? 12 : x.step < 70 ? 16 : 20, a = o.reduce(
      /** @param {any} [width] @param {any} [category] @returns {any} */
      (w, b) => Math.max(w, Ct(xe(b, l), 11)),
      0
    ), u = Math.abs(qe) * (Math.PI / 180), p = qe === 0 ? a : Math.abs(Math.cos(u)) * a + Math.abs(Math.sin(u)) * 12, h = Math.max(1, Math.ceil((p + 12) / Math.max(x.step, 1)));
    if (h === 1) return { visibleIndexes: null, maxChars: l, stride: h };
    const k = /* @__PURE__ */ new Set();
    for (let w = 0; w < o.length; w += h) k.add(w);
    const f = o.length - 1, M = Math.floor(f / h) * h;
    return f - M >= Math.ceil(h * 0.6) && k.add(f), { visibleIndexes: k, maxChars: l, stride: h };
  }, [qe, x, t]);
  if (n === "sparkline")
    return /* @__PURE__ */ e.jsxs(
      "div",
      {
        ref: Oe,
        "data-chart-sparkline-surface": "true",
        style: {
          position: "relative",
          minHeight: `${L}px`,
          height: `${L}px`,
          minWidth: 0
        },
        children: [
          /* @__PURE__ */ e.jsx(
            ls,
            {
              model: t,
              theme: r,
              chartHeight: L,
              paletteColors: le,
              valueFormat: Q,
              referenceLines: X
            }
          ),
          Pe
        ]
      }
    );
  if (n === "icicle") {
    if (Ee.length === 0)
      return /* @__PURE__ */ e.jsx(Se, { message: "Icicle charts need hierarchical rows and a numeric measure.", theme: r, chartHeight: L });
    const o = L / it, l = an(Ee, 0, K, 0, o, []);
    return /* @__PURE__ */ e.jsx("div", { style: { display: "flex", flexDirection: "column", gap: "10px" }, children: /* @__PURE__ */ e.jsxs("div", { ref: Oe, style: { width: "100%", minWidth: 0, position: "relative" }, ...je, children: [
      /* @__PURE__ */ e.jsx(
        "svg",
        {
          ref: E,
          viewBox: `0 0 ${K} ${L}`,
          preserveAspectRatio: "xMidYMid meet",
          style: {
            width: "100%",
            height: "auto",
            display: "block",
            maxWidth: "100%"
          },
          role: "img",
          "aria-label": t.title || "Icicle chart",
          children: l.map(
            /** @param {any} [node] @param {any} [index] @returns {any} */
            (a, u) => {
              const p = Ae(Math.max(0, a.depth - 1), r, le), h = a.width >= 54;
              return /* @__PURE__ */ e.jsxs(
                "g",
                {
                  onClick: () => {
                    typeof S == "function" && S(a);
                  },
                  style: typeof S == "function" ? { cursor: "pointer" } : void 0,
                  children: [
                    /* @__PURE__ */ e.jsx(
                      "rect",
                      {
                        x: a.x,
                        y: a.y,
                        width: Math.max(1, a.width - 1),
                        height: Math.max(20, a.height - 2),
                        rx: "4",
                        fill: p,
                        opacity: "0.86",
                        stroke: r.surfaceBg || r.background || "#fff",
                        strokeWidth: "1",
                        "data-tip-cat": a.label || "",
                        "data-tip-val": typeof a.value == "number" ? P(a.value) : "",
                        "data-tip-color": p
                      }
                    ),
                    h ? /* @__PURE__ */ e.jsx(
                      "text",
                      {
                        x: a.x + 8,
                        y: a.y + Math.min(a.height - 10, 22),
                        textAnchor: "start",
                        fontSize: "11",
                        fontWeight: "700",
                        fill: "#fff",
                        style: { pointerEvents: "none" },
                        children: xe(a.label, Math.max(6, Math.floor(a.width / 9)))
                      }
                    ) : null
                  ]
                },
                `icicle-node-${a.rowPath || u}`
              );
            }
          )
        }
      ),
      Pe,
      Me,
      Ve,
      Re
    ] }) });
  }
  if (n === "sunburst") {
    if (Ee.length === 0)
      return /* @__PURE__ */ e.jsx(Se, { message: "Sunburst charts need hierarchical rows and a numeric measure.", theme: r, chartHeight: L });
    const o = Math.min(K, L) / 2 - 18, l = K / 2, a = L / 2, u = o / Math.max(it, 1), p = ln(Ee, -Math.PI / 2, Math.PI * 3 / 2, 1, u, []);
    return /* @__PURE__ */ e.jsx("div", { style: { display: "flex", flexDirection: "column", gap: "10px" }, children: /* @__PURE__ */ e.jsxs("div", { ref: Oe, style: { width: "100%", minWidth: 0, position: "relative" }, ...je, children: [
      /* @__PURE__ */ e.jsx(
        "svg",
        {
          ref: E,
          viewBox: `0 0 ${K} ${L}`,
          preserveAspectRatio: "xMidYMid meet",
          style: {
            width: "100%",
            height: "auto",
            display: "block",
            maxWidth: "100%"
          },
          role: "img",
          "aria-label": t.title || "Sunburst chart",
          children: p.map(
            /** @param {any} [node] @param {any} [index] @returns {any} */
            (h, k) => {
              const f = Ae(Math.max(0, h.depth - 1), r, le), M = Pr(l, a, h.innerRadius, h.outerRadius, h.startAngle, h.endAngle), w = h.startAngle + (h.endAngle - h.startAngle) / 2, b = h.innerRadius + (h.outerRadius - h.innerRadius) / 2, H = cr(l, a, b, w), V = h.endAngle - h.startAngle, A = V > 0.2 && h.outerRadius - h.innerRadius >= 18;
              return /* @__PURE__ */ e.jsxs(
                "g",
                {
                  onClick: () => {
                    typeof S == "function" && S(h);
                  },
                  style: typeof S == "function" ? { cursor: "pointer" } : void 0,
                  children: [
                    /* @__PURE__ */ e.jsx(
                      "path",
                      {
                        d: M,
                        fill: f,
                        opacity: "0.88",
                        stroke: r.surfaceBg || r.background || "#fff",
                        strokeWidth: "1",
                        "data-tip-cat": h.label || "",
                        "data-tip-val": typeof h.value == "number" ? P(h.value) : "",
                        "data-tip-color": f
                      }
                    ),
                    A ? /* @__PURE__ */ e.jsx(
                      "text",
                      {
                        x: H.x,
                        y: H.y,
                        textAnchor: "middle",
                        fontSize: "10",
                        fontWeight: "700",
                        fill: "#fff",
                        style: { pointerEvents: "none" },
                        children: xe(h.label, Math.max(5, Math.floor(V * 24)))
                      }
                    ) : null
                  ]
                },
                `sunburst-node-${h.rowPath || k}`
              );
            }
          )
        }
      ),
      Pe,
      Me,
      Ve,
      Re
    ] }) });
  }
  if (n === "sankey") {
    const o = Array.isArray(t && t.sankeyNodes) ? t.sankeyNodes : [], l = Array.isArray(t && t.sankeyLinks) ? t.sankeyLinks : [];
    if (o.length === 0 || l.length === 0)
      return /* @__PURE__ */ e.jsx(Se, { message: "Sankey charts need expanded hierarchical rows with child flows.", theme: r, chartHeight: L });
    const a = cn(o, l, K, L), u = a.nodes.length > 0 ? Math.max(...a.nodes.map(
      /** @param {any} [n] @returns {any} */
      (p) => p.x
    )) : 0;
    return /* @__PURE__ */ e.jsx("div", { style: { display: "flex", flexDirection: "column", gap: "10px" }, children: /* @__PURE__ */ e.jsxs("div", { ref: Oe, style: { width: "100%", minWidth: 0, position: "relative" }, ...je, children: [
      /* @__PURE__ */ e.jsxs(
        "svg",
        {
          ref: E,
          viewBox: `0 0 ${K} ${L}`,
          preserveAspectRatio: "xMidYMid meet",
          style: {
            width: "100%",
            height: "auto",
            display: "block",
            maxWidth: "100%",
            overflow: "visible"
          },
          role: "img",
          "aria-label": t.title || "Sankey chart",
          children: [
            a.links.map(
              /** @param {any} [link] @param {any} [index] @returns {any} */
              (p, h) => {
                const k = p.sourceNode.x + p.sourceNode.width, f = p.targetNode.x, M = k + (f - k) / 2, w = [
                  `M ${k} ${p.sourceY}`,
                  `C ${M} ${p.sourceY}, ${M} ${p.targetY}, ${f} ${p.targetY}`
                ].join(" ");
                return /* @__PURE__ */ e.jsx(
                  "path",
                  {
                    d: w,
                    fill: "none",
                    stroke: r.primary,
                    strokeOpacity: "0.22",
                    strokeWidth: p.thickness,
                    "data-tip-cat": `${p.sourceNode.label || ""} → ${p.targetNode.label || ""}`,
                    "data-tip-val": typeof p.value == "number" ? P(p.value) : ""
                  },
                  `sankey-link-${p.source}-${p.target}-${h}`
                );
              }
            ),
            a.nodes.map(
              /** @param {any} [node] @param {any} [index] @returns {any} */
              (p, h) => {
                const k = Ae(Math.max(0, p.depth - 1), r, le);
                return /* @__PURE__ */ e.jsxs(
                  "g",
                  {
                    onClick: () => {
                      typeof S == "function" && S(p);
                    },
                    style: typeof S == "function" ? { cursor: "pointer" } : void 0,
                    children: [
                      /* @__PURE__ */ e.jsx(
                        "rect",
                        {
                          x: p.x,
                          y: p.y,
                          width: p.width,
                          height: p.height,
                          rx: "4",
                          fill: k,
                          opacity: "0.92",
                          stroke: r.surfaceBg || r.background || "#fff",
                          strokeWidth: "1",
                          "data-tip-cat": p.label || "",
                          "data-tip-val": typeof p.value == "number" ? P(p.value) : "",
                          "data-tip-color": k
                        }
                      ),
                      /* @__PURE__ */ e.jsx(
                        "text",
                        {
                          x: p.x === u ? p.x - 6 : p.x + p.width + 6,
                          y: p.y + Math.min(p.height / 2 + 4, p.height - 4),
                          textAnchor: p.x === u ? "end" : "start",
                          fontSize: "11",
                          fill: r.text,
                          fontWeight: "700",
                          style: { pointerEvents: "none" },
                          children: xe(p.label, 24)
                        }
                      )
                    ]
                  },
                  `sankey-node-${p.rowPath || h}`
                );
              }
            )
          ]
        }
      ),
      Pe,
      Me,
      Ve,
      Re
    ] }) });
  }
  if (n === "pie" || n === "donut") {
    const o = Array.isArray(t && t.series) && t.series.length > 0 ? t.series[0] : null, l = Array.isArray(t && t.categories) ? t.categories : [];
    if (!o || l.length === 0)
      return /* @__PURE__ */ e.jsx(Se, { message: "Pie charts need categories and at least one numeric measure.", theme: r, chartHeight: L });
    const a = l.map(
      /** @param {any} [category] @param {any} [index] @returns {any} */
      (A, j) => {
        const R = o.values[j], N = typeof R == "number" && Number.isFinite(R) ? R : 0;
        return { category: A, value: Math.abs(N), originalValue: N, index: j };
      }
    ).filter(
      /** @param {any} [slice] @returns {any} */
      (A) => A.value > 0 && !be.has(A.category)
    ), u = a.reduce(
      /** @param {any} [sum] @param {any} [slice] @returns {any} */
      (A, j) => A + j.value,
      0
    );
    if (u === 0)
      return /* @__PURE__ */ e.jsx(Se, { message: "All values are zero — nothing to display.", theme: r, chartHeight: L });
    const p = n === "donut", h = Math.min(K, L) / 2 - 24, k = p ? h * 0.52 : 0, f = K / 2, M = L / 2, w = Array.isArray(t && t.categoryTargets) ? t.categoryTargets : [];
    let b = -Math.PI / 2;
    const H = a.map(
      /** @param {any} [slice] @returns {any} */
      (A) => {
        const j = A.value / u, R = j * Math.PI * 2, N = b, F = b + R;
        return b = F, { ...A, startAngle: N, endAngle: F, fraction: j };
      }
    ), V = H.map(
      /** @param {any} [slice] @returns {any} */
      (A) => ({
        label: `${A.category} (${(A.fraction * 100).toFixed(1)}%)`,
        color: Ae(A.index, r, le)
      })
    );
    return /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", flexDirection: "column", gap: "10px" }, children: [
      /* @__PURE__ */ e.jsxs("div", { ref: Oe, style: { width: "100%", minWidth: 0, position: "relative" }, ...je, children: [
        /* @__PURE__ */ e.jsxs(
          "svg",
          {
            ref: E,
            viewBox: `0 0 ${K} ${L}`,
            preserveAspectRatio: "xMidYMid meet",
            style: {
              width: "100%",
              height: "auto",
              display: "block",
              maxWidth: "100%"
            },
            role: "img",
            "aria-label": t.title || (p ? "Donut chart" : "Pie chart"),
            children: [
              H.map(
                /** @param {any} [slice] @returns {any} */
                (A) => {
                  const j = Ae(A.index, r, le), R = Pr(f, M, k, h, A.startAngle, A.endAngle), N = A.startAngle + (A.endAngle - A.startAngle) / 2, F = p ? k + (h - k) / 2 : h * 0.62, U = cr(f, M, F, N), oe = A.endAngle - A.startAngle > 0.3, y = cr(f, M, h + (Xe ? 26 : 14), N), q = A.endAngle - A.startAngle > 0.15, ne = w[A.index] || null;
                  return /* @__PURE__ */ e.jsxs(
                    "g",
                    {
                      onClick: () => {
                        typeof S == "function" && ne && S(ne);
                      },
                      style: typeof S == "function" && ne ? { cursor: "pointer" } : void 0,
                      children: [
                        /* @__PURE__ */ e.jsx(
                          "path",
                          {
                            d: R,
                            fill: j,
                            opacity: "0.9",
                            stroke: r.surfaceBg || r.background || "#fff",
                            strokeWidth: "2",
                            "data-tip-cat": A.category,
                            "data-tip-ser": o.name,
                            "data-tip-val": `${P(A.originalValue)} (${(A.fraction * 100).toFixed(1)}%)`,
                            "data-tip-color": j
                          }
                        ),
                        oe ? /* @__PURE__ */ e.jsxs(
                          "text",
                          {
                            x: U.x,
                            y: U.y,
                            textAnchor: "middle",
                            dominantBaseline: "central",
                            fontSize: "10",
                            fontWeight: "700",
                            fill: "#fff",
                            style: { pointerEvents: "none" },
                            children: [
                              (A.fraction * 100).toFixed(1),
                              "%"
                            ]
                          }
                        ) : null,
                        (C || Xe) && q ? /* @__PURE__ */ e.jsxs("g", { children: [
                          Xe ? /* @__PURE__ */ e.jsxs(e.Fragment, { children: [
                            /* @__PURE__ */ e.jsx(
                              "line",
                              {
                                x1: cr(f, M, h * 0.97, N).x,
                                y1: cr(f, M, h * 0.97, N).y,
                                x2: y.x,
                                y2: y.y,
                                stroke: j,
                                strokeWidth: "1",
                                style: { pointerEvents: "none" }
                              }
                            ),
                            /* @__PURE__ */ e.jsx(
                              "text",
                              {
                                x: N > Math.PI / 2 && N < 3 * Math.PI / 2 ? y.x - 4 : y.x + 4,
                                y: y.y + 4,
                                textAnchor: N > Math.PI / 2 && N < 3 * Math.PI / 2 ? "end" : "start",
                                fontSize: "9",
                                fontWeight: "700",
                                fill: r.textSec,
                                style: { pointerEvents: "none" },
                                children: xe(A.category, 14)
                              }
                            )
                          ] }) : null,
                          C ? /* @__PURE__ */ e.jsx(
                            "text",
                            {
                              x: y.x,
                              y: Xe ? y.y + 14 : y.y,
                              textAnchor: N > Math.PI / 2 && N < 3 * Math.PI / 2 ? "end" : "start",
                              dominantBaseline: "central",
                              fontSize: "9",
                              fontWeight: "700",
                              fill: r.textSec,
                              style: { pointerEvents: "none" },
                              children: P(A.originalValue)
                            }
                          ) : null
                        ] }) : null
                      ]
                    },
                    `pie-slice-${A.index}`
                  );
                }
              ),
              p ? /* @__PURE__ */ e.jsx(
                "text",
                {
                  x: f,
                  y: M,
                  textAnchor: "middle",
                  dominantBaseline: "central",
                  fontSize: "16",
                  fontWeight: "800",
                  fill: r.text,
                  style: { pointerEvents: "none" },
                  children: P(u)
                }
              ) : null
            ]
          }
        ),
        Pe,
        Me,
        Ve,
        Re
      ] }),
      m ? /* @__PURE__ */ e.jsx(vt, { items: V, theme: r, hiddenSet: be, onToggle: Qe, position: We, onElementSelect: we }) : null
    ] });
  }
  if (n === "bubble") {
    const o = Array.isArray(t && t.series) ? t.series.filter(
      /** @param {any} [s] @returns {any} */
      (I) => !be.has(I.name)
    ) : [], l = Array.isArray(t && t.categories) ? t.categories : [], a = Array.isArray(t && t.categoryTargets) ? t.categoryTargets : [];
    if (o.length < 2)
      return /* @__PURE__ */ e.jsx(Se, { message: "Bubble charts need at least two measures (X and Y). A third measure sets bubble size.", theme: r, chartHeight: L });
    const u = o[0], p = o[1], h = o[2] || null, k = (u.values || []).filter(
      /** @param {any} [v] @returns {any} */
      (I) => typeof I == "number" && Number.isFinite(I)
    ), f = (p.values || []).filter(
      /** @param {any} [v] @returns {any} */
      (I) => typeof I == "number" && Number.isFinite(I)
    );
    if (k.length === 0 || f.length === 0)
      return /* @__PURE__ */ e.jsx(Se, { message: "Not enough numeric data for a bubble chart.", theme: r, chartHeight: L });
    let M = Math.min(...k), w = Math.max(...k), b = Math.min(...f), H = Math.max(...f);
    if (M === w) {
      const I = Math.abs(w || 1) * 0.15 || 1;
      M -= I, w += I;
    }
    if (b === H) {
      const I = Math.abs(H || 1) * 0.15 || 1;
      b -= I, H += I;
    }
    const V = (w - M) * 0.08, A = (H - b) * 0.08;
    M -= V, w += V, b -= A, H += A;
    const j = h ? (h.values || []).filter(
      /** @param {any} [v] @returns {any} */
      (I) => typeof I == "number" && Number.isFinite(I)
    ) : [], R = j.length ? Math.min(...j) : 0, F = (j.length ? Math.max(...j) : 1) - R || 1, U = (I) => {
      if (!h) return 7;
      const te = h.values && h.values[I];
      return typeof te != "number" || !Number.isFinite(te) ? 7 : 4 + (te - R) / F * 20;
    }, y = { top: 24, right: 20, bottom: 64, left: Math.max(52, Ct(P(H), 11) + 16) }, q = K - y.left - y.right, ne = L - y.top - y.bottom, $ = (I) => y.left + (I - M) / (w - M) * q, D = (I) => y.top + (H - I) / (H - b) * ne, ie = Pt(M, w, 5), se = Pt(b, H, 5), re = ye(p.name, 0);
    return /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", flexDirection: "column", gap: "10px" }, children: [
      /* @__PURE__ */ e.jsxs("div", { ref: Oe, style: { width: "100%", minWidth: 0, position: "relative", ...G }, ...je, children: [
        /* @__PURE__ */ e.jsxs("svg", { ref: E, viewBox: `0 0 ${K} ${L}`, width: "100%", preserveAspectRatio: "xMidYMid meet", style: { display: "block", overflow: "visible", ...Je }, children: [
          se.map(
            /** @param {any} [tick] @param {any} [i] @returns {any} */
            (I, te) => /* @__PURE__ */ e.jsxs("g", { children: [
              /* @__PURE__ */ e.jsx("line", { x1: y.left, y1: D(I), x2: K - y.right, y2: D(I), stroke: r.border, strokeDasharray: "3 4" }),
              /* @__PURE__ */ e.jsx("text", { x: y.left - 8, y: D(I) + 4, textAnchor: "end", fontSize: "11", fill: r.textSec, children: P(I) })
            ] }, `y-${te}`)
          ),
          ie.map(
            /** @param {any} [tick] @param {any} [i] @returns {any} */
            (I, te) => /* @__PURE__ */ e.jsxs("g", { children: [
              /* @__PURE__ */ e.jsx("line", { x1: $(I), y1: y.top, x2: $(I), y2: L - y.bottom, stroke: r.border, strokeDasharray: "3 4" }),
              /* @__PURE__ */ e.jsx("text", { x: $(I), y: L - y.bottom + 18, textAnchor: "middle", fontSize: "11", fill: r.textSec, children: P(I) })
            ] }, `x-${te}`)
          ),
          /* @__PURE__ */ e.jsx("line", { x1: y.left, y1: L - y.bottom, x2: K - y.right, y2: L - y.bottom, stroke: r.border }),
          /* @__PURE__ */ e.jsx("line", { x1: y.left, y1: y.top, x2: y.left, y2: L - y.bottom, stroke: r.border }),
          /* @__PURE__ */ e.jsx("text", { x: K / 2, y: L - 8, textAnchor: "middle", fontSize: "11", fontWeight: "700", fill: r.textSec, children: u.name }),
          Z ? /* @__PURE__ */ e.jsx("text", { x: 14, y: (y.top + L - y.bottom) / 2, textAnchor: "middle", fontSize: "11", fontWeight: "700", fill: r.textSec, transform: `rotate(-90, 14, ${(y.top + L - y.bottom) / 2})`, children: Z }) : null,
          (u.values || []).map(
            /** @param {any} [xVal] @param {any} [i] @returns {any} */
            (I, te) => {
              const ue = p.values[te];
              if (typeof I != "number" || !Number.isFinite(I) || typeof ue != "number" || !Number.isFinite(ue)) return null;
              const Ie = U(te), qt = l[te] || `Point ${te + 1}`, yt = h ? ` | ${h.name}: ${P(h.values[te])}` : "", Qt = { "data-tip-cat": qt, "data-tip-ser": `${p.name} (X:${P(I)})${yt}`, "data-tip-val": P(ue), "data-tip-color": re }, Nt = a[te];
              return /* @__PURE__ */ e.jsx(
                "circle",
                {
                  cx: $(I),
                  cy: D(ue),
                  r: Ie,
                  fill: re,
                  opacity: "0.72",
                  stroke: r.surfaceBg || r.background || "#fff",
                  strokeWidth: "1.5",
                  style: typeof S == "function" && Nt ? { cursor: "pointer" } : void 0,
                  onClick: typeof S == "function" && Nt ? () => S(Nt) : void 0,
                  ...Qt
                },
                `bubble-${te}`
              );
            }
          ),
          C && (u.values || []).map(
            /** @param {any} [xVal] @param {any} [i] @returns {any} */
            (I, te) => {
              const ue = p.values[te];
              if (typeof I != "number" || !Number.isFinite(I) || typeof ue != "number" || !Number.isFinite(ue)) return null;
              const Ie = U(te);
              return /* @__PURE__ */ e.jsx("text", { x: $(I), y: D(ue) - Ie - 4, textAnchor: "middle", fontSize: "9", fontWeight: "700", fill: r.textSec, style: { pointerEvents: "none" }, children: l[te] || P(ue) }, `bubble-lbl-${te}`);
            }
          )
        ] }),
        Pe,
        Me,
        Ve,
        Re
      ] }),
      m ? /* @__PURE__ */ e.jsx(vt, { items: [{ label: `${u.name} vs ${p.name}${h ? ` (size: ${h.name})` : ""}`, color: re }], theme: r, hiddenSet: be, onToggle: Qe, position: We }) : null
    ] });
  }
  if (n === "radar") {
    const o = Array.isArray(t && t.categories) ? t.categories : [], l = Array.isArray(t && t.series) ? t.series.filter(
      /** @param {any} [s] @returns {any} */
      (A) => !be.has(A.name)
    ) : [];
    if (o.length < 3)
      return /* @__PURE__ */ e.jsx(Se, { message: "Radar charts need at least 3 categories (spokes).", theme: r, chartHeight: L });
    if (l.length === 0)
      return /* @__PURE__ */ e.jsx(Se, { message: "Radar charts need at least one measure series.", theme: r, chartHeight: L });
    const a = l.flatMap(
      /** @param {any} [s] @returns {any} */
      (A) => (A.values || []).filter(
        /** @param {any} [v] @returns {any} */
        (j) => typeof j == "number" && Number.isFinite(j)
      )
    ), u = a.length ? Math.max(...a, 0) : 1, p = 60, h = K / 2, k = L / 2, f = Math.min(h, k) - p, M = o.length, w = 2 * Math.PI / M, b = (A, j) => {
      const R = A * w - Math.PI / 2, N = f * (j / (u || 1));
      return { x: h + N * Math.cos(R), y: k + N * Math.sin(R) };
    }, H = (A) => {
      const j = A * w - Math.PI / 2, R = f + 18;
      return { x: h + R * Math.cos(j), y: k + R * Math.sin(j) };
    }, V = l.map(
      /** @param {any} [s] @param {any} [i] @returns {any} */
      (A, j) => ({ label: A.name, color: ye(A.name, j) })
    );
    return /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", flexDirection: "column", gap: "10px" }, children: [
      /* @__PURE__ */ e.jsxs("div", { ref: Oe, style: { width: "100%", minWidth: 0, position: "relative", ...G }, ...je, children: [
        /* @__PURE__ */ e.jsxs("svg", { ref: E, viewBox: `0 0 ${K} ${L}`, width: "100%", preserveAspectRatio: "xMidYMid meet", style: { display: "block", ...Je }, children: [
          [0.25, 0.5, 0.75, 1].map((A) => {
            const j = o.map(
              /** @param {any} [_] @param {any} [i] @returns {any} */
              (R, N) => b(N, u * A)
            );
            return /* @__PURE__ */ e.jsx("polygon", { points: j.map(
              /** @param {any} [p] @returns {any} */
              (R) => `${R.x},${R.y}`
            ).join(" "), fill: "none", stroke: r.border, strokeWidth: "1" }, `grid-${A}`);
          }),
          o.map(
            /** @param {any} [_] @param {any} [i] @returns {any} */
            (A, j) => {
              const R = b(j, u);
              return /* @__PURE__ */ e.jsx("line", { x1: h, y1: k, x2: R.x, y2: R.y, stroke: r.border, strokeWidth: "1" }, `spoke-${j}`);
            }
          ),
          o.map(
            /** @param {any} [cat] @param {any} [i] @returns {any} */
            (A, j) => {
              const R = H(j), N = Math.abs(R.x - h) < 10 ? "middle" : R.x < h ? "end" : "start";
              return /* @__PURE__ */ e.jsx("text", { x: R.x, y: R.y + 4, textAnchor: N, fontSize: "10", fill: r.textSec, children: xe(A, 14) }, `spoke-lbl-${j}`);
            }
          ),
          l.map(
            /** @param {any} [ser] @param {any} [si] @returns {any} */
            (A, j) => {
              const R = ye(A.name, j), N = o.map(
                /** @param {any} [_] @param {any} [i] @returns {any} */
                (U, oe) => {
                  const y = A.values && A.values[oe];
                  return b(oe, typeof y == "number" && Number.isFinite(y) ? y : 0);
                }
              ), F = N.map(
                /** @param {any} [p] @returns {any} */
                (U) => `${U.x},${U.y}`
              ).join(" ");
              return /* @__PURE__ */ e.jsxs("g", { children: [
                /* @__PURE__ */ e.jsx("polygon", { points: F, fill: R, fillOpacity: "0.18", stroke: R, strokeWidth: "2", style: { pointerEvents: "none" } }),
                N.map(
                  /** @param {any} [p] @param {any} [i] @returns {any} */
                  (U, oe) => {
                    const y = A.values && A.values[oe], q = { "data-tip-cat": o[oe], "data-tip-ser": A.name, "data-tip-val": P(y), "data-tip-color": R };
                    return /* @__PURE__ */ e.jsx("circle", { cx: U.x, cy: U.y, r: "4", fill: R, stroke: r.surfaceBg || "#fff", strokeWidth: "1.5", ...q }, `radar-dot-${j}-${oe}`);
                  }
                )
              ] }, `radar-${j}`);
            }
          ),
          [0.5, 1].map((A) => /* @__PURE__ */ e.jsx("text", { x: h + 4, y: k - f * A + 4, fontSize: "9", fill: r.textSec, children: P(u * A) }, `scale-${A}`))
        ] }),
        Pe,
        Me,
        Ve,
        Re
      ] }),
      m ? /* @__PURE__ */ e.jsx(vt, { items: V, theme: r, hiddenSet: be, onToggle: Qe, position: We, onElementSelect: we }) : null
    ] });
  }
  if (n === "funnel") {
    const o = Array.isArray(t && t.categories) ? t.categories : [], l = Array.isArray(t && t.series) && t.series.length > 0 ? t.series[0] : null;
    if (!l || o.length === 0)
      return /* @__PURE__ */ e.jsx(Se, { message: "Funnel charts need categories and at least one measure.", theme: r, chartHeight: L });
    const a = o.map(
      /** @param {any} [_] @param {any} [i] @returns {any} */
      (w, b) => {
        const H = l.values && l.values[b];
        return typeof H == "number" && Number.isFinite(H) ? Math.abs(H) : 0;
      }
    ), u = Math.max(...a, 1), p = { top: 24, right: 20, bottom: 24, left: 20 }, h = K - p.left - p.right, f = (L - p.top - p.bottom) / o.length, M = o.map(
      /** @param {any} [cat] @param {any} [i] @returns {any} */
      (w, b) => ({ label: w, color: ye(w, b) })
    );
    return /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", flexDirection: "column", gap: "10px" }, children: [
      /* @__PURE__ */ e.jsxs("div", { ref: Oe, style: { width: "100%", minWidth: 0, position: "relative", ...G }, ...je, children: [
        /* @__PURE__ */ e.jsx("svg", { ref: E, viewBox: `0 0 ${K} ${L}`, width: "100%", preserveAspectRatio: "xMidYMid meet", style: { display: "block", ...Je }, children: o.map(
          /** @param {any} [cat] @param {any} [i] @returns {any} */
          (w, b) => {
            const H = a[b] / u, V = b + 1 < o.length ? a[b + 1] / u : a[b] / u * 0.5, A = h * H, j = h * V, R = K / 2, N = p.top + b * f, F = ye(w, b), U = [
              `${R - A / 2},${N}`,
              `${R + A / 2},${N}`,
              `${R + j / 2},${N + f - 1}`,
              `${R - j / 2},${N + f - 1}`
            ].join(" ");
            return /* @__PURE__ */ e.jsxs("g", { children: [
              /* @__PURE__ */ e.jsx(
                "polygon",
                {
                  points: U,
                  fill: F,
                  opacity: "0.88",
                  stroke: r.surfaceBg || "#fff",
                  strokeWidth: "1.5",
                  "data-tip-cat": w,
                  "data-tip-ser": l.name,
                  "data-tip-val": P(a[b]),
                  "data-tip-color": F
                }
              ),
              /* @__PURE__ */ e.jsxs("text", { x: R, y: N + f / 2 + 4, textAnchor: "middle", fontSize: "11", fontWeight: "700", fill: "#fff", style: { pointerEvents: "none" }, children: [
                xe(w, Math.max(4, Math.floor(A / 7))),
                " ",
                C ? `— ${P(a[b])}` : ""
              ] })
            ] }, `funnel-${b}`);
          }
        ) }),
        Pe,
        Me,
        Ve,
        Re
      ] }),
      m ? /* @__PURE__ */ e.jsx(vt, { items: M, theme: r, hiddenSet: be, onToggle: Qe, position: We, onElementSelect: we }) : null
    ] });
  }
  if (n === "histogram") {
    const o = Array.isArray(t && t.series) && t.series.length > 0 ? t.series[0] : null;
    if (!o)
      return /* @__PURE__ */ e.jsx(Se, { message: "Histogram needs at least one numeric measure.", theme: r, chartHeight: L });
    const l = (o.values || []).filter(
      /** @param {any} [v] @returns {any} */
      (N) => typeof N == "number" && Number.isFinite(N)
    );
    if (l.length === 0)
      return /* @__PURE__ */ e.jsx(Se, { message: "No numeric values for histogram.", theme: r, chartHeight: L });
    const a = Math.max(4, Math.min(20, Math.ceil(1 + Math.log2(l.length)))), u = Math.min(...l), h = (Math.max(...l) - u) / a || 1, k = Array.from({ length: a }, (N, F) => ({
      low: u + F * h,
      high: u + (F + 1) * h,
      count: 0
    }));
    l.forEach(
      /** @param {any} [v] @returns {any} */
      (N) => {
        const F = Math.min(Math.floor((N - u) / h), a - 1);
        k[F].count++;
      }
    );
    const f = Math.max(...k.map(
      /** @param {any} [b] @returns {any} */
      (N) => N.count
    ), 1), w = { top: 24, right: 16, bottom: 44, left: Math.max(46, Ct(String(f), 11) + 16) }, b = K - w.left - w.right, H = L - w.top - w.bottom, V = b / a, A = (N) => w.top + (f - N) / f * H, j = ye(o.name, 0), R = Pt(0, f, T || 5);
    return /* @__PURE__ */ e.jsx("div", { style: { display: "flex", flexDirection: "column", gap: "10px" }, children: /* @__PURE__ */ e.jsxs("div", { ref: Oe, style: { width: "100%", minWidth: 0, position: "relative", ...G }, ...je, children: [
      /* @__PURE__ */ e.jsxs("svg", { ref: E, viewBox: `0 0 ${K} ${L}`, width: "100%", preserveAspectRatio: "xMidYMid meet", style: { display: "block", ...Je }, children: [
        R.map(
          /** @param {any} [tick] @param {any} [i] @returns {any} */
          (N, F) => /* @__PURE__ */ e.jsxs("g", { children: [
            /* @__PURE__ */ e.jsx("line", { x1: w.left, y1: A(N), x2: K - w.right, y2: A(N), stroke: r.border, strokeDasharray: "3 4" }),
            /* @__PURE__ */ e.jsx("text", { x: w.left - 8, y: A(N) + 4, textAnchor: "end", fontSize: "11", fill: r.textSec, children: N })
          ] }, `htick-${F}`)
        ),
        /* @__PURE__ */ e.jsx("line", { x1: w.left, y1: w.top + H, x2: K - w.right, y2: w.top + H, stroke: r.textSec, strokeWidth: "1" }),
        k.map(
          /** @param {any} [bin] @param {any} [i] @returns {any} */
          (N, F) => {
            const U = w.left + F * V, oe = A(N.count), y = Math.max(1, w.top + H - oe);
            return /* @__PURE__ */ e.jsxs("g", { children: [
              /* @__PURE__ */ e.jsx(
                "rect",
                {
                  x: U,
                  y: oe,
                  width: Math.max(1, V - 1),
                  height: y,
                  fill: j,
                  opacity: "0.88",
                  "data-tip-cat": `${P(N.low)}–${P(N.high)}`,
                  "data-tip-ser": "Count",
                  "data-tip-val": String(N.count),
                  "data-tip-color": j
                }
              ),
              C && N.count > 0 ? /* @__PURE__ */ e.jsx("text", { x: U + V / 2, y: oe - 4, textAnchor: "middle", fontSize: "9", fontWeight: "700", fill: r.textSec, style: { pointerEvents: "none" }, children: N.count }) : null
            ] }, `hbar-${F}`);
          }
        ),
        k.filter(
          /** @param {any} [_] @param {any} [i] @returns {any} */
          (N, F) => F % Math.max(1, Math.floor(a / 6)) === 0 || F === a - 1
        ).map(
          /** @param {any} [bin] @param {any} [i] @returns {any} */
          (N, F) => /* @__PURE__ */ e.jsx("text", { x: w.left + k.indexOf(N) * V + V / 2, y: w.top + H + 18, textAnchor: "middle", fontSize: "10", fill: r.textSec, children: P(N.low) }, `hlbl-${F}`)
        )
      ] }),
      Pe,
      Me,
      Ve,
      Re
    ] }) });
  }
  if (n === "boxplot") {
    const o = Array.isArray(t && t.categories) ? t.categories : [], l = Array.isArray(t && t.series) ? t.series.filter(
      /** @param {any} [s] @returns {any} */
      (w) => !be.has(w.name)
    ) : [], a = r.chartBg || r.surface || "#fff", u = r.text || "#333", p = r.border || "#ccc", h = r.gridLine || r.border || "#eee";
    if (l.length < 5)
      return /* @__PURE__ */ e.jsx(Se, { message: "Box Plot needs 5 measures: Min, Q1, Median, Q3, Max.", theme: r, chartHeight: L });
    const k = o.map(
      /** @param {any} [_] @param {any} [ci] @returns {any} */
      (w, b) => [
        l[0].values[b] ?? 0,
        l[1].values[b] ?? 0,
        l[2].values[b] ?? 0,
        l[3].values[b] ?? 0,
        l[4].values[b] ?? 0
      ]
    ), f = ye(l[2].name, 0), M = {
      backgroundColor: a,
      tooltip: {
        trigger: "axis",
        /** @param {any} [params] @returns {any} */
        formatter: (
          /** @param {any} [params] @returns {any} */
          ((w) => {
            const b = w[0];
            return `${b.name}<br/>Min: ${P(b.data[1])}<br/>Q1: ${P(b.data[2])}<br/>Median: ${P(b.data[3])}<br/>Q3: ${P(b.data[4])}<br/>Max: ${P(b.data[5])}`;
          })
        )
      },
      xAxis: { type: "category", data: o.map(
        /** @param {any} [c] @returns {any} */
        (w) => xe(String(w), 14)
      ), axisLabel: { color: u, fontSize: 10 }, axisLine: { lineStyle: { color: p } } },
      yAxis: { type: "value", axisLabel: { color: u, fontSize: 10, formatter: P }, axisLine: { lineStyle: { color: p } }, splitLine: { lineStyle: { color: h } }, name: Z || "", nameTextStyle: { color: u } },
      grid: { left: 60, right: 20, top: 20, bottom: 60 },
      series: [{ type: "boxplot", data: k, itemStyle: { color: f, borderColor: f } }]
    };
    return /* @__PURE__ */ e.jsx("div", { style: { width: "100%", height: g, background: a, borderRadius: r.radiusSm || "8px", overflow: "hidden" }, children: /* @__PURE__ */ e.jsx(er, { chartType: n, echartsRef: W, option: M }) });
  }
  if (n === "nightingale") {
    const o = Array.isArray(t && t.categories) ? t.categories : [], l = Array.isArray(t && t.series) ? t.series.filter(
      /** @param {any} [s] @returns {any} */
      (k) => !be.has(k.name)
    ) : [], a = r.chartBg || r.surface || "#fff", u = r.text || "#333";
    if (o.length === 0 || l.length === 0)
      return /* @__PURE__ */ e.jsx(Se, { message: "Nightingale charts need categories and at least one measure.", theme: r, chartHeight: L });
    const p = o.map(
      /** @param {any} [cat] @param {any} [ci] @returns {any} */
      (k, f) => {
        const M = l[0] && l[0].values ? l[0].values[f] ?? 0 : 0;
        return { name: String(k), value: M, itemStyle: { color: ye(String(k), f) } };
      }
    ), h = {
      backgroundColor: a,
      tooltip: {
        trigger: "item",
        /** @param {any} [p] @returns {any} */
        formatter: (
          /** @param {any} [p] @returns {any} */
          ((k) => `${k.name}: ${P(k.value)}`)
        )
      },
      legend: { show: m, textStyle: { color: u }, type: "scroll" },
      series: [{
        type: "bar",
        coordinateSystem: "polar",
        data: p,
        label: {
          show: C,
          position: "outside",
          /** @param {any} [p] @returns {any} */
          formatter: (
            /** @param {any} [p] @returns {any} */
            ((k) => P(k.value))
          ),
          color: u,
          fontSize: 10
        }
      }],
      polar: { radius: ["10%", "75%"] },
      angleAxis: { type: "category", data: o.map(
        /** @param {any} [c] @returns {any} */
        (k) => xe(String(k), 12)
      ), axisLabel: { color: u, fontSize: 9 } },
      radiusAxis: { axisLabel: { color: u, fontSize: 9, formatter: P } }
    };
    return /* @__PURE__ */ e.jsx("div", { style: { width: "100%", height: g, background: a, borderRadius: r.radiusSm || "8px", overflow: "hidden" }, children: /* @__PURE__ */ e.jsx(er, { chartType: n, echartsRef: W, option: h }) });
  }
  if (n === "heatmap") {
    const o = Array.isArray(t && t.categories) ? t.categories : [], l = Array.isArray(t && t.series) ? t.series.filter(
      /** @param {any} [s] @returns {any} */
      (F) => !be.has(F.name)
    ) : [];
    if (o.length === 0 || l.length === 0)
      return /* @__PURE__ */ e.jsx(Se, { message: "Heatmap needs categories and at least one measure.", theme: r, chartHeight: L });
    const a = l.flatMap(
      /** @param {any} [s] @returns {any} */
      (F) => (F.values || []).filter(
        /** @param {any} [v] @returns {any} */
        (U) => typeof U == "number" && Number.isFinite(U)
      )
    ), u = a.length ? Math.min(...a) : 0, h = (a.length ? Math.max(...a) : 1) - u || 1, k = (F) => {
      const U = Math.max(0, Math.min(1, (F - u) / h)), oe = Math.round(59 + U * 180), y = Math.round(130 - U * 62), q = Math.round(246 - U * 178);
      return `rgb(${oe},${y},${q})`;
    }, f = 2, M = Math.min(140, Math.max(60, l.reduce(
      /** @param {any} [m] @param {any} [s] @returns {any} */
      (F, U) => Math.max(F, Ct(U.name, 11)),
      0
    ) + 10)), w = 32, b = K, H = L, V = b - M - 8, A = H - w - 8, j = Math.max(20, V / o.length), R = Math.max(20, A / l.length), N = l.map(
      /** @param {any} [s] @param {any} [i] @returns {any} */
      (F, U) => ({ label: F.name, color: Ae(U, r, le) })
    );
    return /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", flexDirection: "column", gap: "10px" }, children: [
      /* @__PURE__ */ e.jsxs("div", { ref: Oe, style: { width: "100%", minWidth: 0, position: "relative", ...G }, ...je, children: [
        /* @__PURE__ */ e.jsxs(
          "svg",
          {
            ref: E,
            viewBox: `0 0 ${b} ${H}`,
            preserveAspectRatio: "xMidYMid meet",
            style: { width: "100%", height: "auto", display: "block", maxWidth: "100%", ...Je },
            role: "img",
            "aria-label": t.title || "Heatmap",
            children: [
              o.map(
                /** @param {any} [cat] @param {any} [ci] @returns {any} */
                (F, U) => /* @__PURE__ */ e.jsx(
                  "text",
                  {
                    x: M + U * j + j / 2,
                    y: w - 6,
                    textAnchor: "middle",
                    fontSize: "10",
                    fill: r.textSec,
                    style: { pointerEvents: "none" },
                    children: xe(F, Math.max(4, Math.floor(j / 6.5)))
                  },
                  `hm-col-${U}`
                )
              ),
              l.map(
                /** @param {any} [ser] @param {any} [si] @returns {any} */
                (F, U) => /* @__PURE__ */ e.jsx(
                  "text",
                  {
                    x: M - 6,
                    y: w + U * R + R / 2 + 4,
                    textAnchor: "end",
                    fontSize: "11",
                    fill: r.textSec,
                    style: { pointerEvents: "none" },
                    children: xe(F.name, Math.max(6, Math.floor(M / 6.5)))
                  },
                  `hm-row-${U}`
                )
              ),
              l.map(
                /** @param {any} [ser] @param {any} [si] @returns {any} */
                (F, U) => o.map(
                  /** @param {any} [cat] @param {any} [ci] @returns {any} */
                  (oe, y) => {
                    const q = F.values && F.values[y];
                    if (q == null) return null;
                    const ne = k(q), $ = M + y * j, D = w + U * R;
                    return /* @__PURE__ */ e.jsx(
                      "rect",
                      {
                        x: $ + f,
                        y: D + f,
                        width: Math.max(1, j - f * 2),
                        height: Math.max(1, R - f * 2),
                        rx: "3",
                        fill: ne,
                        "data-tip-cat": oe,
                        "data-tip-ser": F.name,
                        "data-tip-val": P(q),
                        "data-tip-color": ne
                      },
                      `hm-cell-${U}-${y}`
                    );
                  }
                )
              ),
              C && l.map(
                /** @param {any} [ser] @param {any} [si] @returns {any} */
                (F, U) => o.map(
                  /** @param {any} [cat] @param {any} [ci] @returns {any} */
                  (oe, y) => {
                    const q = F.values && F.values[y];
                    if (q == null || j < 36 || R < 18) return null;
                    const $ = Math.max(0, Math.min(1, (q - u) / h)) > 0.5 ? "#fff" : r.text;
                    return /* @__PURE__ */ e.jsx(
                      "text",
                      {
                        x: M + y * j + j / 2,
                        y: w + U * R + R / 2 + 4,
                        textAnchor: "middle",
                        fontSize: "9",
                        fontWeight: "700",
                        fill: $,
                        style: { pointerEvents: "none" },
                        children: P(q)
                      },
                      `hm-label-${U}-${y}`
                    );
                  }
                )
              )
            ]
          }
        ),
        Pe,
        Me,
        Ve,
        Re
      ] }),
      m ? /* @__PURE__ */ e.jsx(vt, { items: N, theme: r, hiddenSet: be, onToggle: Qe, position: We, onElementSelect: we }) : null
    ] });
  }
  if (n === "bar3d") {
    const o = Array.isArray(t && t.categories) ? t.categories : [], l = Array.isArray(t && t.series) ? t.series.filter(
      /** @param {any} [s] @returns {any} */
      (f) => !be.has(f.name)
    ) : [], a = r.chartBg || r.surface || "#fff", u = r.text || "#333", p = r.border || "#ccc", h = [];
    l.forEach(
      /** @param {any} [ser] @param {any} [si] @returns {any} */
      (f, M) => {
        o.forEach(
          /** @param {any} [cat] @param {any} [ci] @returns {any} */
          (w, b) => {
            const H = f.values[b];
            H != null && h.push([b, M, H]);
          }
        );
      }
    );
    const k = {
      backgroundColor: a,
      legend: {
        show: m,
        data: l.map(
          /** @param {any} [s] @returns {any} */
          (f) => f.name
        ),
        textStyle: { color: u },
        type: "scroll"
      },
      tooltip: {
        /** @param {any} [params] @returns {any} */
        formatter: (f) => {
          const M = o[f.value[0]] || "", w = l[f.value[1]] ? l[f.value[1]].name : "";
          return `${M} / ${w}: <b>${P(f.value[2])}</b>`;
        }
      },
      grid3D: {
        boxWidth: 200,
        boxDepth: 80,
        viewControl: { projection: "perspective", autoRotate: !1 },
        light: { main: { intensity: 1.2, shadow: !1 }, ambient: { intensity: 0.4 } }
      },
      xAxis3D: {
        type: "category",
        data: o.map(
          /** @param {any} [c] @returns {any} */
          (f) => xe(String(f), 12)
        ),
        axisLabel: { color: u, fontSize: 10 },
        axisLine: { lineStyle: { color: p } },
        name: ""
      },
      yAxis3D: {
        type: "category",
        data: l.map(
          /** @param {any} [s] @returns {any} */
          (f) => xe(String(f.name), 12)
        ),
        axisLabel: { color: u, fontSize: 10 },
        axisLine: { lineStyle: { color: p } }
      },
      zAxis3D: {
        type: "value",
        axisLabel: { color: u, fontSize: 10, formatter: P },
        axisLine: { lineStyle: { color: p } },
        name: Z || "",
        nameTextStyle: { color: u }
      },
      series: [{
        type: "bar3D",
        data: h.map((f) => ({
          value: f,
          itemStyle: { color: Ae(f[1], r, le), opacity: 0.9 }
        })),
        shading: "lambert",
        label: {
          show: C,
          /** @param {any} [p] @returns {any} */
          formatter: (f) => P(f.value[2]),
          textStyle: { color: u, fontSize: 10 }
        },
        emphasis: { label: { show: !0 }, itemStyle: { opacity: 1 } }
      }]
    };
    return /* @__PURE__ */ e.jsx("div", { style: { width: "100%", height: g, background: a, borderRadius: r.radiusSm || "8px", overflow: "hidden" }, children: /* @__PURE__ */ e.jsx(er, { chartType: n, echartsRef: W, option: k }) });
  }
  if (n === "line3d") {
    const o = Array.isArray(t && t.categories) ? t.categories : [], l = Array.isArray(t && t.series) ? t.series.filter(
      /** @param {any} [s] @returns {any} */
      (f) => !be.has(f.name)
    ) : [], a = r.chartBg || r.surface || "#fff", u = r.text || "#333", p = r.border || "#ccc", h = l.map(
      /** @param {any} [ser] @param {any} [si] @returns {any} */
      (f, M) => ({
        type: "line3D",
        data: o.map(
          /** @param {any} [_] @param {any} [ci] @returns {any} */
          (w, b) => {
            const H = f.values[b];
            return [b, M, H ?? 0];
          }
        ),
        lineStyle: { color: Ae(M, r, le), width: 3, opacity: 0.9 },
        name: f.name
      })
    ), k = {
      backgroundColor: a,
      legend: { show: m, data: l.map(
        /** @param {any} [s] @returns {any} */
        (f) => f.name
      ), textStyle: { color: u }, type: "scroll" },
      tooltip: {
        /** @param {any} [params] @returns {any} */
        formatter: (f) => {
          const M = o[f.value[0]] || "", w = l[f.value[1]] ? l[f.value[1]].name : "";
          return `${M} / ${w}: <b>${P(f.value[2])}</b>`;
        }
      },
      grid3D: {
        boxWidth: 200,
        boxDepth: 80,
        viewControl: { projection: "perspective", autoRotate: !1 },
        light: { main: { intensity: 1.2, shadow: !1 }, ambient: { intensity: 0.4 } }
      },
      xAxis3D: {
        type: "category",
        data: o.map(
          /** @param {any} [c] @returns {any} */
          (f) => xe(String(f), 12)
        ),
        axisLabel: { color: u, fontSize: 10 },
        axisLine: { lineStyle: { color: p } }
      },
      yAxis3D: {
        type: "category",
        data: l.map(
          /** @param {any} [s] @returns {any} */
          (f) => xe(String(f.name), 12)
        ),
        axisLabel: { color: u, fontSize: 10 },
        axisLine: { lineStyle: { color: p } }
      },
      zAxis3D: {
        type: "value",
        axisLabel: { color: u, fontSize: 10, formatter: P },
        axisLine: { lineStyle: { color: p } },
        name: Z || "",
        nameTextStyle: { color: u }
      },
      series: h
    };
    return /* @__PURE__ */ e.jsx("div", { style: { width: "100%", height: g, background: a, borderRadius: r.radiusSm || "8px", overflow: "hidden" }, children: /* @__PURE__ */ e.jsx(er, { chartType: n, echartsRef: W, option: k }) });
  }
  if (n === "scatter3d") {
    const o = Array.isArray(t && t.categories) ? t.categories : [], l = Array.isArray(t && t.series) ? t.series.filter(
      /** @param {any} [s] @returns {any} */
      (b) => !be.has(b.name)
    ) : [], a = r.chartBg || r.surface || "#fff", u = r.text || "#333", p = r.border || "#ccc";
    if (l.length < 2)
      return /* @__PURE__ */ e.jsx(Se, { message: "3D Scatter needs at least two numeric measures (X and Y).", theme: r, chartHeight: L });
    const h = l[0], k = l[1], f = l[2] || null, M = o.map(
      /** @param {any} [cat] @param {any} [ci] @returns {any} */
      (b, H) => ({
        value: [h.values[H] ?? 0, k.values[H] ?? 0, f ? f.values[H] ?? 0 : H],
        name: String(b)
      })
    ), w = {
      backgroundColor: a,
      tooltip: {
        /** @param {any} [params] @returns {any} */
        formatter: (b) => `${o[b.dataIndex] || ""}<br/>X=${P(b.value[0])}, Y=${P(b.value[1])}, Z=${P(b.value[2])}`
      },
      grid3D: {
        boxWidth: 200,
        boxDepth: 80,
        viewControl: { projection: "perspective", autoRotate: !1 },
        light: { main: { intensity: 1.2, shadow: !1 }, ambient: { intensity: 0.4 } }
      },
      xAxis3D: {
        type: "value",
        name: h.name,
        axisLabel: { color: u, fontSize: 10, formatter: P },
        axisLine: { lineStyle: { color: p } },
        nameTextStyle: { color: u }
      },
      yAxis3D: {
        type: "value",
        name: k.name,
        axisLabel: { color: u, fontSize: 10, formatter: P },
        axisLine: { lineStyle: { color: p } },
        nameTextStyle: { color: u }
      },
      zAxis3D: {
        type: "value",
        name: f ? f.name : "Index",
        axisLabel: { color: u, fontSize: 10, formatter: P },
        axisLine: { lineStyle: { color: p } },
        nameTextStyle: { color: u }
      },
      series: [{
        type: "scatter3D",
        data: M,
        symbolSize: 8,
        itemStyle: { color: Ae(0, r, le), opacity: 0.85 },
        label: {
          show: C,
          /** @param {any} [params] @returns {any} */
          formatter: (b) => String(o[b.dataIndex] || ""),
          textStyle: { color: u, fontSize: 10 }
        },
        emphasis: { itemStyle: { opacity: 1 } }
      }]
    };
    return /* @__PURE__ */ e.jsx("div", { style: { width: "100%", height: g, background: a, borderRadius: r.radiusSm || "8px", overflow: "hidden" }, children: /* @__PURE__ */ e.jsx(er, { chartType: n, echartsRef: W, option: w }) });
  }
  if (n === "range") {
    const o = Array.isArray(t && t.categories) ? t.categories : [], l = Array.isArray(t && t.series) ? t.series.filter(
      /** @param {any} [s] @returns {any} */
      (b) => !be.has(b.name)
    ) : [], a = r.chartBg || r.surface || "#fff", u = r.text || "#333", p = r.border || "#ccc", h = r.gridLine || r.border || "#eee";
    if (l.length < 2)
      return /* @__PURE__ */ e.jsx(Se, { message: "Range chart needs at least two measures (low and high values).", theme: r, chartHeight: L });
    const k = [];
    for (let b = 0; b + 1 < l.length; b += 2)
      k.push({ low: l[b], high: l[b + 1] });
    const f = [];
    k.forEach((b, H) => {
      const V = Ae(H, r, le);
      f.push({
        type: "bar",
        name: `_base_${H}`,
        data: o.map(
          /** @param {any} [_] @param {any} [ci] @returns {any} */
          (A, j) => Math.min(b.low.values[j] ?? 0, b.high.values[j] ?? 0)
        ),
        stack: `range_${H}`,
        itemStyle: { opacity: 0 },
        emphasis: { disabled: !0 },
        silent: !0,
        legendHoverLink: !1
      }), f.push({
        type: "bar",
        name: `${b.low.name} – ${b.high.name}`,
        data: o.map(
          /** @param {any} [_] @param {any} [ci] @returns {any} */
          (A, j) => Math.abs((b.high.values[j] ?? 0) - (b.low.values[j] ?? 0))
        ),
        stack: `range_${H}`,
        itemStyle: { color: V, opacity: 0.9 },
        label: {
          show: C,
          position: "inside",
          /** @param {any} [params] @returns {any} */
          formatter: (A) => {
            const j = A.dataIndex, R = b.low.values[j] ?? 0, N = b.high.values[j] ?? 0;
            return `${P(Math.min(R, N))}–${P(Math.max(R, N))}`;
          },
          color: u,
          fontSize: 10
        },
        tooltip: {
          /** @param {any} [params] @returns {any} */
          formatter: (A) => {
            const j = A.dataIndex;
            return `${o[j]}<br/>${b.low.name}: ${P(b.low.values[j] ?? 0)}<br/>${b.high.name}: ${P(b.high.values[j] ?? 0)}`;
          }
        }
      });
    });
    const M = k.map((b, H) => ({ label: `${b.low.name} – ${b.high.name}`, color: Ae(H, r, le) })), w = {
      backgroundColor: a,
      tooltip: { trigger: "axis" },
      xAxis: {
        type: "category",
        data: o.map(
          /** @param {any} [c] @returns {any} */
          (b) => xe(String(b), 14)
        ),
        axisLabel: { color: u, fontSize: 10 },
        axisLine: { lineStyle: { color: p } },
        splitLine: { show: !1 }
      },
      yAxis: {
        type: "value",
        name: Z || "",
        axisLabel: { color: u, fontSize: 10, formatter: P },
        axisLine: { lineStyle: { color: p } },
        splitLine: { lineStyle: { color: h } },
        nameTextStyle: { color: u }
      },
      grid: { left: 60, right: 20, top: 20, bottom: 60 },
      series: f
    };
    return /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", flexDirection: "column", gap: "10px" }, children: [
      /* @__PURE__ */ e.jsx("div", { style: { width: "100%", height: g, background: a, borderRadius: r.radiusSm || "8px", overflow: "hidden" }, children: /* @__PURE__ */ e.jsx(er, { chartType: n, echartsRef: W, option: w }) }),
      m ? /* @__PURE__ */ e.jsx(vt, { items: M, theme: r, hiddenSet: be, onToggle: Qe, position: We, onElementSelect: we }) : null
    ] });
  }
  if (n === "scatter") {
    const o = Array.isArray(t && t.series) ? t.series.filter(
      /** @param {any} [s] @returns {any} */
      ($) => !be.has($.name)
    ) : [], l = Array.isArray(t && t.categories) ? t.categories : [], a = Array.isArray(t && t.categoryTargets) ? t.categoryTargets : [];
    if (o.length < 2)
      return /* @__PURE__ */ e.jsx(Se, { message: "Scatter charts need at least two numeric measures (X and Y).", theme: r, chartHeight: L });
    const u = o[0], p = o.slice(1), h = (u.values || []).filter(
      /** @param {any} [v] @returns {any} */
      ($) => typeof $ == "number" && Number.isFinite($)
    ), k = p.flatMap(
      /** @param {any} [s] @returns {any} */
      ($) => ($.values || []).filter(
        /** @param {any} [v] @returns {any} */
        (D) => typeof D == "number" && Number.isFinite(D)
      )
    );
    if (h.length === 0 || k.length === 0)
      return /* @__PURE__ */ e.jsx(Se, { message: "Not enough numeric data for a scatter chart.", theme: r, chartHeight: L });
    let f = Math.min(...h), M = Math.max(...h), w = Math.min(...k), b = Math.max(...k);
    if (f === M) {
      const $ = Math.abs(M || 1) * 0.15 || 1;
      f -= $, M += $;
    }
    if (w === b) {
      const $ = Math.abs(b || 1) * 0.15 || 1;
      w -= $, b += $;
    }
    const H = (M - f) * 0.06, V = (b - w) * 0.06;
    f -= H, M += H, w -= V, b += V;
    const j = { top: 24, right: 20, bottom: 64, left: Math.max(52, Ct(P(b), 11) + 16) }, R = K - j.left - j.right, N = L - j.top - j.bottom, F = ($) => j.left + ($ - f) / (M - f) * R, U = ($) => j.top + (b - $) / (b - w) * N, oe = Pt(f, M, 5), y = Pt(w, b, 5), q = p.map(
      /** @param {any} [s] @param {any} [i] @returns {any} */
      ($, D) => ({ label: $.name, color: ye($.name, D) })
    ), ne = typeof S == "function";
    return /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", flexDirection: "column", gap: "10px" }, children: [
      /* @__PURE__ */ e.jsxs("div", { style: { position: "relative", width: "100%" }, ...je, children: [
        /* @__PURE__ */ e.jsxs(
          "svg",
          {
            ref: E,
            viewBox: `0 0 ${K} ${L}`,
            width: "100%",
            preserveAspectRatio: "xMidYMid meet",
            style: { display: "block", overflow: "visible" },
            children: [
              y.map(
                /** @param {any} [tick] @param {any} [i] @returns {any} */
                ($, D) => /* @__PURE__ */ e.jsxs("g", { children: [
                  /* @__PURE__ */ e.jsx("line", { x1: j.left, y1: U($), x2: K - j.right, y2: U($), stroke: r.border, strokeDasharray: "3 4" }),
                  /* @__PURE__ */ e.jsx("text", { x: j.left - 8, y: U($) + 4, textAnchor: "end", fontSize: "11", fill: r.textSec, style: { pointerEvents: "none" }, children: P($) })
                ] }, `y-tick-${D}`)
              ),
              oe.map(
                /** @param {any} [tick] @param {any} [i] @returns {any} */
                ($, D) => /* @__PURE__ */ e.jsxs("g", { children: [
                  /* @__PURE__ */ e.jsx("line", { x1: F($), y1: j.top, x2: F($), y2: L - j.bottom, stroke: r.border, strokeDasharray: "3 4" }),
                  /* @__PURE__ */ e.jsx("text", { x: F($), y: L - j.bottom + 18, textAnchor: "middle", fontSize: "11", fill: r.textSec, style: { pointerEvents: "none" }, children: P($) })
                ] }, `x-tick-${D}`)
              ),
              /* @__PURE__ */ e.jsx("line", { x1: j.left, y1: L - j.bottom, x2: K - j.right, y2: L - j.bottom, stroke: r.border }),
              /* @__PURE__ */ e.jsx("line", { x1: j.left, y1: j.top, x2: j.left, y2: L - j.bottom, stroke: r.border }),
              /* @__PURE__ */ e.jsx("text", { x: K / 2, y: L - 8, textAnchor: "middle", fontSize: "11", fontWeight: "700", fill: r.textSec, style: { pointerEvents: "none" }, children: u.name }),
              Z ? /* @__PURE__ */ e.jsx("text", { x: 14, y: (j.top + L - j.bottom) / 2, textAnchor: "middle", fontSize: "11", fontWeight: "700", fill: r.textSec, transform: `rotate(-90, 14, ${(j.top + L - j.bottom) / 2})`, style: { pointerEvents: "none" }, children: Z }) : null,
              p.map(
                /** @param {any} [series] @param {any} [seriesIndex] @returns {any} */
                ($, D) => {
                  const ie = ye($.name, D);
                  return ($.values || []).map(
                    /** @param {any} [yVal] @param {any} [pointIndex] @returns {any} */
                    (se, re) => {
                      const I = u.values[re];
                      if (typeof I != "number" || !Number.isFinite(I) || typeof se != "number" || !Number.isFinite(se)) return null;
                      const te = F(I), ue = U(se), Ie = l[re] || `Point ${re + 1}`, qt = a[re], yt = {
                        "data-tip-cat": Ie,
                        "data-tip-ser": `${$.name} (${u.name}=${P(I)})`,
                        "data-tip-val": P(se),
                        "data-tip-color": ie
                      };
                      return pt.cloneElement(Yt(te, ue, ie, yt, {
                        style: ne && qt ? { cursor: "pointer" } : void 0,
                        onClick: ne && qt ? () => S(qt) : void 0
                      }), { key: `scatter-${D}-${re}` });
                    }
                  );
                }
              ),
              C ? p.map(
                /** @param {any} [series] @param {any} [seriesIndex] @returns {any} */
                ($, D) => {
                  const ie = ye($.name, D);
                  return ($.values || []).map(
                    /** @param {any} [yVal] @param {any} [pointIndex] @returns {any} */
                    (se, re) => {
                      const I = u.values[re];
                      return typeof I != "number" || !Number.isFinite(I) || typeof se != "number" || !Number.isFinite(se) ? null : /* @__PURE__ */ e.jsx(
                        "text",
                        {
                          x: F(I),
                          y: U(se) - 8,
                          textAnchor: "middle",
                          fontSize: "10",
                          fontWeight: "700",
                          fill: ie,
                          style: { pointerEvents: "none" },
                          children: P(se)
                        },
                        `scatter-label-${D}-${re}`
                      );
                    }
                  );
                }
              ) : null
            ]
          }
        ),
        Pe,
        Me,
        Ve,
        Re
      ] }),
      m ? /* @__PURE__ */ e.jsx(vt, { items: q, theme: r, hiddenSet: be, onToggle: Qe, position: We, onElementSelect: we }) : null
    ] });
  }
  if (n === "waterfall") {
    const o = Array.isArray(t && t.series) && t.series.length > 0 ? t.series[0] : null, l = Array.isArray(t && t.categories) ? t.categories : [], a = Array.isArray(t && t.categoryTargets) ? t.categoryTargets : [];
    if (!o || l.length === 0)
      return /* @__PURE__ */ e.jsx(Se, { message: "Waterfall charts need categories and at least one numeric measure.", theme: r, chartHeight: L });
    const u = l.map(
      /** @param {any} [_] @param {any} [i] @returns {any} */
      ($, D) => {
        const ie = o.values[D];
        return typeof ie == "number" && Number.isFinite(ie) ? ie : 0;
      }
    ), p = [];
    let h = 0;
    for (let $ = 0; $ < u.length; $++) {
      const D = h;
      h += u[$], p.push({ label: l[$], start: D, end: h, increment: u[$], type: u[$] >= 0 ? "positive" : "negative" });
    }
    p.push({ label: "Total", start: 0, end: h, increment: h, type: "total" });
    const k = p.map(($) => $.start).concat(p.map(($) => $.end));
    let f = Math.min(...k, 0), M = Math.max(...k, 0);
    if (f === M) {
      const $ = Math.abs(M || 1) * 0.15 || 1;
      f -= $, M += $;
    }
    const w = (M - f) * 0.08;
    f -= w, M += w;
    const b = Pt(f, M, 5), V = { top: 24, right: 20, bottom: 84, left: Math.max(52, Ct(P(M), 11) + 16) }, A = K - V.left - V.right, j = L - V.top - V.bottom, R = ($) => V.top + (M - $) / (M - f) * j, N = A / p.length, F = Math.max(14, Math.min(60, N * 0.6)), U = "#059669", oe = "#DC2626", y = Ae(0, r, le), q = typeof S == "function", ne = [
      { label: "Increase", color: U },
      { label: "Decrease", color: oe },
      { label: "Total", color: y }
    ];
    return /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", flexDirection: "column", gap: "10px" }, children: [
      /* @__PURE__ */ e.jsxs("div", { ref: Oe, style: { width: "100%", minWidth: 0, position: "relative" }, ...je, children: [
        /* @__PURE__ */ e.jsxs(
          "svg",
          {
            ref: E,
            viewBox: `0 0 ${K} ${L}`,
            width: "100%",
            preserveAspectRatio: "xMidYMid meet",
            style: { display: "block", overflow: "visible" },
            children: [
              b.map(
                /** @param {any} [tick] @param {any} [i] @returns {any} */
                ($, D) => /* @__PURE__ */ e.jsxs("g", { children: [
                  /* @__PURE__ */ e.jsx("line", { x1: V.left, y1: R($), x2: K - V.right, y2: R($), stroke: r.border, strokeDasharray: "3 4" }),
                  /* @__PURE__ */ e.jsx("text", { x: V.left - 8, y: R($) + 4, textAnchor: "end", fontSize: "11", fill: r.textSec, style: { pointerEvents: "none" }, children: P($) })
                ] }, `wf-tick-${D}`)
              ),
              /* @__PURE__ */ e.jsx("line", { x1: V.left, y1: R(0), x2: K - V.right, y2: R(0), stroke: r.textSec, strokeOpacity: "0.5" }),
              Z ? /* @__PURE__ */ e.jsx("text", { x: 14, y: (V.top + L - V.bottom) / 2, textAnchor: "middle", fontSize: "11", fontWeight: "700", fill: r.textSec, transform: `rotate(-90, 14, ${(V.top + L - V.bottom) / 2})`, style: { pointerEvents: "none" }, children: Z }) : null,
              p.map(($, D) => {
                const ie = V.left + D * N + N / 2, se = ie - F / 2, re = R(Math.max($.start, $.end)), I = R(Math.min($.start, $.end)), te = Math.max(1, I - re), ue = $.type === "total" ? y : $.type === "positive" ? U : oe, Ie = D < a.length ? a[D] : null;
                return /* @__PURE__ */ e.jsxs("g", { children: [
                  D > 0 ? /* @__PURE__ */ e.jsx(
                    "line",
                    {
                      x1: V.left + (D - 1) * N + N / 2 + F / 2,
                      y1: D === p.length - 1 ? R($.end) : R($.start),
                      x2: se,
                      y2: D === p.length - 1 ? R($.end) : R($.start),
                      stroke: r.textSec,
                      strokeDasharray: "2 2",
                      strokeOpacity: "0.5"
                    }
                  ) : null,
                  /* @__PURE__ */ e.jsx(
                    "rect",
                    {
                      x: se,
                      y: re,
                      width: F,
                      height: te,
                      rx: "3",
                      fill: ue,
                      opacity: "0.9",
                      "data-tip-cat": $.label,
                      "data-tip-ser": $.type === "total" ? "Total" : ($.increment >= 0 ? "+" : "") + P($.increment),
                      "data-tip-val": P($.end),
                      "data-tip-color": ue,
                      style: q && Ie ? { cursor: "pointer" } : void 0,
                      onClick: q && Ie ? () => S(Ie) : void 0
                    }
                  ),
                  C ? /* @__PURE__ */ e.jsx(
                    "text",
                    {
                      x: ie,
                      y: re - 5,
                      textAnchor: "middle",
                      fontSize: "9",
                      fontWeight: "700",
                      fill: r.textSec,
                      style: { pointerEvents: "none" },
                      children: $.type === "total" ? P($.end) : ($.increment >= 0 ? "+" : "") + P($.increment)
                    }
                  ) : null,
                  /* @__PURE__ */ e.jsx(
                    "text",
                    {
                      x: ie,
                      y: L - V.bottom + 16,
                      textAnchor: "middle",
                      fontSize: "10",
                      fontWeight: "600",
                      fill: r.textSec,
                      style: { pointerEvents: "none" },
                      children: xe($.label, 12)
                    }
                  )
                ] }, `wf-bar-${D}`);
              })
            ]
          }
        ),
        Pe,
        Me,
        Ve,
        Re
      ] }),
      m ? /* @__PURE__ */ e.jsx(vt, { items: ne, theme: r, hiddenSet: be, onToggle: Qe, position: We, onElementSelect: we }) : null
    ] });
  }
  if (n === "combo") {
    const o = (Array.isArray(t && t.layers) ? t.layers : []).filter(
      /** @param {any} [layer] @returns {any} */
      (y) => y && !y.hidden && !be.has(y.name) && Array.isArray(y.values) && y.values.some(
        /** @param {any} [value] @returns {any} */
        (q) => q !== null
      )
    );
    if (o.length === 0)
      return /* @__PURE__ */ e.jsx(Se, { message: t.emptyMessage || "No combo layers are configured.", theme: r, chartHeight: L });
    const l = o.some(
      /** @param {any} [layer] @returns {any} */
      (y) => y.axis === "right"
    ), a = { top: 24, right: l ? 76 : 20, bottom: 96, left: 72 }, u = Math.max(1, Array.isArray(t.categories) ? t.categories.length : 0), p = Math.max(1, (K - a.left - a.right) / u), h = Math.max(22, Math.min(72, p * 0.72)), k = o.filter(
      /** @param {any} [layer] @returns {any} */
      (y) => y.type === "bar"
    ), f = o.filter(
      /** @param {any} [layer] @returns {any} */
      (y) => y.type === "area"
    ), M = o.filter(
      /** @param {any} [layer] @returns {any} */
      (y) => y.type === "line"
    ), w = Ir(
      o.filter(
        /** @param {any} [layer] @returns {any} */
        (y) => y.axis !== "right"
      ).flatMap(
        /** @param {any} [layer] @returns {any} */
        (y) => y.values
      ),
      L,
      a
    ), b = l ? Ir(
      o.filter(
        /** @param {any} [layer] @returns {any} */
        (y) => y.axis === "right"
      ).flatMap(
        /** @param {any} [layer] @returns {any} */
        (y) => y.values
      ),
      L,
      a
    ) : w, H = Array.isArray(t.categoryTargets) ? t.categoryTargets : [], V = o.map(
      /** @param {any} [layer] @param {any} [index] @returns {any} */
      (y, q) => ({
        label: y.name,
        color: y.color || Ae(q, r, le)
      })
    ), A = (y) => y.axis === "right" ? b.scaleY : w.scaleY, j = (y) => y.axis === "right" ? b.baselineY : w.baselineY, R = (y) => (
      /** @param {any} [v] @returns {any} */
      ((q) => At(q, y.valueFormat || Q || "auto"))
    ), N = o.find(
      /** @param {any} [layer] @returns {any} */
      (y) => y.axis === "right"
    ), F = N ? R(N) : P, U = 4, oe = Math.max(8, (h - (Math.max(k.length, 1) - 1) * U) / Math.max(k.length, 1));
    return /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", flexDirection: "column", gap: "10px" }, children: [
      /* @__PURE__ */ e.jsxs("div", { ref: Oe, style: { width: "100%", minWidth: 0, position: "relative", ...G }, ...je, children: [
        /* @__PURE__ */ e.jsxs(
          "svg",
          {
            ref: E,
            viewBox: `0 0 ${K} ${L}`,
            preserveAspectRatio: "xMidYMid meet",
            style: {
              width: "100%",
              height: "auto",
              display: "block",
              maxWidth: "100%",
              ...Je
            },
            role: "img",
            "aria-label": t.title || "Combo chart",
            children: [
              w.tickValues.map(
                /** @param {any} [tickValue] @param {any} [index] @returns {any} */
                (y, q) => {
                  const ne = w.scaleY(y);
                  return /* @__PURE__ */ e.jsxs("g", { children: [
                    /* @__PURE__ */ e.jsx(
                      "line",
                      {
                        x1: a.left,
                        x2: K - a.right,
                        y1: ne,
                        y2: ne,
                        stroke: r.border,
                        strokeOpacity: "0.7",
                        strokeDasharray: "4 4"
                      }
                    ),
                    /* @__PURE__ */ e.jsx(
                      "text",
                      {
                        x: a.left - 10,
                        y: ne + 4,
                        textAnchor: "end",
                        fontSize: "11",
                        fill: r.textSec,
                        children: P(y)
                      }
                    )
                  ] }, `combo-left-tick-${q}`);
                }
              ),
              l ? b.tickValues.map(
                /** @param {any} [tickValue] @param {any} [index] @returns {any} */
                (y, q) => {
                  const ne = b.scaleY(y);
                  return /* @__PURE__ */ e.jsx(
                    "text",
                    {
                      x: K - a.right + 10,
                      y: ne + 4,
                      textAnchor: "start",
                      fontSize: "11",
                      fill: r.textSec,
                      children: F(y)
                    },
                    `combo-right-tick-${q}`
                  );
                }
              ) : null,
              Z ? /* @__PURE__ */ e.jsx("text", { x: 14, y: (a.top + L - a.bottom) / 2, textAnchor: "middle", fontSize: "11", fontWeight: "700", fill: r.textSec, transform: `rotate(-90, 14, ${(a.top + L - a.bottom) / 2})`, style: { pointerEvents: "none" }, children: Z }) : null,
              /* @__PURE__ */ e.jsx(
                "line",
                {
                  x1: a.left,
                  x2: K - a.right,
                  y1: w.baselineY,
                  y2: w.baselineY,
                  stroke: r.textSec,
                  strokeOpacity: "0.45"
                }
              ),
              k.map(
                /** @param {any} [layer] @param {any} [barLayerIndex] @returns {any} */
                (y, q) => t.categories.map(
                  /** @param {any} [category] @param {any} [categoryIndex] @returns {any} */
                  (ne, $) => {
                    const D = y.values[$];
                    if (D == null) return null;
                    const ie = a.left + $ * p + (p - h) / 2, se = A(y), re = j(y), I = se(D), te = y.color || Ae(q, r, le), ue = ie + q * (oe + U), Ie = R(y);
                    return /* @__PURE__ */ e.jsxs(pt.Fragment, { children: [
                      /* @__PURE__ */ e.jsx(
                        "rect",
                        {
                          x: ue,
                          y: Math.min(I, re),
                          width: oe,
                          height: Math.max(1, Math.abs(re - I)),
                          rx: "3",
                          fill: te,
                          opacity: "0.9",
                          "data-tip-cat": ne,
                          "data-tip-ser": y.name,
                          "data-tip-val": Ie(D),
                          "data-tip-color": te
                        }
                      ),
                      C ? /* @__PURE__ */ e.jsx(
                        "text",
                        {
                          x: ue + oe / 2,
                          y: D >= 0 ? Math.min(I, re) - 4 : Math.max(I, re) + 12,
                          textAnchor: "middle",
                          fontSize: "9",
                          fontWeight: "700",
                          fill: r.textSec,
                          style: { pointerEvents: "none" },
                          children: Ie(D)
                        }
                      ) : null
                    ] }, `${y.id}-${ne}-${q}`);
                  }
                )
              ),
              f.map(
                /** @param {any} [layer] @param {any} [layerIndex] @returns {any} */
                (y, q) => {
                  const ne = t.categories.map(
                    /** @param {any} [_] @param {any} [categoryIndex] @returns {any} */
                    (re, I) => {
                      const te = y.values[I];
                      if (te == null) return null;
                      const ue = a.left + I * p + p / 2, Ie = A(y);
                      return {
                        x: ue,
                        y: Ie(te),
                        baseY: j(y),
                        rawValue: te
                      };
                    }
                  ), $ = Hr(ne), D = fr(ne), ie = y.color || Ae(k.length + q, r, le), se = R(y);
                  return /* @__PURE__ */ e.jsxs("g", { children: [
                    $ ? /* @__PURE__ */ e.jsx("path", { d: $, fill: ie, opacity: "0.16", style: { pointerEvents: "none" } }) : null,
                    D ? /* @__PURE__ */ e.jsx("path", { d: D, fill: "none", stroke: ie, strokeWidth: "2.5", strokeLinejoin: "round", strokeLinecap: "round", strokeDasharray: gr(Wt[y.name]), style: { pointerEvents: "none" } }) : null,
                    ne.map(
                      /** @param {any} [point] @param {any} [pointIndex] @returns {any} */
                      (re, I) => re ? /* @__PURE__ */ e.jsxs(pt.Fragment, { children: [
                        /* @__PURE__ */ e.jsx(
                          "circle",
                          {
                            cx: re.x,
                            cy: re.y,
                            r: "4",
                            fill: ie,
                            stroke: r.surfaceBg || r.background || "#fff",
                            strokeWidth: "2",
                            "data-tip-cat": t.categories[I],
                            "data-tip-ser": y.name,
                            "data-tip-val": se(re.rawValue),
                            "data-tip-color": ie
                          }
                        ),
                        C ? /* @__PURE__ */ e.jsx("text", { x: re.x, y: re.y - 8, textAnchor: "middle", fontSize: "9", fontWeight: "700", fill: r.textSec, style: { pointerEvents: "none" }, children: se(re.rawValue) }) : null
                      ] }, `${y.id}-area-pt-${I}`) : null
                    )
                  ] }, `combo-area-${y.id}`);
                }
              ),
              M.map(
                /** @param {any} [layer] @param {any} [layerIndex] @returns {any} */
                (y, q) => {
                  const ne = t.categories.map(
                    /** @param {any} [_] @param {any} [categoryIndex] @returns {any} */
                    (se, re) => {
                      const I = y.values[re];
                      return I == null ? null : {
                        x: a.left + re * p + p / 2,
                        y: A(y)(I),
                        rawValue: I
                      };
                    }
                  ), $ = fr(ne), D = y.color || Ae(k.length + f.length + q, r, le), ie = R(y);
                  return /* @__PURE__ */ e.jsxs("g", { children: [
                    $ ? /* @__PURE__ */ e.jsx("path", { d: $, fill: "none", stroke: D, strokeWidth: "3", strokeLinejoin: "round", strokeLinecap: "round", strokeDasharray: gr(Wt[y.name]), style: { pointerEvents: "none" } }) : null,
                    ne.map(
                      /** @param {any} [point] @param {any} [pointIndex] @returns {any} */
                      (se, re) => se ? /* @__PURE__ */ e.jsxs(pt.Fragment, { children: [
                        /* @__PURE__ */ e.jsx(
                          "circle",
                          {
                            cx: se.x,
                            cy: se.y,
                            r: "4",
                            fill: D,
                            stroke: r.surfaceBg || r.background || "#fff",
                            strokeWidth: "2",
                            "data-tip-cat": t.categories[re],
                            "data-tip-ser": y.name,
                            "data-tip-val": ie(se.rawValue),
                            "data-tip-color": D
                          }
                        ),
                        C ? /* @__PURE__ */ e.jsx("text", { x: se.x, y: se.y - 8, textAnchor: "middle", fontSize: "9", fontWeight: "700", fill: r.textSec, style: { pointerEvents: "none" }, children: ie(se.rawValue) }) : null
                      ] }, `${y.id}-point-${re}`) : null
                    )
                  ] }, `combo-line-${y.id}`);
                }
              ),
              t.categories.map(
                /** @param {any} [category] @param {any} [categoryIndex] @returns {any} */
                (y, q) => {
                  const ne = a.left + q * p + p / 2;
                  return /* @__PURE__ */ e.jsx(
                    "text",
                    {
                      x: ne,
                      y: L - a.bottom + 28,
                      textAnchor: "middle",
                      fontSize: "11",
                      fill: r.textSec,
                      children: xe(y, 18)
                    },
                    `combo-label-${q}`
                  );
                }
              ),
              typeof S == "function" ? t.categories.map(
                /** @param {any} [_] @param {any} [categoryIndex] @returns {any} */
                (y, q) => {
                  const ne = H[q];
                  return ne ? /* @__PURE__ */ e.jsx(
                    "rect",
                    {
                      x: a.left + q * p,
                      y: a.top,
                      width: p,
                      height: L - a.top - a.bottom,
                      fill: "transparent",
                      style: { cursor: "pointer" },
                      onClick: () => S(ne)
                    },
                    `combo-hit-${q}`
                  ) : null;
                }
              ) : null
            ]
          }
        ),
        Pe,
        Me,
        Ve,
        Re
      ] }),
      m ? /* @__PURE__ */ e.jsx(vt, { items: V, theme: r, hiddenSet: be, onToggle: Qe, position: We, onElementSelect: we }) : null
    ] });
  }
  if (!x)
    return /* @__PURE__ */ e.jsx(Se, { message: "No numeric data available for this chart.", theme: r, chartHeight: L });
  const kr = Pt(x.minValue, x.maxValue, T || 5), St = Ke ? Array.from(new Set(
    (t.stackedGroups || []).reduce(
      /** @param {any} [labels] @param {any} [group] @returns {any} */
      (o, l) => ((l.segments || []).forEach(
        /** @param {any} [segment] @returns {any} */
        (a) => {
          a && a.label && o.push(a.label);
        }
      ), o),
      []
    )
  )) : [], ur = St.reduce(
    /** @param {any} [acc] @param {any} [label] @param {any} [index] @returns {any} */
    (o, l, a) => (o[l] = Ae(a, r, le), o),
    {}
  ), Mt = Ke ? St.map(
    /** @param {any} [label] @returns {any} */
    (o) => ({ label: o, color: ur[o] || Ae(0, r, le) })
  ) : (t.series || []).map(
    /** @param {any} [series] @param {any} [index] @returns {any} */
    (o, l) => ({
      label: o.name,
      color: ye(o.name, l)
    })
  ), Zt = x.hasHierarchicalBands ? t.categoryBands.reduce(
    /** @param {any} [groups] @param {any} [band] @param {any} [index] @returns {any} */
    (o, l, a) => {
      const u = o[o.length - 1];
      return u && u.groupKey === l.groupKey ? (u.endIndex = a, o) : (o.push({
        groupKey: l.groupKey,
        outerLabel: l.outerLabel,
        startIndex: a,
        endIndex: a
      }), o);
    },
    []
  ) : [], Vt = Array.isArray(t && t.categoryTargets) ? t.categoryTargets : [], wr = typeof S == "function" && Vt.length === t.categories.length;
  return /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", flexDirection: "column", gap: "10px" }, children: [
    /* @__PURE__ */ e.jsxs("div", { ref: Oe, style: { width: "100%", minWidth: 0, position: "relative", ...G }, ...je, children: [
      /* @__PURE__ */ e.jsxs(
        "svg",
        {
          ref: E,
          viewBox: `0 0 ${K} ${L}`,
          preserveAspectRatio: "xMidYMid meet",
          style: {
            width: "100%",
            height: "auto",
            display: "block",
            maxWidth: "100%",
            ...Je
          },
          role: "img",
          "aria-label": t.title,
          onClick: we ? at : void 0,
          children: [
            ae ? /* @__PURE__ */ e.jsx("defs", { children: (t.series || []).map(
              /** @param {any} [ser] @param {any} [si] @returns {any} */
              (o, l) => {
                const a = ye(o.name, l), u = Wr.find((h) => h.value === nr) || Wr[0], p = Bn(a, sr);
                return /* @__PURE__ */ e.jsxs("linearGradient", { id: `pg-grad-${l}`, x1: u.x1, y1: u.y1, x2: u.x2, y2: u.y2, children: [
                  /* @__PURE__ */ e.jsx("stop", { offset: p[0].offset, stopColor: a, stopOpacity: p[0].stopOpacity }),
                  /* @__PURE__ */ e.jsx("stop", { offset: p[1].offset, stopColor: a, stopOpacity: p[1].stopOpacity })
                ] }, `grad-${l}`);
              }
            ) }) : null,
            kr.map(
              /** @param {any} [tickValue] @param {any} [index] @returns {any} */
              (o, l) => {
                const a = x.scaleY ? x.scaleY(o) : null, u = x.scaleX ? x.scaleX(o) : null, p = Be ? `${Math.round(o)}%` : P(o);
                return /* @__PURE__ */ e.jsx("g", { children: x.horizontalBarMode ? /* @__PURE__ */ e.jsxs(e.Fragment, { children: [
                  /* @__PURE__ */ e.jsx("line", { x1: u, y1: x.margin.top, x2: u, y2: L - x.margin.bottom, stroke: r.border, strokeDasharray: "3 4" }),
                  /* @__PURE__ */ e.jsx("text", { x: u, y: L - x.margin.bottom + 18, textAnchor: "middle", fontSize: "11", fill: r.textSec, "data-chart-element-type": "axis", "data-chart-element-id": "x", style: we ? { cursor: "pointer" } : void 0, children: p })
                ] }) : /* @__PURE__ */ e.jsxs(e.Fragment, { children: [
                  /* @__PURE__ */ e.jsx("line", { x1: x.margin.left, y1: a, x2: K - x.margin.right, y2: a, stroke: r.border, strokeDasharray: "3 4" }),
                  /* @__PURE__ */ e.jsx("text", { x: x.margin.left - 8, y: a + 4, textAnchor: "end", fontSize: "11", fill: r.textSec, "data-chart-element-type": "axis", "data-chart-element-id": "y", style: we ? { cursor: "pointer" } : void 0, children: p })
                ] }) }, `tick-${l}`);
              }
            ),
            /* @__PURE__ */ e.jsx(
              "line",
              {
                x1: x.horizontalBarMode ? x.baselineX : x.margin.left,
                y1: x.horizontalBarMode ? x.margin.top : x.baselineY,
                x2: x.horizontalBarMode ? x.baselineX : K - x.margin.right,
                y2: x.horizontalBarMode ? L - x.margin.bottom : x.baselineY,
                stroke: r.textSec,
                strokeWidth: "1"
              }
            ),
            Z ? /* @__PURE__ */ e.jsx("text", { x: 14, y: (x.margin.top + L - x.margin.bottom) / 2, textAnchor: "middle", fontSize: "11", fontWeight: "700", fill: r.textSec, transform: `rotate(-90, 14, ${(x.margin.top + L - x.margin.bottom) / 2})`, style: { pointerEvents: "none" }, children: Z }) : null,
            Array.isArray(X) && X.length > 0 && X.map((o, l) => {
              const a = Number(o.value);
              if (!Number.isFinite(a)) return null;
              const u = o.color || r.primary, p = o.orient === "v", h = gr(o.dash || "dashed") || "6 3";
              if (p) {
                const f = x.margin.left + a * x.step;
                return f < x.margin.left - 2 || f > K - x.margin.right + 2 ? null : /* @__PURE__ */ e.jsxs("g", { children: [
                  /* @__PURE__ */ e.jsx("line", { x1: f, y1: x.margin.top, x2: f, y2: L - x.margin.bottom, stroke: u, strokeWidth: "1.5", strokeDasharray: h, style: { pointerEvents: "none" } }),
                  o.label ? /* @__PURE__ */ e.jsx("text", { x: f + 4, y: x.margin.top + 12, textAnchor: "start", fontSize: "10", fontWeight: "700", fill: u, style: { pointerEvents: "none" }, children: o.label }) : null
                ] }, `ref-line-${l}`);
              }
              if (!x.scaleY) return null;
              const k = x.scaleY(a);
              return k < x.margin.top - 2 || k > L - x.margin.bottom + 2 ? null : /* @__PURE__ */ e.jsxs("g", { children: [
                /* @__PURE__ */ e.jsx("line", { x1: x.margin.left, y1: k, x2: K - x.margin.right, y2: k, stroke: u, strokeWidth: "1.5", strokeDasharray: h, style: { pointerEvents: "none" } }),
                o.label ? /* @__PURE__ */ e.jsx("text", { x: K - x.margin.right - 4, y: k - 4, textAnchor: "end", fontSize: "10", fontWeight: "700", fill: u, style: { pointerEvents: "none" }, children: o.label }) : null,
                typeof tt == "function" ? /* @__PURE__ */ e.jsx(
                  "circle",
                  {
                    cx: x.margin.left + 22,
                    cy: k,
                    r: 6,
                    fill: u,
                    stroke: "white",
                    strokeWidth: "1.5",
                    style: { cursor: "ns-resize" },
                    onMouseDown: (f) => {
                      f.preventDefault(), f.stopPropagation();
                      const M = f.clientY, w = a, { plotHeight: b, maxValue: H, minValue: V } = x, A = H - V;
                      if (A <= 0) return;
                      const j = (N) => {
                        const F = w - (N.clientY - M) / b * A;
                        tt(
                          /** @param {any} [prev] @returns {any} */
                          (U) => U.map(
                            /** @param {any} [l] @param {any} [j] @returns {any} */
                            (oe, y) => y === l ? { ...oe, value: String(Math.round(F * 1e3) / 1e3) } : oe
                          )
                        );
                      }, R = () => {
                        window.removeEventListener("mousemove", j), window.removeEventListener("mouseup", R);
                      };
                      window.addEventListener("mousemove", j), window.addEventListener("mouseup", R);
                    }
                  }
                ) : null
              ] }, `ref-line-${l}`);
            }),
            Ze && !x.horizontalBarMode && (n === "bar" || n === "line" || n === "area" || n === "scatter") && Array.isArray(t.series) && t.series.length > 0 && x.scaleY ? t.series.filter(
              /** @param {any} [s] @returns {any} */
              (l) => !be.has(l.name)
            ).map(
              /** @param {any} [ser] @param {any} [tsi] @returns {any} */
              (l, a) => {
                const u = l.values || [], p = It === "moving_avg" ? Jn(u, ct) : Qn(u);
                if (!p) return null;
                const h = p.map(
                  /** @param {any} [v] @param {any} [i] @returns {any} */
                  (w, b) => Number.isFinite(w) ? { x: x.margin.left + b * x.step + x.step / 2, y: x.scaleY(w) } : null
                ), k = fr(h);
                if (!k) return null;
                const f = ye(l.name, a), M = st || f;
                return /* @__PURE__ */ e.jsx(
                  "path",
                  {
                    d: k,
                    fill: "none",
                    stroke: M,
                    strokeWidth: String(Xt || 2),
                    strokeDasharray: "8 4",
                    strokeLinecap: "round",
                    opacity: "0.78",
                    style: { pointerEvents: "none" }
                  },
                  `trendline-${a}`
                );
              }
            ) : null,
            x.hasHierarchicalBands && Zt.map(
              /** @param {any} [group] @param {any} [groupIndex] @returns {any} */
              (o, l) => {
                if (l === Zt.length - 1) return null;
                const a = x.horizontalBarMode ? x.margin.top + (o.endIndex + 1) * x.step : x.margin.left + (o.endIndex + 1) * x.step;
                return /* @__PURE__ */ e.jsx(
                  "line",
                  {
                    x1: x.horizontalBarMode ? x.margin.left : a,
                    y1: x.horizontalBarMode ? a : x.margin.top,
                    x2: x.horizontalBarMode ? K - x.margin.right : a,
                    y2: x.horizontalBarMode ? a : L - x.margin.bottom + 58,
                    stroke: r.border,
                    strokeDasharray: "4 4"
                  },
                  `group-divider-${o.groupKey}-${l}`
                );
              }
            ),
            Ke && (t.stackedGroups || []).map(
              /** @param {any} [group] @param {any} [groupIndex] @returns {any} */
              (o, l) => {
                const a = x.horizontalBarMode ? x.margin.top + l * x.step + (x.step - x.groupWidth) / 2 : x.margin.left + l * x.step + (x.step - x.groupWidth) / 2, u = Math.max(14, x.groupWidth * 0.64);
                let p = 0, h = 0;
                return /* @__PURE__ */ e.jsxs("g", { children: [
                  (o.segments || []).map(
                    /** @param {any} [segment] @returns {any} */
                    (k) => {
                      const f = k && typeof k.value == "number" && Number.isFinite(k.value) ? k.value : null;
                      if (f === null) return null;
                      const M = f >= 0 ? p : h, w = M + f;
                      f >= 0 ? p = w : h = w;
                      const b = ur[k.label] || Ae(0, r, le);
                      if (x.horizontalBarMode) {
                        const R = x.scaleX(M), N = x.scaleX(w);
                        return /* @__PURE__ */ e.jsx(
                          "rect",
                          {
                            x: Math.min(R, N),
                            y: a,
                            width: Math.max(1, Math.abs(N - R)),
                            height: u,
                            rx: "3",
                            fill: b,
                            opacity: "0.94",
                            "data-tip-cat": o.label,
                            "data-tip-ser": k.label,
                            "data-tip-val": P(f),
                            "data-tip-color": b
                          },
                          `${o.key}-${k.path || k.label}`
                        );
                      }
                      const H = x.scaleY(M), V = x.scaleY(w), A = Math.min(H, V), j = Math.max(1, Math.abs(V - H));
                      return /* @__PURE__ */ e.jsx(
                        "rect",
                        {
                          x: a,
                          y: A,
                          width: u,
                          height: j,
                          rx: "3",
                          fill: b,
                          opacity: "0.94",
                          "data-tip-cat": o.label,
                          "data-tip-ser": k.label,
                          "data-tip-val": P(f),
                          "data-tip-color": b
                        },
                        `${o.key}-${k.path || k.label}`
                      );
                    }
                  ),
                  x.horizontalBarMode ? /* @__PURE__ */ e.jsx(
                    "text",
                    {
                      x: x.margin.left - 10,
                      y: a + u / 2 + 4,
                      textAnchor: "end",
                      fontSize: "11",
                      fill: r.textSec,
                      children: xe(o.label, 22)
                    }
                  ) : /* @__PURE__ */ e.jsx(
                    "text",
                    {
                      x: a + u / 2,
                      y: L - x.margin.bottom + 30,
                      textAnchor: "middle",
                      fontSize: "11",
                      fill: r.textSec,
                      children: xe(o.label, 20)
                    }
                  )
                ] }, `stacked-group-${o.key}`);
              }
            ),
            !Ke && n === "bar" && t.categories.map(
              /** @param {any} [category] @param {any} [categoryIndex] @returns {any} */
              (o, l) => {
                const a = x.horizontalBarMode ? x.margin.top + l * x.step + (x.step - x.groupWidth) / 2 : x.margin.left + l * x.step + (x.step - x.groupWidth) / 2, u = ot || Be ? Math.max(14, x.groupWidth * 0.64) : Math.max(6, x.groupWidth / Math.max(t.series.length, 1) - 4);
                let p = 0, h = 0;
                return /* @__PURE__ */ e.jsx("g", { children: t.series.map(
                  /** @param {any} [series] @param {any} [seriesIndex] @returns {any} */
                  (k, f) => {
                    if (be.has(k.name)) return null;
                    const M = k.values[l];
                    if (M == null) return null;
                    const w = ye(k.name, f), b = ae ? `url(#pg-grad-${f})` : w;
                    if (ot || Be) {
                      const j = Be && Ye ? Ye[l] : null, R = Be && j ? M / j * 100 : M, N = R >= 0 ? p : h, F = N + R;
                      R >= 0 ? p = F : h = F;
                      const U = Be ? `${(Math.abs(M / j) * 100).toFixed(1)}% (${P(M)})` : P(M), oe = { "data-tip-cat": o, "data-tip-ser": k.name, "data-tip-val": U, "data-tip-color": w };
                      if (x.horizontalBarMode) {
                        const ne = x.scaleX(N), $ = x.scaleX(F);
                        return /* @__PURE__ */ e.jsx(
                          "rect",
                          {
                            x: Math.min(ne, $),
                            y: a,
                            width: Math.max(1, Math.abs($ - ne)),
                            height: u,
                            rx: "3",
                            fill: b,
                            opacity: "0.92",
                            style: { transition: fe ? "width 0.35s ease, x 0.35s ease" : void 0 },
                            ...oe
                          },
                          `${k.name}-${f}-${o}-${l}`
                        );
                      }
                      const y = x.scaleY(N), q = x.scaleY(F);
                      return /* @__PURE__ */ e.jsx(
                        "rect",
                        {
                          x: a,
                          y: Math.min(y, q),
                          width: u,
                          height: Math.max(1, Math.abs(q - y)),
                          rx: "3",
                          fill: b,
                          opacity: "0.92",
                          style: { transition: fe ? "height 0.35s ease, y 0.35s ease" : void 0 },
                          ...oe
                        },
                        `${k.name}-${f}-${o}-${l}`
                      );
                    }
                    if (x.horizontalBarMode) {
                      const j = x.scaleX(M), R = a + f * (u + 4);
                      return /* @__PURE__ */ e.jsxs(pt.Fragment, { children: [
                        /* @__PURE__ */ e.jsx(
                          "rect",
                          {
                            x: Math.min(j, x.baselineX),
                            y: R,
                            width: Math.max(1, Math.abs(x.baselineX - j)),
                            height: u,
                            rx: "3",
                            fill: b,
                            opacity: "0.9",
                            style: { transition: fe ? "width 0.35s ease, x 0.35s ease" : void 0 },
                            "data-tip-cat": o,
                            "data-tip-ser": k.name,
                            "data-tip-val": P(M),
                            "data-tip-color": w
                          }
                        ),
                        C ? /* @__PURE__ */ e.jsx(
                          "text",
                          {
                            x: M >= 0 ? Math.max(j, x.baselineX) + 4 : Math.min(j, x.baselineX) - 4,
                            y: R + u / 2 + 3,
                            textAnchor: M >= 0 ? "start" : "end",
                            fontSize: "9",
                            fontWeight: "700",
                            fill: r.textSec,
                            style: { pointerEvents: "none" },
                            children: P(M)
                          }
                        ) : null
                      ] }, `${k.name}-${f}-${o}-${l}`);
                    }
                    const H = x.scaleY(M), V = Math.max(1, Math.abs(x.baselineY - H)), A = a + f * (u + 4);
                    return /* @__PURE__ */ e.jsxs(pt.Fragment, { children: [
                      /* @__PURE__ */ e.jsx(
                        "rect",
                        {
                          x: A,
                          y: Math.min(H, x.baselineY),
                          width: u,
                          height: V,
                          rx: "3",
                          fill: b,
                          opacity: "0.9",
                          style: { transition: fe ? "height 0.35s ease, y 0.35s ease" : void 0, cursor: we ? "pointer" : void 0 },
                          "data-tip-cat": o,
                          "data-tip-ser": k.name,
                          "data-tip-val": P(M),
                          "data-tip-color": w,
                          "data-chart-element-type": "series",
                          "data-chart-element-id": k.name
                        }
                      ),
                      C ? /* @__PURE__ */ e.jsx(
                        "text",
                        {
                          x: A + u / 2,
                          y: M >= 0 ? Math.min(H, x.baselineY) - 4 : Math.max(H, x.baselineY) + 12,
                          textAnchor: "middle",
                          fontSize: "9",
                          fontWeight: "700",
                          fill: r.textSec,
                          style: { pointerEvents: "none" },
                          children: P(M)
                        }
                      ) : null
                    ] }, `${k.name}-${f}-${o}-${l}`);
                  }
                ) }, `bar-group-${o}-${l}`);
              }
            ),
            (n === "line" || n === "area") && (() => {
              const o = t.categories.map(() => 0), l = t.categories.map(() => 0);
              return t.series.map(
                /** @param {any} [series] @param {any} [seriesIndex] @returns {any} */
                (a, u) => {
                  if (be.has(a.name)) return null;
                  const p = ye(a.name, u), h = t.categories.map(
                    /** @param {any} [_] @param {any} [categoryIndex] @returns {any} */
                    (M, w) => {
                      const b = a.values[w];
                      if (b == null) return null;
                      const H = x.margin.left + w * x.step + x.step / 2;
                      if (zt || Be) {
                        const V = Be && Ye ? Ye[w] : null, A = Be && V ? b / V * 100 : b, j = A >= 0 ? o[w] : l[w], R = j + A;
                        return A >= 0 ? o[w] = R : l[w] = R, {
                          x: H,
                          y: x.scaleY(R),
                          baseY: x.scaleY(j),
                          rawValue: b
                        };
                      }
                      return {
                        x: H,
                        y: x.scaleY(b),
                        baseY: x.baselineY,
                        rawValue: b
                      };
                    }
                  ), k = fr(h), f = n === "area" ? Hr(h) : "";
                  return /* @__PURE__ */ e.jsxs("g", { children: [
                    n === "area" && f && /* @__PURE__ */ e.jsx("path", { d: f, fill: ae ? `url(#pg-grad-${u})` : p, opacity: zt || Be ? "0.46" : "0.16", style: { pointerEvents: "none" } }),
                    k && /* @__PURE__ */ e.jsx("path", { d: k, fill: "none", stroke: p, strokeWidth: "3", strokeLinejoin: "round", strokeLinecap: "round", strokeDasharray: gr(Wt[a.name]), style: { pointerEvents: "none" } }),
                    h.map(
                      /** @param {any} [point] @param {any} [pointIndex] @returns {any} */
                      (M, w) => M ? /* @__PURE__ */ e.jsxs(pt.Fragment, { children: [
                        pt.cloneElement(Yt(M.x, M.y, p, {
                          "data-tip-cat": t.categories[w],
                          "data-tip-ser": a.name,
                          "data-tip-val": P(M.rawValue),
                          "data-tip-color": p
                        }), { key: `marker-${u}-${w}` }),
                        C ? /* @__PURE__ */ e.jsx(
                          "text",
                          {
                            x: M.x,
                            y: M.y - 8,
                            textAnchor: "middle",
                            fontSize: "9",
                            fontWeight: "700",
                            fill: r.textSec,
                            style: { pointerEvents: "none" },
                            children: P(M.rawValue)
                          }
                        ) : null
                      ] }, `${a.name}-${w}`) : null
                    )
                  ] }, `${a.name}-${n}`);
                }
              );
            })(),
            wr && t.categories.map(
              /** @param {any} [_] @param {any} [categoryIndex] @returns {any} */
              (o, l) => {
                const a = Vt[l];
                return a ? x.horizontalBarMode ? /* @__PURE__ */ e.jsx(
                  "rect",
                  {
                    x: x.margin.left,
                    y: x.margin.top + l * x.step,
                    width: K - x.margin.left - x.margin.right,
                    height: x.step,
                    fill: "transparent",
                    style: { cursor: "pointer" },
                    onClick: () => S(a)
                  },
                  `category-hit-horizontal-${l}`
                ) : /* @__PURE__ */ e.jsx(
                  "rect",
                  {
                    x: x.margin.left + l * x.step,
                    y: x.margin.top,
                    width: x.step,
                    height: L - x.margin.top - x.margin.bottom,
                    fill: "transparent",
                    style: { cursor: "pointer" },
                    onClick: () => S(a)
                  },
                  `category-hit-vertical-${l}`
                ) : null;
              }
            ),
            Ke ? null : x.horizontalBarMode ? x.hasHierarchicalBands ? /* @__PURE__ */ e.jsxs(e.Fragment, { children: [
              Zt.map(
                /** @param {any} [group] @returns {any} */
                (o) => {
                  const l = x.margin.top + o.startIndex * x.step, a = x.margin.top + (o.endIndex + 1) * x.step, u = (l + a) / 2;
                  return /* @__PURE__ */ e.jsx("g", { children: /* @__PURE__ */ e.jsx(
                    "text",
                    {
                      x: 10,
                      y: u + 4,
                      textAnchor: "start",
                      fontSize: "11",
                      fontWeight: "700",
                      fill: r.text,
                      children: xe(o.outerLabel, 18)
                    }
                  ) }, `outer-label-horizontal-${o.groupKey}`);
                }
              ),
              t.categoryBands.map(
                /** @param {any} [band] @param {any} [categoryIndex] @returns {any} */
                (o, l) => {
                  const a = x.margin.top + l * x.step + x.step / 2, u = o && o.innerLabel ? String(o.innerLabel) : "";
                  return u ? /* @__PURE__ */ e.jsx(
                    "text",
                    {
                      x: x.margin.left - 10,
                      y: a + 4,
                      textAnchor: "end",
                      fontSize: "11",
                      fill: r.textSec,
                      children: xe(u, 18)
                    },
                    `inner-label-horizontal-${l}`
                  ) : null;
                }
              )
            ] }) : t.categories.map(
              /** @param {any} [category] @param {any} [categoryIndex] @returns {any} */
              (o, l) => {
                const a = x.margin.top + l * x.step + x.step / 2;
                return /* @__PURE__ */ e.jsx(
                  "text",
                  {
                    x: x.margin.left - 10,
                    y: a + 4,
                    textAnchor: "end",
                    fontSize: "11",
                    fill: r.textSec,
                    children: xe(o, 22)
                  },
                  `label-horizontal-${l}`
                );
              }
            ) : x.hasHierarchicalBands ? /* @__PURE__ */ e.jsxs(e.Fragment, { children: [
              Zt.map(
                /** @param {any} [group] @returns {any} */
                (o) => {
                  const l = x.margin.left + o.startIndex * x.step, a = x.margin.left + (o.endIndex + 1) * x.step, u = (l + a) / 2;
                  return /* @__PURE__ */ e.jsx("g", { children: /* @__PURE__ */ e.jsx(
                    "text",
                    {
                      x: u,
                      y: L - x.margin.bottom + 68,
                      textAnchor: "middle",
                      fontSize: "11",
                      fontWeight: "700",
                      fill: r.text,
                      children: xe(o.outerLabel, 22)
                    }
                  ) }, `outer-label-${o.groupKey}`);
                }
              ),
              t.categoryBands.map(
                /** @param {any} [band] @param {any} [categoryIndex] @returns {any} */
                (o, l) => {
                  const a = x.margin.left + l * x.step + x.step / 2, u = o && o.innerLabel ? String(o.innerLabel) : "";
                  return /* @__PURE__ */ e.jsx("g", { children: u ? /* @__PURE__ */ e.jsx(
                    "text",
                    {
                      x: a,
                      y: L - x.margin.bottom + 30,
                      textAnchor: "middle",
                      fontSize: "11",
                      fill: r.textSec,
                      children: xe(u, 18)
                    }
                  ) : null }, `inner-label-${l}`);
                }
              )
            ] }) : t.categories.map(
              /** @param {any} [category] @param {any} [categoryIndex] @returns {any} */
              (o, l) => {
                if (Dt.visibleIndexes && !Dt.visibleIndexes.has(l)) return null;
                const a = x.margin.left + l * x.step + x.step / 2;
                return /* @__PURE__ */ e.jsx("g", { transform: `translate(${a}, ${L - x.margin.bottom + 18}) rotate(${qe})`, children: /* @__PURE__ */ e.jsxs("text", { textAnchor: qe === 0 ? "middle" : "start", fontSize: "11", fill: r.textSec, "data-chart-element-type": "axis", "data-chart-element-id": "x", style: we ? { cursor: "pointer" } : void 0, children: [
                  /* @__PURE__ */ e.jsx("title", { children: String(o) }),
                  xe(o, Dt.maxChars)
                ] }) }, `label-${l}`);
              }
            )
          ]
        }
      ),
      Pe,
      Ve
    ] }),
    m ? /* @__PURE__ */ e.jsx(vt, { items: Mt, theme: r, hiddenSet: be, onToggle: Qe, position: We, onElementSelect: we }) : null
  ] });
}, ds = ({ chartType: t, barLayout: n, onChange: c, canStack: i, theme: r }) => {
  const g = (m, C = !1) => ({
    border: `1px solid ${m === n ? r.primary : r.border}`,
    background: m === n ? r.select : r.headerSubtleBg || r.hover,
    color: m === n ? r.primary : r.text,
    borderRadius: r.radiusSm || "8px",
    padding: "6px 8px",
    fontSize: "11px",
    fontWeight: 700,
    cursor: C ? "not-allowed" : "pointer",
    opacity: C ? 0.45 : 1
  });
  return /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", gap: "6px", flexWrap: "wrap" }, children: [
    /* @__PURE__ */ e.jsx("button", { onClick: () => c("grouped"), style: g("grouped"), children: t === "area" ? "Normal" : "Grouped" }),
    /* @__PURE__ */ e.jsx(
      "button",
      {
        onClick: () => {
          i && c("stacked");
        },
        style: g("stacked", !i),
        title: i ? t === "area" ? "Stack area series" : "Stack series or visible child rows" : t === "area" ? "Stacked area needs at least two visible series" : "Stacked bars need multiple visible series or visible child groups",
        children: "Stacked"
      }
    ),
    /* @__PURE__ */ e.jsx(
      "button",
      {
        onClick: () => {
          i && c("stacked100");
        },
        style: g("stacked100", !i),
        title: i ? "Normalize each category to 100%" : "Needs multiple series",
        children: "100%"
      }
    )
  ] });
}, us = ({ orientation: t, onChange: n, theme: c }) => {
  const i = (r) => ({
    border: `1px solid ${r === t ? c.primary : c.border}`,
    background: r === t ? c.select : c.headerSubtleBg || c.hover,
    color: r === t ? c.primary : c.text,
    borderRadius: c.radiusSm || "8px",
    padding: "6px 8px",
    fontSize: "11px",
    fontWeight: 700,
    cursor: "pointer"
  });
  return /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", gap: "6px", flexWrap: "wrap" }, children: [
    /* @__PURE__ */ e.jsx("button", { onClick: () => n("rows"), style: i("rows"), children: "By Rows" }),
    /* @__PURE__ */ e.jsx("button", { onClick: () => n("columns"), style: i("columns"), children: "By Columns" })
  ] });
}, xs = ({ axisMode: t, onChange: n, theme: c }) => {
  const i = (r) => ({
    border: `1px solid ${r === t ? c.primary : c.border}`,
    background: r === t ? c.select : c.headerSubtleBg || c.hover,
    color: r === t ? c.primary : c.text,
    borderRadius: c.radiusSm || "8px",
    padding: "6px 8px",
    fontSize: "11px",
    fontWeight: 700,
    cursor: "pointer"
  });
  return /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", gap: "6px", flexWrap: "wrap" }, children: [
    /* @__PURE__ */ e.jsx("button", { onClick: () => n("vertical"), style: i("vertical"), children: "Vertical" }),
    /* @__PURE__ */ e.jsx("button", { onClick: () => n("horizontal"), style: i("horizontal"), children: "Horizontal" })
  ] });
}, ps = ({ level: t, onChange: n, maxLevel: c, theme: i }) => {
  if (!c || c <= 1) return null;
  const r = (g) => ({
    border: `1px solid ${g === t ? i.primary : i.border}`,
    background: g === t ? i.select : i.headerSubtleBg || i.hover,
    color: g === t ? i.primary : i.text,
    borderRadius: i.radiusSm || "8px",
    padding: "6px 8px",
    fontSize: "11px",
    fontWeight: 700,
    cursor: "pointer",
    minWidth: "34px"
  });
  return /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", gap: "6px", flexWrap: "wrap" }, children: [
    /* @__PURE__ */ e.jsx("button", { onClick: () => n("all"), style: r("all"), children: "All" }),
    Array.from({ length: c }, (g, m) => m + 1).map((g) => /* @__PURE__ */ e.jsx("button", { onClick: () => n(g), style: r(g), children: g }, g))
  ] });
}, fs = ({ available: t, active: n, onChange: c, theme: i }) => {
  const r = new Set(n || []), g = (t || []).every(
    /** @param {any} key */
    (S) => r.has(S)
  ), m = (S) => ({
    border: `1px solid ${S ? i.primary : i.border}`,
    background: S ? i.select : i.headerSubtleBg || i.hover,
    color: S ? i.primary : i.text,
    borderRadius: i.radiusSm || "8px",
    padding: "5px 8px",
    fontSize: "11px",
    fontWeight: 700,
    cursor: "pointer"
  }), C = (S) => {
    const E = r.has(S) ? (n || []).filter(
      /** @param {any} entry */
      (W) => W !== S
    ) : (t || []).filter(
      /** @param {any} entry */
      (W) => W === S || r.has(W)
    );
    E.length !== 0 && c(E.length === (t || []).length ? "all" : E);
  };
  return /* @__PURE__ */ e.jsxs("div", { role: "group", "aria-label": "Chart measures", style: { display: "flex", gap: "5px", flexWrap: "wrap" }, children: [
    /* @__PURE__ */ e.jsx("button", { type: "button", "aria-pressed": g, onClick: () => c("all"), style: m(g), children: "All" }),
    (t || []).map(
      /** @param {any} key */
      (S) => /* @__PURE__ */ e.jsx("button", { type: "button", "aria-pressed": r.has(S), onClick: () => C(S), style: m(r.has(S) && !g), children: S }, S)
    )
  ] });
}, hs = ({ title: t, subtitle: n, note: c, theme: i }) => !t && !n && !c ? null : /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", flexDirection: "column", gap: "4px" }, children: [
  t ? /* @__PURE__ */ e.jsx("div", { style: { fontSize: "14px", fontWeight: 800, color: i.text }, children: t }) : null,
  n ? /* @__PURE__ */ e.jsx("div", { style: { fontSize: "11px", color: i.textSec }, children: n }) : null,
  c ? /* @__PURE__ */ e.jsx("div", { style: { fontSize: "11px", color: i.textSec }, children: c }) : null
] }), ce = ({ label: t, theme: n, children: c, controlMinWidth: i = "180px" }) => /* @__PURE__ */ e.jsxs("div", { style: {
  display: "flex",
  alignItems: "flex-start",
  justifyContent: "space-between",
  gap: "10px",
  flexWrap: "wrap"
}, children: [
  /* @__PURE__ */ e.jsx("div", { style: { display: "flex", flexDirection: "column", gap: "3px", flex: "1 1 180px", minWidth: "132px" }, children: /* @__PURE__ */ e.jsx("div", { style: { fontSize: "11px", fontWeight: 700, color: n.text }, children: t }) }),
  /* @__PURE__ */ e.jsx("div", { style: {
    display: "flex",
    justifyContent: "flex-end",
    alignItems: "flex-start",
    flex: "1 1 210px",
    minWidth: i
  }, children: c })
] }), gs = ({
  rowLimit: t,
  onRowLimitChange: n,
  columnLimit: c,
  onColumnLimitChange: i,
  theme: r
}) => {
  const g = {
    width: "58px",
    border: `1px solid ${r.border}`,
    background: r.surfaceBg || r.background || "#fff",
    color: r.text,
    borderRadius: r.radiusSm || "8px",
    padding: "6px 8px",
    fontSize: "11px",
    fontWeight: 700
  }, m = {
    display: "flex",
    alignItems: "center",
    gap: "6px",
    color: r.textSec,
    fontSize: "11px",
    fontWeight: 700
  }, C = (S, E) => (
    /** @param {any} [event] @returns {any} */
    ((W) => {
      S && S(An(W.target.value, E));
    })
  );
  return /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", gap: "8px", alignItems: "center", flexWrap: "wrap" }, children: [
    /* @__PURE__ */ e.jsxs("label", { style: m, children: [
      "Rows",
      /* @__PURE__ */ e.jsx(
        "input",
        {
          type: "number",
          min: "1",
          step: "1",
          value: t,
          onChange: C(n, $n),
          style: g
        }
      )
    ] }),
    /* @__PURE__ */ e.jsxs("label", { style: m, children: [
      "Cols",
      /* @__PURE__ */ e.jsx(
        "input",
        {
          type: "number",
          min: "1",
          step: "1",
          value: c,
          onChange: C(i, Wn),
          style: g
        }
      )
    ] })
  ] });
}, bs = ({
  layers: t,
  onChange: n,
  availableColumns: c,
  theme: i
}) => {
  const r = $r(c), g = kn(t, r), [m, C] = v.useState(""), S = v.useMemo(
    () => wn(r),
    [r]
  ), E = v.useMemo(
    () => new Map(S.map(
      /** @param {any} [option] @returns {any} */
      (z) => [z.id, z]
    )),
    [S]
  ), W = m.trim().toLowerCase(), O = v.useMemo(
    () => W ? S.filter(
      /** @param {any} [option] @returns {any} */
      (z) => z.searchText.includes(W)
    ) : S,
    [S, W]
  ), Q = v.useMemo(() => {
    const z = /* @__PURE__ */ new Map();
    return O.forEach(
      /** @param {any} [option] @returns {any} */
      (Y) => {
        z.has(Y.groupLabel) || z.set(Y.groupLabel, []), z.get(Y.groupLabel).push(Y);
      }
    ), Array.from(z.entries()).map(([Y, T]) => ({ label: Y, options: T }));
  }, [O]), Z = {
    border: `1px solid ${i.border}`,
    background: i.surfaceBg || i.background || "#fff",
    color: i.text,
    borderRadius: i.radiusSm || "8px",
    padding: "6px 8px",
    fontSize: "11px",
    fontWeight: 700
  }, s = (z, Y) => {
    typeof n == "function" && n(g.map(
      /** @param {any} [layer] @returns {any} */
      (T) => T.id === z ? { ...T, ...Y || {} } : T
    ));
  }, _ = (z, Y) => {
    if (typeof n != "function") return;
    const T = g.findIndex(
      /** @param {any} [layer] @returns {any} */
      (Fe) => Fe.id === z
    ), de = T + Y;
    if (T < 0 || de < 0 || de >= g.length) return;
    const ee = [...g], [ae] = ee.splice(T, 1);
    ee.splice(de, 0, ae), n(ee);
  }, X = (z) => {
    if (typeof n != "function") return;
    const Y = g.filter(
      /** @param {any} [layer] @returns {any} */
      (T) => T.id !== z
    );
    n(Y.length > 0 ? Y : Sn(r, 1));
  }, pe = () => {
    if (typeof n != "function") return;
    const z = new Set(g.map(
      /** @param {any} [layer] @returns {any} */
      (de) => de.columnId
    )), Y = r.find(
      /** @param {any} [column] @returns {any} */
      (de) => !z.has(de.id)
    ) || r[0];
    if (!Y) return;
    const T = Mn({
      id: `layer-${g.length + 1}`,
      type: _r[g.length % _r.length],
      columnId: Y.id,
      axis: g.length === 1 ? "right" : "left",
      name: Cn(Y)
    }, r, g.length);
    n([...g, T]);
  };
  return r.length === 0 ? /* @__PURE__ */ e.jsx("div", { style: { fontSize: "11px", color: i.textSec }, children: "No visible numeric/value columns are available for combo layers." }) : /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", flexDirection: "column", gap: "8px", width: "100%" }, children: [
    /* @__PURE__ */ e.jsxs("div", { style: {
      display: "flex",
      flexWrap: "wrap",
      alignItems: "center",
      justifyContent: "space-between",
      gap: "8px",
      padding: "10px",
      border: `1px solid ${i.border}`,
      borderRadius: i.radiusSm || "8px",
      background: i.headerSubtleBg || i.hover
    }, children: [
      /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", flexDirection: "column", gap: "3px", flex: "1 1 240px", minWidth: "220px" }, children: [
        /* @__PURE__ */ e.jsx("div", { style: { fontSize: "11px", fontWeight: 800, color: i.text }, children: "Measure Search" }),
        /* @__PURE__ */ e.jsx("div", { style: { fontSize: "10px", color: i.textSec }, children: "Search across all available chart measures and grouped pivot columns." })
      ] }),
      /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", alignItems: "center", gap: "8px", flex: "1 1 320px", minWidth: "240px", justifyContent: "flex-end" }, children: [
        /* @__PURE__ */ e.jsx(
          "input",
          {
            type: "search",
            value: m,
            onChange: (z) => C(z.target.value),
            placeholder: "Search measures, groups, or column ids",
            style: { ...Z, width: "100%", maxWidth: "360px" }
          }
        ),
        /* @__PURE__ */ e.jsxs("div", { style: { fontSize: "10px", fontWeight: 700, color: i.textSec, whiteSpace: "nowrap" }, children: [
          O.length,
          " / ",
          S.length
        ] })
      ] })
    ] }),
    O.length === 0 ? /* @__PURE__ */ e.jsx("div", { style: { fontSize: "11px", color: i.textSec, padding: "2px 2px 0 2px" }, children: "No measures match the current search. Clear the search to see the full catalog." }) : null,
    g.map(
      /** @param {any} [layer] @param {any} [layerIndex] @returns {any} */
      (z, Y) => {
        const T = E.get(z.columnId) || null, de = Q.some(
          /** @param {any} [group] @returns {any} */
          (ee) => ee.options.some(
            /** @param {any} [option] @returns {any} */
            (ae) => ae.id === z.columnId
          )
        );
        return /* @__PURE__ */ e.jsxs(
          "div",
          {
            style: {
              display: "flex",
              flexDirection: "column",
              gap: "10px",
              width: "100%",
              padding: "12px",
              border: `1px solid ${i.border}`,
              borderRadius: i.radiusSm || "8px",
              background: i.surfaceBg || i.background || "#fff",
              boxShadow: i.shadowInset || "none"
            },
            children: [
              /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", alignItems: "flex-start", justifyContent: "space-between", gap: "10px", flexWrap: "wrap" }, children: [
                /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", flexDirection: "column", gap: "4px", minWidth: "180px" }, children: [
                  /* @__PURE__ */ e.jsx("div", { style: { fontSize: "11px", fontWeight: 800, color: i.text }, children: `Layer ${Y + 1}` }),
                  /* @__PURE__ */ e.jsx("div", { style: { fontSize: "11px", color: i.textSec }, children: T ? T.fullLabel : z.name || "Select a measure" }),
                  T ? /* @__PURE__ */ e.jsx("div", { style: { fontSize: "10px", color: i.textSec }, children: `${T.groupLabel} | ${T.id}` }) : null
                ] }),
                /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", alignItems: "center", gap: "6px", flexWrap: "wrap" }, children: [
                  /* @__PURE__ */ e.jsx(
                    "button",
                    {
                      type: "button",
                      onClick: () => _(z.id, -1),
                      disabled: Y === 0,
                      style: {
                        border: `1px solid ${i.border}`,
                        background: i.headerSubtleBg || i.hover,
                        color: i.textSec,
                        borderRadius: i.radiusSm || "8px",
                        padding: "6px 8px",
                        fontSize: "11px",
                        fontWeight: 700,
                        cursor: Y === 0 ? "not-allowed" : "pointer",
                        opacity: Y === 0 ? 0.45 : 1
                      },
                      children: "Up"
                    }
                  ),
                  /* @__PURE__ */ e.jsx(
                    "button",
                    {
                      type: "button",
                      onClick: () => _(z.id, 1),
                      disabled: Y === g.length - 1,
                      style: {
                        border: `1px solid ${i.border}`,
                        background: i.headerSubtleBg || i.hover,
                        color: i.textSec,
                        borderRadius: i.radiusSm || "8px",
                        padding: "6px 8px",
                        fontSize: "11px",
                        fontWeight: 700,
                        cursor: Y === g.length - 1 ? "not-allowed" : "pointer",
                        opacity: Y === g.length - 1 ? 0.45 : 1
                      },
                      children: "Down"
                    }
                  ),
                  /* @__PURE__ */ e.jsx(
                    "button",
                    {
                      type: "button",
                      onClick: () => X(z.id),
                      style: {
                        border: `1px solid ${i.border}`,
                        background: i.headerSubtleBg || i.hover,
                        color: i.textSec,
                        borderRadius: i.radiusSm || "8px",
                        padding: "6px 8px",
                        fontSize: "11px",
                        fontWeight: 700,
                        cursor: "pointer"
                      },
                      children: "Remove"
                    }
                  )
                ] })
              ] }),
              /* @__PURE__ */ e.jsxs("div", { style: {
                display: "grid",
                gridTemplateColumns: "repeat(auto-fit, minmax(180px, 1fr))",
                gap: "8px",
                alignItems: "start",
                width: "100%"
              }, children: [
                /* @__PURE__ */ e.jsxs("label", { style: { display: "flex", flexDirection: "column", gap: "5px", minWidth: 0 }, children: [
                  /* @__PURE__ */ e.jsx("span", { style: { fontSize: "10px", fontWeight: 800, letterSpacing: "0.06em", textTransform: "uppercase", color: i.textSec }, children: "Measure" }),
                  /* @__PURE__ */ e.jsxs(
                    et,
                    {
                      size: "sm",
                      "aria-label": "Measure",
                      value: z.columnId || "",
                      onChange: (ee) => {
                        const ae = E.get(ee.target.value) || null;
                        s(z.id, {
                          columnId: ee.target.value,
                          name: ae ? ae.fullLabel : z.name
                        });
                      },
                      style: Z,
                      children: [
                        !de && T ? /* @__PURE__ */ e.jsx("optgroup", { label: "Current Layer Measure", children: /* @__PURE__ */ e.jsx("option", { value: T.id, children: T.fullLabel }) }) : null,
                        Q.map(
                          /** @param {any} [group] @returns {any} */
                          (ee) => /* @__PURE__ */ e.jsx("optgroup", { label: `${ee.label} (${ee.options.length})`, children: ee.options.map(
                            /** @param {any} [option] @returns {any} */
                            (ae) => /* @__PURE__ */ e.jsx("option", { value: ae.id, children: ae.leafLabel }, ae.id)
                          ) }, ee.label)
                        )
                      ]
                    }
                  )
                ] }),
                /* @__PURE__ */ e.jsxs("label", { style: { display: "flex", flexDirection: "column", gap: "5px" }, children: [
                  /* @__PURE__ */ e.jsx("span", { style: { fontSize: "10px", fontWeight: 800, letterSpacing: "0.06em", textTransform: "uppercase", color: i.textSec }, children: "Layer Type" }),
                  /* @__PURE__ */ e.jsxs(
                    et,
                    {
                      size: "sm",
                      "aria-label": "Layer Type",
                      value: z.type,
                      onChange: (ee) => s(z.id, { type: ee.target.value }),
                      style: Z,
                      children: [
                        /* @__PURE__ */ e.jsx("option", { value: "bar", children: "Bar" }),
                        /* @__PURE__ */ e.jsx("option", { value: "line", children: "Line" }),
                        /* @__PURE__ */ e.jsx("option", { value: "area", children: "Area" })
                      ]
                    }
                  )
                ] }),
                /* @__PURE__ */ e.jsxs("label", { style: { display: "flex", flexDirection: "column", gap: "5px" }, children: [
                  /* @__PURE__ */ e.jsx("span", { style: { fontSize: "10px", fontWeight: 800, letterSpacing: "0.06em", textTransform: "uppercase", color: i.textSec }, children: "Axis" }),
                  /* @__PURE__ */ e.jsxs(
                    et,
                    {
                      size: "sm",
                      "aria-label": "Axis",
                      value: z.axis,
                      onChange: (ee) => s(z.id, { axis: ee.target.value }),
                      style: Z,
                      children: [
                        /* @__PURE__ */ e.jsx("option", { value: "left", children: "Left Axis" }),
                        /* @__PURE__ */ e.jsx("option", { value: "right", children: "Right Axis" })
                      ]
                    }
                  )
                ] }),
                /* @__PURE__ */ e.jsxs("label", { style: { display: "flex", flexDirection: "column", gap: "5px" }, children: [
                  /* @__PURE__ */ e.jsx("span", { style: { fontSize: "10px", fontWeight: 800, letterSpacing: "0.06em", textTransform: "uppercase", color: i.textSec }, children: "Format" }),
                  /* @__PURE__ */ e.jsxs(
                    et,
                    {
                      size: "sm",
                      "aria-label": "Format",
                      value: z.valueFormat || "auto",
                      onChange: (ee) => s(z.id, { valueFormat: ee.target.value }),
                      style: Z,
                      children: [
                        /* @__PURE__ */ e.jsx("option", { value: "auto", children: "Auto" }),
                        /* @__PURE__ */ e.jsx("option", { value: "number", children: "Number" }),
                        /* @__PURE__ */ e.jsx("option", { value: "compact", children: "Compact (K/M)" }),
                        /* @__PURE__ */ e.jsx("option", { value: "percent", children: "Percent" }),
                        /* @__PURE__ */ e.jsx("option", { value: "currency", children: "Currency ($)" })
                      ]
                    }
                  )
                ] }),
                /* @__PURE__ */ e.jsxs("label", { style: { display: "flex", flexDirection: "column", gap: "5px" }, children: [
                  /* @__PURE__ */ e.jsx("span", { style: { fontSize: "10px", fontWeight: 800, letterSpacing: "0.06em", textTransform: "uppercase", color: i.textSec }, children: "Color" }),
                  /* @__PURE__ */ e.jsx(
                    "input",
                    {
                      type: "color",
                      value: z.color || "#6366f1",
                      onChange: (ee) => s(z.id, { color: ee.target.value }),
                      style: { width: "100%", height: "34px", padding: "2px 4px", border: `1px solid ${i.border}`, borderRadius: i.radiusSm || "8px", cursor: "pointer", background: "none" },
                      title: "Override color for this layer"
                    }
                  )
                ] })
              ] })
            ]
          },
          z.id
        );
      }
    ),
    /* @__PURE__ */ e.jsx("div", { children: /* @__PURE__ */ e.jsx(
      "button",
      {
        type: "button",
        onClick: pe,
        style: {
          border: `1px solid ${i.primary}`,
          background: i.select,
          color: i.primary,
          borderRadius: i.radiusSm || "8px",
          padding: "6px 10px",
          fontSize: "11px",
          fontWeight: 700,
          cursor: "pointer"
        },
        children: "Add Layer"
      }
    ) })
  ] });
}, ys = ({ sortMode: t, onChange: n, theme: c }) => {
  const i = [
    { value: "natural", label: "Natural" },
    { value: "value_desc", label: "Value Desc" },
    { value: "value_asc", label: "Value Asc" },
    { value: "label_asc", label: "Label A-Z" },
    { value: "label_desc", label: "Label Z-A" }
  ];
  return /* @__PURE__ */ e.jsx(
    et,
    {
      size: "sm",
      value: t,
      onChange: (r) => n(r.target.value),
      style: {
        border: `1px solid ${c.border}`,
        background: c.surfaceBg || c.background || "#fff",
        color: c.text,
        borderRadius: c.radiusSm || "8px",
        padding: "6px 8px",
        fontSize: "11px",
        fontWeight: 700,
        minWidth: "132px"
      },
      title: "Chart ordering",
      children: i.map((r) => /* @__PURE__ */ e.jsx("option", { value: r.value, children: r.label }, r.value))
    }
  );
}, vs = ({ interactionMode: t, onChange: n, theme: c }) => {
  const i = (r) => ({
    border: `1px solid ${r === t ? c.primary : c.border}`,
    background: r === t ? c.select : c.headerSubtleBg || c.hover,
    color: r === t ? c.primary : c.text,
    borderRadius: c.radiusSm || "8px",
    padding: "6px 8px",
    fontSize: "11px",
    fontWeight: 700,
    cursor: "pointer"
  });
  return /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", gap: "6px", flexWrap: "wrap" }, children: [
    /* @__PURE__ */ e.jsx("button", { onClick: () => n("focus"), style: i("focus"), title: "Jump the grid to the matching row or column", children: "Jump to Grid" }),
    /* @__PURE__ */ e.jsx("button", { onClick: () => n("filter"), style: i("filter"), title: "Apply the clicked chart item as a pivot filter", children: "Filter Grid" }),
    /* @__PURE__ */ e.jsx("button", { onClick: () => n("event"), style: i("event"), title: "Send the chart click to Dash only and leave the grid unchanged", children: "No Grid Change" })
  ] });
}, ms = ({ scope: t, onChange: n, theme: c }) => {
  const i = (r) => ({
    border: `1px solid ${r === t ? c.primary : c.border}`,
    background: r === t ? c.select : c.headerSubtleBg || c.hover,
    color: r === t ? c.primary : c.text,
    borderRadius: c.radiusSm || "8px",
    padding: "6px 8px",
    fontSize: "11px",
    fontWeight: 700,
    cursor: "pointer"
  });
  return /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", gap: "6px", flexWrap: "wrap" }, children: [
    /* @__PURE__ */ e.jsx("button", { onClick: () => n("viewport"), style: i("viewport"), children: "Viewport" }),
    /* @__PURE__ */ e.jsx("button", { onClick: () => n("root"), style: i("root"), children: "From Start" })
  ] });
}, tr = "http://www.w3.org/2000/svg", Lr = (t, n) => {
  if (!t || typeof document > "u") return null;
  const c = vr(n), i = t.cloneNode(!0), r = (i.getAttribute("viewBox") || "").split(/[\s,]+/).map(Number), g = r.length === 4 && r[2] > 0 ? r[2] : t.clientWidth || 800, m = r.length === 4 && r[3] > 0 ? r[3] : t.clientHeight || 400, C = c.title ? 42 : 0, S = qr(
    c.legendItems,
    g,
    /** @param {any} [label] @returns {any} */
    (X) => String(X || "").length * 6.4
  ), E = S.length > 0 ? S.length * 22 + 14 : 0, W = c.legendPosition === "top" ? E : 0, O = C + W, Q = C + m + E, Z = Array.from(i.childNodes), s = document.createElementNS(tr, "g");
  s.setAttribute("transform", `translate(0 ${O})`), Z.forEach(
    /** @param {any} [child] @returns {any} */
    (X) => s.appendChild(X)
  ), i.appendChild(s), i.setAttribute("viewBox", `0 0 ${g} ${Q}`), i.setAttribute("width", String(g)), i.setAttribute("height", String(Q)), i.setAttribute("xmlns", tr);
  const _ = document.createElementNS(tr, "rect");
  if (_.setAttribute("x", "0"), _.setAttribute("y", "0"), _.setAttribute("width", String(g)), _.setAttribute("height", String(Q)), _.setAttribute("fill", c.background), i.insertBefore(_, s), c.title) {
    const X = document.createElementNS(tr, "text");
    X.setAttribute("x", "16"), X.setAttribute("y", "27"), X.setAttribute("fill", c.textColor), X.setAttribute("font-size", "16"), X.setAttribute("font-weight", "700"), X.setAttribute("font-family", "Inter, Arial, sans-serif"), X.textContent = c.title, i.appendChild(X);
  }
  if (S.length > 0) {
    const X = c.legendPosition === "top" ? C + 16 : C + m + 18;
    S.forEach(
      /** @param {any} [row] @param {any} [rowIndex] @returns {any} */
      (pe, z) => {
        let Y = 16;
        pe.forEach(
          /** @param {any} [item] @returns {any} */
          (T) => {
            const de = X + z * 22, ee = document.createElementNS(tr, "circle");
            ee.setAttribute("cx", String(Y + 5)), ee.setAttribute("cy", String(de - 4)), ee.setAttribute("r", "5"), ee.setAttribute("fill", T.hidden ? c.secondaryTextColor : T.color || "#2563eb"), ee.setAttribute("opacity", T.hidden ? "0.35" : "1"), i.appendChild(ee);
            const ae = document.createElementNS(tr, "text");
            ae.setAttribute("x", String(Y + 16)), ae.setAttribute("y", String(de)), ae.setAttribute("fill", c.secondaryTextColor), ae.setAttribute("font-size", "11"), ae.setAttribute("font-family", "Inter, Arial, sans-serif"), ae.setAttribute("opacity", T.hidden ? "0.45" : "1"), ae.textContent = T.label, i.appendChild(ae), Y += T.width;
          }
        );
      }
    );
  }
  return i;
}, js = async (t, n, c) => {
  if (!t || typeof window > "u") return;
  const i = Lr(t, c);
  if (!i) return;
  const g = new XMLSerializer().serializeToString(i), m = new Blob([g], { type: "image/svg+xml;charset=utf-8" });
  yr(m, `${n}.svg`);
}, Qr = (t, n = 2) => new Promise((c) => {
  if (!t) {
    c(null);
    return;
  }
  const r = new XMLSerializer().serializeToString(t), g = t.getAttribute("viewBox");
  let m = t.clientWidth || 800, C = t.clientHeight || 400;
  if (g) {
    const Z = g.split(/[\s,]+/).map(Number);
    Z.length === 4 && Z[2] > 0 && Z[3] > 0 && (m = Z[2], C = Z[3]);
  }
  const S = document.createElement("canvas");
  S.width = m * n, S.height = C * n;
  const E = S.getContext("2d");
  E.fillStyle = "#ffffff", E.fillRect(0, 0, S.width, S.height);
  const W = new Image(), O = new Blob([r], { type: "image/svg+xml;charset=utf-8" }), Q = URL.createObjectURL(O);
  W.onload = () => {
    E.drawImage(W, 0, 0, S.width, S.height), URL.revokeObjectURL(Q), c(S);
  }, W.onerror = () => {
    URL.revokeObjectURL(Q), c(null);
  }, W.src = Q;
}), ks = async (t, n, c) => {
  const i = await Qr(Lr(t, c));
  i && i.toBlob(
    /** @param {any} [blob] @returns {any} */
    (r) => {
      r && yr(r, `${n}.png`);
    },
    "image/png"
  );
}, ws = async (t, n) => {
  if (typeof navigator > "u" || !navigator.clipboard || !navigator.clipboard.write) return !1;
  const c = await Qr(Lr(t, n));
  if (!c) return !1;
  try {
    const i = await new Promise((r) => c.toBlob(r, "image/png"));
    return i ? (await navigator.clipboard.write([new ClipboardItem({ "image/png": i })]), !0) : !1;
  } catch {
    return !1;
  }
}, xt = /* @__PURE__ */ new Set(["bar3d", "line3d", "scatter3d", "range", "boxplot", "nightingale"]), Ss = (t) => new Promise((n) => {
  const c = new Image();
  c.onload = () => n(c), c.onerror = () => n(null), c.src = t;
}), Jr = async (t, n) => {
  const c = t && t.current && t.current.getEchartsInstance();
  if (!c) return null;
  const i = vr(n), r = c.getDataURL({ type: "png", pixelRatio: 2 }), g = await Ss(r);
  if (!g) return null;
  const m = Math.max(1, g.naturalWidth / Math.max(1, c.getWidth())), C = i.title ? Math.round(42 * m) : 0, E = document.createElement("canvas").getContext("2d");
  E.font = "11px Inter, Arial, sans-serif";
  const W = qr(
    i.legendItems,
    c.getWidth(),
    /** @param {any} [label] @returns {any} */
    (X) => E.measureText(String(X || "")).width
  ), O = W.length > 0 ? Math.round((W.length * 22 + 14) * m) : 0, Q = i.legendPosition === "top" ? O : 0, Z = C + Q, s = document.createElement("canvas");
  s.width = g.naturalWidth, s.height = C + g.naturalHeight + O;
  const _ = s.getContext("2d");
  if (_.fillStyle = i.background, _.fillRect(0, 0, s.width, s.height), _.drawImage(g, 0, Z), i.title && (_.fillStyle = i.textColor, _.font = `700 ${Math.round(16 * m)}px Inter, Arial, sans-serif`, _.textBaseline = "alphabetic", _.fillText(i.title, Math.round(16 * m), Math.round(27 * m))), W.length > 0) {
    const X = i.legendPosition === "top" ? C + Math.round(16 * m) : C + g.naturalHeight + Math.round(18 * m);
    _.font = `${Math.round(11 * m)}px Inter, Arial, sans-serif`, W.forEach(
      /** @param {any} [row] @param {any} [rowIndex] @returns {any} */
      (pe, z) => {
        let Y = Math.round(16 * m);
        pe.forEach(
          /** @param {any} [item] @returns {any} */
          (T) => {
            const de = X + Math.round(z * 22 * m);
            _.globalAlpha = T.hidden ? 0.35 : 1, _.fillStyle = T.hidden ? i.secondaryTextColor : T.color || "#2563eb", _.beginPath(), _.arc(Y + Math.round(5 * m), de - Math.round(4 * m), Math.round(5 * m), 0, Math.PI * 2), _.fill(), _.globalAlpha = T.hidden ? 0.45 : 1, _.fillStyle = i.secondaryTextColor, _.fillText(T.label, Y + Math.round(16 * m), de), _.globalAlpha = 1, Y += Math.round(T.width * m);
          }
        );
      }
    );
  }
  return s;
}, Ms = async (t, n, c) => {
  const i = await Jr(t, c);
  i && i.toBlob(
    /** @param {any} [blob] @returns {any} */
    (r) => {
      r && yr(r, `${n}.png`);
    },
    "image/png"
  );
}, Cs = async (t, n) => {
  if (!(t && t.current && t.current.getEchartsInstance()) || typeof navigator > "u" || !navigator.clipboard || !navigator.clipboard.write) return !1;
  try {
    const i = await Jr(t, n);
    if (!i) return !1;
    const r = await new Promise((g) => i.toBlob(g, "image/png"));
    return r ? (await navigator.clipboard.write([new ClipboardItem({ "image/png": r })]), !0) : !1;
  } catch {
    return !1;
  }
}, en = ({
  model: t,
  chartType: n,
  chartLayers: c,
  onChartLayersChange: i,
  availableColumns: r,
  barLayout: g,
  axisMode: m,
  onChartTypeChange: C,
  onBarLayoutChange: S,
  onAxisModeChange: E,
  orientation: W,
  onOrientationChange: O,
  hierarchyLevel: Q,
  onHierarchyLevelChange: Z,
  theme: s,
  title: _,
  onTitleChange: X,
  subtitle: pe,
  note: z,
  chartHeight: Y,
  onChartHeightChange: T,
  rowLimit: de,
  onRowLimitChange: ee,
  columnLimit: ae,
  onColumnLimitChange: Fe,
  sortMode: fe,
  onSortModeChange: Xe,
  onMeasureIdsChange: Le,
  interactionMode: tt,
  onInteractionModeChange: Ze,
  serverScope: It,
  onServerScopeChange: ct,
  showServerScope: We = !1,
  floating: Ht = !1,
  immersiveMode: ke = !1,
  onCategoryActivate: nr,
  allowHierarchyCharts: sr = !0,
  locked: st = !1,
  onToggleLock: Xt,
  configOpen: $t,
  onConfigChange: Wt,
  settingsPanelWidth: ft,
  onSettingsPanelWidthChange: Ft,
  initialSettings: B = {},
  onSettingsChange: we
}) => {
  const le = n === "combo", P = n === "sparkline", Ke = le ? !1 : n === "area" ? Zr(t) : Ur(t), ot = _ !== void 0 ? _ : t && t.title, zt = pe !== void 0 ? pe : t && t.subtitle, dt = z !== void 0 ? z : st ? Ht ? "Locked to the current chart request and floating frame" : "Locked to the current chart request" : t && t.note, [Be, qe] = v.useState(!1), L = typeof $t == "boolean" ? $t : Be, Te = typeof Wt == "function" ? Wt : qe, [ye, Yt] = v.useState(() => (B == null ? void 0 : B.showDataLabels) ?? !1), [Ye, Ee] = v.useState(() => (B == null ? void 0 : B.colorPalette) ?? "default"), [it, Oe] = v.useState(() => (B == null ? void 0 : B.valueFormat) ?? "auto"), [mt, or] = v.useState(() => (B == null ? void 0 : B.yAxisTitle) ?? ""), [K, be] = v.useState(() => (B == null ? void 0 : B.yAxisMin) ?? ""), [ve, Qe] = v.useState(() => (B == null ? void 0 : B.yAxisMax) ?? ""), [$e, ht] = v.useState(() => (B == null ? void 0 : B.referenceLines) ?? []), [De, jt] = v.useState({ value: "", label: "", orient: "h" }), [at, Ve] = v.useState(() => (B == null ? void 0 : B.labelAngle) ?? 0), [Ne, Ot] = v.useState(() => (B == null ? void 0 : B.chartSubtitle) ?? ""), [lt, Lt] = v.useState(() => (B == null ? void 0 : B.tickCount) ?? 5), [me, kt] = v.useState(() => (B == null ? void 0 : B.markerShape) ?? "circle"), [gt, Tt] = v.useState(() => (B == null ? void 0 : B.markerSize) ?? 4), [He, wt] = v.useState(() => (B == null ? void 0 : B.showGradient) ?? !1), [_e, rt] = v.useState(() => (B == null ? void 0 : B.seriesColors) ?? {}), [ut, ir] = v.useState(() => (B == null ? void 0 : B.showAnimations) ?? !0), [je, ar] = v.useState(() => (B == null ? void 0 : B.showCalloutLabels) ?? !1), [G, Je] = v.useState(() => (B == null ? void 0 : B.showTrendline) ?? !1), [Me, Re] = v.useState(() => (B == null ? void 0 : B.trendlineMode) ?? "linear"), [Ge, lr] = v.useState(() => (B == null ? void 0 : B.trendlinePeriod) ?? 3), [bt, dr] = v.useState(() => (B == null ? void 0 : B.legendPosition) ?? "bottom"), [Bt, Gt] = v.useState(() => (B == null ? void 0 : B.labelPosition) ?? "outside"), [Ut, Kt] = v.useState(() => (B == null ? void 0 : B.decimalPlaces) ?? -1), [Et, mr] = v.useState(() => (B == null ? void 0 : B.gradientDirection) ?? "vertical"), [Rt, jr] = v.useState(() => (B == null ? void 0 : B.gradientOpacity) ?? 70), [Pe, x] = v.useState(() => (B == null ? void 0 : B.trendlineColor) ?? ""), [Dt, kr] = v.useState(() => (B == null ? void 0 : B.trendlineWidth) ?? 2), [St, ur] = v.useState(() => (B == null ? void 0 : B.seriesSort) ?? "none"), [Mt, Zt] = v.useState(() => (B == null ? void 0 : B.customPaletteColors) ?? []), [Vt, wr] = v.useState(() => (B == null ? void 0 : B.lineDashStyles) ?? {}), [o, l] = v.useState(() => (B == null ? void 0 : B.yAxisMinRight) ?? ""), [a, u] = v.useState(() => (B == null ? void 0 : B.yAxisMaxRight) ?? ""), [p, h] = v.useState("chart"), [k, f] = v.useState(!0), [M, w] = v.useState(!0), b = v.useCallback((d) => {
    const he = { series: "style", axis: "axes", legend: "labels", title: "data" }[d];
    he && (Te(!0), h(he));
  }, [Te]), H = Gr(Ye), [V, A] = v.useState(String(Y || rr)), j = v.useRef(null), R = v.useRef(null), N = v.useRef(null), [F, U] = v.useState(null), [oe, y] = v.useState(!1), { anchorRef: q, menuRef: ne, position: $, portalTarget: D } = Ln(oe, y), [ie, se] = v.useState(null), [re, I] = v.useState(348), te = Number.isFinite(Number(ft)) ? Math.max(300, Math.min(680, Math.floor(Number(ft)))) : re, ue = typeof Ft == "function" ? Ft : I, Ie = !ke, yt = ke && ie ? Math.max(180, ie - (ke && !P && bt !== "none" ? 44 : 0) - 44) : Math.max(180, Number.isFinite(Number(Y)) ? Number(Y) : rr), Qt = v.useRef(null), Nt = v.useRef(null), Sr = v.useRef(null), Br = t && t.maxHierarchyLevel || 1, xr = typeof Z == "function" && Br > 1, Er = {
    width: "32px",
    height: "32px",
    display: "inline-flex",
    alignItems: "center",
    justifyContent: "center",
    border: `1px solid ${L ? s.primary : s.border}`,
    background: L ? s.select : s.headerSubtleBg || s.hover,
    color: L ? s.primary : s.textSec,
    borderRadius: s.radiusSm || "8px",
    cursor: "pointer",
    flexShrink: 0
  }, tn = {
    ...Er,
    border: `1px solid ${st ? s.primary : s.border}`,
    background: st ? s.select : s.headerSubtleBg || s.hover,
    color: st ? s.primary : s.textSec
  }, _t = {
    border: `1px solid ${s.border}`,
    background: s.headerSubtleBg || s.hover,
    color: s.textSec,
    borderRadius: s.radiusSm || "8px",
    padding: "6px 8px",
    fontSize: "11px",
    fontWeight: 700,
    cursor: "pointer"
  }, Ce = {
    border: `1px solid ${s.border}`,
    background: s.surfaceBg || s.background || "#fff",
    color: s.text,
    borderRadius: s.radiusSm || "8px",
    padding: "6px 8px",
    fontSize: "11px",
    fontWeight: 600,
    minWidth: "68px"
  }, rn = v.useCallback((d) => {
    if (d === "trend") {
      C("line"), typeof O == "function" && O("rows"), typeof Xe == "function" && Xe("natural");
      return;
    }
    if (d === "compare") {
      C("bar"), typeof S == "function" && S("grouped"), typeof E == "function" && E("vertical");
      return;
    }
    if (d === "composition") {
      C(xr ? "sunburst" : "donut");
      return;
    }
    if (d === "flow") {
      C("waterfall");
      return;
    }
    d === "sparkline" && C("sparkline");
  }, [
    E,
    S,
    C,
    O,
    Xe,
    xr
  ]);
  v.useEffect(() => {
    !ke || !L || Te(!1);
  }, [ke, L]), v.useEffect(() => {
    if (!F) return;
    const d = setTimeout(() => U(null), 2500);
    return () => clearTimeout(d);
  }, [F]);
  const pr = v.useCallback(() => es(
    Sr.current,
    ot,
    bt,
    s
  ), [bt, ot, s]), nn = v.useCallback(async (d) => {
    y(!1);
    const J = pr();
    if (d === "svg") {
      xt.has(n) || await js(Qt.current, "pivot-chart", J);
      return;
    }
    if (d === "png") {
      xt.has(n) ? await Ms(Nt, "pivot-chart", J) : await ks(Qt.current, "pivot-chart", J);
      return;
    }
    d === "csv" && ts(t, "pivot-chart", J);
  }, [n, pr, t]), sn = v.useCallback(async () => {
    const d = pr(), J = xt.has(n) ? await Cs(Nt, d) : await ws(Qt.current, d);
    U(J ? { tone: "success", text: "Copied chart" } : { tone: "error", text: "Copy failed" });
  }, [n, pr]);
  v.useEffect(() => {
    if (!ke) {
      se(null);
      return;
    }
    const d = N.current;
    if (!d) return;
    const J = () => {
      const ge = d.clientHeight;
      ge > 0 && se(ge);
    };
    if (J(), typeof ResizeObserver > "u") return;
    const he = new ResizeObserver(J);
    return he.observe(d), () => he.disconnect();
  }, [ke]);
  const Mr = v.useRef(T);
  v.useEffect(() => {
    Mr.current = T;
  }), v.useEffect(() => {
    const d = (he) => {
      if (!j.current || typeof Mr.current != "function") return;
      const ge = j.current, Ue = Math.max(180, ge.startHeight + (he.clientY - ge.startY));
      Mr.current(Ue);
    }, J = () => {
      j.current = null;
    };
    return window.addEventListener("mousemove", d), window.addEventListener("mouseup", J), window.addEventListener("blur", J), () => {
      window.removeEventListener("mousemove", d), window.removeEventListener("mouseup", J), window.removeEventListener("blur", J);
    };
  }, []), v.useEffect(() => {
    const d = (he) => {
      if (!R.current) return;
      const ge = R.current, Ue = ge.direction === "left" ? ge.startX - he.clientX : he.clientX - ge.startX, Jt = Math.max(300, Math.min(680, ge.startWidth + Ue));
      ue(Jt);
    }, J = () => {
      R.current = null;
    };
    return window.addEventListener("mousemove", d), window.addEventListener("mouseup", J), window.addEventListener("blur", J), () => {
      window.removeEventListener("mousemove", d), window.removeEventListener("mouseup", J), window.removeEventListener("blur", J);
    };
  }, []), v.useEffect(() => {
    const d = Sr.current;
    if (!d || typeof ResizeObserver > "u") return;
    let J = d.clientWidth;
    const he = new ResizeObserver(() => {
      var Ue, Jt;
      const ge = d.clientWidth;
      if (ge !== J) {
        J = ge;
        const Dr = (Jt = (Ue = Nt.current) == null ? void 0 : Ue.getEchartsInstance) == null ? void 0 : Jt.call(Ue);
        Dr && Dr.resize();
      }
    });
    return he.observe(d), () => he.disconnect();
  }, []), v.useEffect(() => {
    A(String(yt));
  }, [yt]);
  const Cr = v.useRef(we);
  v.useEffect(() => {
    Cr.current = we;
  });
  const Rr = v.useRef(!0);
  v.useEffect(() => {
    if (Rr.current) {
      Rr.current = !1;
      return;
    }
    typeof Cr.current == "function" && Cr.current({
      showDataLabels: ye,
      colorPalette: Ye,
      valueFormat: it,
      yAxisTitle: mt,
      yAxisMin: K,
      yAxisMax: ve,
      referenceLines: $e,
      labelAngle: at,
      chartSubtitle: Ne,
      tickCount: lt,
      markerShape: me,
      markerSize: gt,
      showGradient: He,
      seriesColors: _e,
      showAnimations: ut,
      showCalloutLabels: je,
      showTrendline: G,
      trendlineMode: Me,
      trendlinePeriod: Ge,
      legendPosition: bt,
      labelPosition: Bt,
      decimalPlaces: Ut,
      gradientDirection: Et,
      gradientOpacity: Rt,
      trendlineColor: Pe,
      trendlineWidth: Dt,
      seriesSort: St,
      customPaletteColors: Mt,
      lineDashStyles: Vt,
      yAxisMinRight: o,
      yAxisMaxRight: a
    });
  }, [
    ye,
    Ye,
    it,
    mt,
    K,
    ve,
    $e,
    at,
    Ne,
    lt,
    me,
    gt,
    He,
    _e,
    ut,
    je,
    G,
    Me,
    Ge,
    bt,
    Bt,
    Ut,
    Et,
    Rt,
    Pe,
    Dt,
    St,
    Mt,
    Vt,
    o,
    a
  ]);
  const Ar = v.useMemo(() => {
    if (!t || !Array.isArray(t.series)) return null;
    let d = 1 / 0, J = -1 / 0;
    return t.series.forEach(
      /** @param {any} [ser] @returns {any} */
      (he) => {
        (he.values || []).forEach(
          /** @param {any} [v] @returns {any} */
          (ge) => {
            typeof ge == "number" && Number.isFinite(ge) && (d = Math.min(d, ge), J = Math.max(J, ge));
          }
        );
      }
    ), Number.isFinite(d) && d !== J ? { min: d, max: J } : null;
  }, [t]);
  return /* @__PURE__ */ e.jsxs(
    "div",
    {
      ref: N,
      style: {
        display: "flex",
        flexDirection: "column",
        gap: Ie ? "14px" : "10px",
        flex: "1 1 auto",
        minHeight: 0,
        overflow: "hidden"
      },
      children: [
        Ie || ke ? /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", alignItems: "flex-start", justifyContent: "space-between", gap: "12px" }, children: [
          /* @__PURE__ */ e.jsx(
            hs,
            {
              title: ke ? ot : null,
              subtitle: zt,
              note: dt,
              theme: s
            }
          ),
          /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", alignItems: "center", gap: "6px", flexWrap: "wrap", justifyContent: "flex-end" }, children: [
            /* @__PURE__ */ e.jsxs("div", { style: { position: "relative" }, children: [
              /* @__PURE__ */ e.jsx(
                "button",
                {
                  type: "button",
                  ref: q,
                  onClick: () => y(
                    /** @param {any} [isOpen] @returns {any} */
                    (d) => !d
                  ),
                  onKeyDown: (d) => {
                    (d.key === "ArrowDown" || d.key === "ArrowUp") && (d.preventDefault(), y(!0));
                  },
                  style: _t,
                  title: "Export chart",
                  "aria-haspopup": "menu",
                  "aria-expanded": oe,
                  children: /* @__PURE__ */ e.jsxs("span", { style: { display: "inline-flex", alignItems: "center", gap: "5px" }, children: [
                    "Export ",
                    /* @__PURE__ */ e.jsx(nt.ChevronDown, {})
                  ] })
                }
              ),
              oe && D ? hn.createPortal(
                /* @__PURE__ */ e.jsx(
                  "div",
                  {
                    ref: ne,
                    "data-pivot-workspace-root": "true",
                    className: "sp-menu-surface",
                    role: "menu",
                    "aria-label": "Chart export formats",
                    style: {
                      position: "fixed",
                      ...$,
                      visibility: $ ? "visible" : "hidden",
                      zIndex: 10060,
                      width: "190px",
                      boxSizing: "border-box",
                      overflowY: "auto",
                      fontFamily: "inherit",
                      padding: "6px",
                      border: `1px solid ${s.border}`,
                      borderRadius: s.radiusSm || "8px",
                      background: s.surfaceBg || s.background || "#fff",
                      boxShadow: s.shadowMd || "0 12px 28px rgba(15,23,42,0.18)"
                    },
                    children: [
                      { format: "svg", label: "SVG image", hint: "Title + legend included", disabled: xt.has(n) },
                      { format: "png", label: "PNG image", hint: "Title + legend included", disabled: !1 },
                      { format: "csv", label: "CSV data", hint: "Title + legend metadata", disabled: !1 }
                    ].map((d) => /* @__PURE__ */ e.jsxs(
                      "button",
                      {
                        type: "button",
                        role: "menuitem",
                        disabled: d.disabled,
                        onClick: () => {
                          var J;
                          (J = q.current) == null || J.focus(), nn(d.format);
                        },
                        title: d.disabled ? "SVG export is unavailable for this chart type" : void 0,
                        style: {
                          width: "100%",
                          display: "flex",
                          flexDirection: "column",
                          alignItems: "flex-start",
                          gap: "2px",
                          border: "none",
                          borderRadius: s.radiusSm || "7px",
                          background: "transparent",
                          color: d.disabled ? s.textSec : s.text,
                          opacity: d.disabled ? 0.45 : 1,
                          padding: "8px 9px",
                          cursor: d.disabled ? "not-allowed" : "pointer",
                          textAlign: "left"
                        },
                        onMouseEnter: (J) => {
                          d.disabled || (J.currentTarget.style.background = s.hover);
                        },
                        onMouseLeave: (J) => {
                          J.currentTarget.style.background = "transparent";
                        },
                        children: [
                          /* @__PURE__ */ e.jsx("span", { style: { fontSize: "11px", fontWeight: 800 }, children: d.label }),
                          /* @__PURE__ */ e.jsx("span", { style: { fontSize: "10px", color: s.textSec }, children: d.hint })
                        ]
                      },
                      d.format
                    ))
                  }
                ),
                D
              ) : null
            ] }),
            /* @__PURE__ */ e.jsx(
              "button",
              {
                type: "button",
                onClick: sn,
                style: _t,
                title: "Copy chart with title and legend",
                children: "Copy"
              }
            ),
            F ? /* @__PURE__ */ e.jsx(
              "span",
              {
                role: "status",
                style: {
                  fontSize: "10px",
                  fontWeight: 800,
                  color: F.tone === "success" ? s.primary || "#047857" : "#B91C1C",
                  border: `1px solid ${F.tone === "success" ? `${s.primary || "#047857"}55` : "#FCA5A5"}`,
                  borderRadius: "999px",
                  padding: "3px 7px",
                  background: F.tone === "success" ? `${s.primary || "#047857"}10` : "#FEF2F2"
                },
                children: F.text
              }
            ) : null,
            typeof Xt == "function" ? /* @__PURE__ */ e.jsxs(
              "button",
              {
                type: "button",
                onClick: Xt,
                style: { ...tn, width: "auto", padding: "0 10px", gap: "6px", fontSize: "11px", fontWeight: 800 },
                title: st ? "Data is fixed to the saved selection. Click to resume live pivot updates." : "Keep this chart fixed to the current data selection while the pivot changes.",
                "aria-label": st ? "Unlock chart data and resume live updates" : "Lock chart to the current data selection",
                "aria-pressed": st,
                children: [
                  /* @__PURE__ */ e.jsx(nt.Lock, {}),
                  /* @__PURE__ */ e.jsx("span", { children: st ? "Data locked" : "Lock data" })
                ]
              }
            ) : null,
            Ie ? /* @__PURE__ */ e.jsx(
              "button",
              {
                type: "button",
                onMouseDown: (d) => d.stopPropagation(),
                onClick: (d) => {
                  d.stopPropagation(), Te((J) => !J);
                },
                "data-chart-settings-toggle": "true",
                style: Er,
                title: L ? "Hide chart settings" : "Show chart settings",
                "aria-label": L ? "Hide chart settings" : "Show chart settings",
                children: /* @__PURE__ */ e.jsx(nt.Settings, {})
              }
            ) : null
          ] })
        ] }) : null,
        /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", minHeight: 0, gap: 0, overflow: "hidden", flex: "1 1 auto" }, children: [
          /* @__PURE__ */ e.jsxs(
            "div",
            {
              ref: Sr,
              "data-chart-surface-main": "true",
              "data-chart-surface-scroll": "true",
              style: {
                display: "flex",
                flexDirection: "column",
                minHeight: 0,
                minWidth: 0,
                flex: "1 1 auto",
                overflowY: "auto",
                overflowX: "hidden",
                overscrollBehavior: "contain",
                paddingRight: L ? "4px" : "0"
              },
              children: [
                t ? (!Array.isArray(t.series) || t.series.length === 0) && n !== "icicle" && n !== "sunburst" && n !== "sankey" ? /* @__PURE__ */ e.jsx(Se, { message: t.emptyMessage || "No chart data available.", theme: s, chartHeight: yt }) : /* @__PURE__ */ e.jsx(cs, { model: t, chartType: n, barLayout: g, axisMode: m, theme: s, chartHeight: yt, showLegend: !P, showDataLabels: ye, onCategoryActivate: nr, svgRef: Qt, echartsRef: Nt, colorPalette: Ye, valueFormat: it, yAxisTitle: mt, yAxisMin: K, yAxisMax: ve, referenceLines: $e, onReferenceLinesChange: ht, labelAngle: at, chartTitle: ke ? "" : ot, onTitleChange: X, subtitle: Ne, tickCount: lt, markerShape: me, markerSize: gt, showGradient: He, seriesColors: _e, showAnimations: ut, showCalloutLabels: je, showTrendline: G, trendlineMode: Me, trendlinePeriod: Ge, legendPosition: bt, labelPosition: Bt, decimalPlaces: Ut, gradientDirection: Et, gradientOpacity: Rt, trendlineColor: Pe, trendlineWidth: Dt, seriesSort: St, lineDashStyles: Vt, yAxisMinRight: o, yAxisMaxRight: a, customPaletteColors: Mt, onElementSelect: b }) : /* @__PURE__ */ e.jsx(Se, { message: "No chart data available.", theme: s, chartHeight: yt }),
                Ne ? /* @__PURE__ */ e.jsx("div", { style: { textAlign: "center", fontSize: "11px", color: s.textSec, padding: "4px 8px 0", fontStyle: "italic" }, children: Ne }) : null,
                !ke && typeof T == "function" ? /* @__PURE__ */ e.jsx(
                  "div",
                  {
                    onMouseDown: (d) => {
                      d.preventDefault(), j.current = {
                        startY: d.clientY,
                        startHeight: yt
                      };
                    },
                    role: "separator",
                    "aria-orientation": "horizontal",
                    "aria-label": "Resize chart height",
                    title: "Drag to resize the chart height",
                    style: {
                      height: "12px",
                      cursor: "ns-resize",
                      display: "flex",
                      alignItems: "center",
                      justifyContent: "center",
                      marginTop: "2px"
                    },
                    children: /* @__PURE__ */ e.jsx("div", { style: { width: "40px", height: "4px", borderRadius: "999px", background: s.border, opacity: 0.95 } })
                  }
                ) : null
              ]
            }
          ),
          Ie && L ? /* @__PURE__ */ e.jsxs(e.Fragment, { children: [
            /* @__PURE__ */ e.jsx(
              "div",
              {
                "data-chart-settings-resizer": "true",
                onMouseDown: (d) => {
                  d.preventDefault(), R.current = {
                    startX: d.clientX,
                    startWidth: te,
                    direction: "left"
                  };
                },
                style: {
                  width: "8px",
                  cursor: "col-resize",
                  background: "transparent",
                  position: "relative",
                  flexShrink: 0
                },
                title: "Resize chart settings",
                children: /* @__PURE__ */ e.jsx("div", { style: {
                  position: "absolute",
                  top: "50%",
                  left: "50%",
                  transform: "translate(-50%, -50%)",
                  width: "3px",
                  height: "78px",
                  borderRadius: "999px",
                  background: s.border,
                  opacity: 0.92
                } })
              }
            ),
            /* @__PURE__ */ e.jsxs(
              "aside",
              {
                "data-chart-settings-pane": "true",
                style: {
                  width: `${te}px`,
                  minWidth: "300px",
                  maxWidth: "680px",
                  flexShrink: 0,
                  minHeight: 0,
                  overflow: "hidden",
                  borderLeft: `1px solid ${s.border}`,
                  background: s.sidebarBg || s.surfaceBg || s.background,
                  display: "flex",
                  flexDirection: "column"
                },
                children: [
                  /* @__PURE__ */ e.jsxs("div", { style: {
                    display: "flex",
                    alignItems: "stretch",
                    borderBottom: `1px solid ${s.border}`,
                    background: s.sidebarBg || s.surfaceBg || s.background,
                    flexShrink: 0
                  }, children: [
                    [
                      { id: "chart", label: "Chart" },
                      { id: "data", label: "Data" },
                      { id: "axes", label: "Axes" },
                      { id: "style", label: "Style" },
                      { id: "labels", label: "Labels" }
                    ].map((d) => /* @__PURE__ */ e.jsx(
                      "button",
                      {
                        type: "button",
                        "data-chart-settings-tab": d.id,
                        onClick: () => h(d.id),
                        style: {
                          flex: 1,
                          padding: "9px 4px 7px",
                          fontSize: "11px",
                          fontWeight: p === d.id ? 800 : 600,
                          color: p === d.id ? s.primary : s.textSec,
                          background: "none",
                          border: "none",
                          borderBottom: `2px solid ${p === d.id ? s.primary : "transparent"}`,
                          cursor: "pointer",
                          letterSpacing: "0.03em"
                        },
                        children: d.label
                      },
                      d.id
                    )),
                    /* @__PURE__ */ e.jsx(
                      "button",
                      {
                        type: "button",
                        onClick: () => Te(!1),
                        style: {
                          padding: "9px 12px",
                          background: "none",
                          border: "none",
                          borderBottom: "2px solid transparent",
                          color: s.textSec,
                          cursor: "pointer",
                          fontSize: "14px",
                          lineHeight: 1
                        },
                        title: "Close settings",
                        children: /* @__PURE__ */ e.jsx("span", { style: { display: "inline-flex", alignItems: "center" }, children: /* @__PURE__ */ e.jsx(nt.Close, {}) })
                      }
                    )
                  ] }),
                  /* @__PURE__ */ e.jsxs(
                    "div",
                    {
                      "data-chart-settings-scroll": "true",
                      style: {
                        overflowY: "auto",
                        overflowX: "hidden",
                        overscrollBehavior: "contain",
                        padding: "12px",
                        display: "flex",
                        flexDirection: "column",
                        gap: "8px",
                        flex: 1,
                        minHeight: 0,
                        background: s.sidebarBg || s.surfaceBg || s.background
                      },
                      children: [
                        p === "chart" && /* @__PURE__ */ e.jsxs(e.Fragment, { children: [
                          /* @__PURE__ */ e.jsxs("button", { type: "button", onClick: () => f(
                            /** @param {any} [o] @returns {any} */
                            (d) => !d
                          ), style: { display: "flex", alignItems: "center", justifyContent: "space-between", width: "100%", background: "none", border: "none", borderBottom: `1px solid ${s.border}`, padding: "4px 0", cursor: "pointer", marginBottom: k ? "6px" : 0 }, children: [
                            /* @__PURE__ */ e.jsx("span", { style: { fontSize: "10px", fontWeight: 800, letterSpacing: "0.08em", textTransform: "uppercase", color: s.textSec }, children: "Chart Type" }),
                            /* @__PURE__ */ e.jsx("span", { style: { display: "inline-flex", alignItems: "center", color: s.textSec, transform: k ? "scale(0.85) rotate(0deg)" : "scale(0.85) rotate(-90deg)", transition: "transform 0.15s" }, children: /* @__PURE__ */ e.jsx(nt.ChevronDown, {}) })
                          ] }),
                          k && /* @__PURE__ */ e.jsx(Zn, { chartType: n, onChange: C, theme: s, includeHierarchyCharts: sr }),
                          /* @__PURE__ */ e.jsxs("button", { type: "button", onClick: () => w(
                            /** @param {any} [o] @returns {any} */
                            (d) => !d
                          ), style: { display: "flex", alignItems: "center", justifyContent: "space-between", width: "100%", background: "none", border: "none", borderBottom: `1px solid ${s.border}`, padding: "4px 0", cursor: "pointer", marginTop: "8px", marginBottom: M ? "6px" : 0 }, children: [
                            /* @__PURE__ */ e.jsx("span", { style: { fontSize: "10px", fontWeight: 800, letterSpacing: "0.08em", textTransform: "uppercase", color: s.textSec }, children: "Parameters" }),
                            /* @__PURE__ */ e.jsx("span", { style: { display: "inline-flex", alignItems: "center", color: s.textSec, transform: M ? "scale(0.85) rotate(0deg)" : "scale(0.85) rotate(-90deg)", transition: "transform 0.15s" }, children: /* @__PURE__ */ e.jsx(nt.ChevronDown, {}) })
                          ] }),
                          M && /* @__PURE__ */ e.jsxs(e.Fragment, { children: [
                            n !== "heatmap" && n !== "icicle" && n !== "sunburst" && n !== "sankey" && n !== "pie" && n !== "donut" && n !== "scatter" && n !== "waterfall" && !xt.has(n) && !le ? /* @__PURE__ */ e.jsx(ce, { label: "Source", theme: s, children: /* @__PURE__ */ e.jsx(us, { orientation: W, onChange: O, theme: s }) }) : null,
                            n === "bar" ? /* @__PURE__ */ e.jsx(ce, { label: "Direction", theme: s, children: /* @__PURE__ */ e.jsx(xs, { axisMode: m, onChange: E, theme: s }) }) : null,
                            (n === "bar" || n === "area") && !le && /* @__PURE__ */ e.jsx(ce, { label: "Layout", theme: s, children: /* @__PURE__ */ e.jsx(ds, { chartType: n, barLayout: g, onChange: S, canStack: Ke, theme: s }) }),
                            xr ? /* @__PURE__ */ e.jsx(ce, { label: "Level", theme: s, children: /* @__PURE__ */ e.jsx(ps, { level: Q, onChange: Z, maxLevel: Br, theme: s }) }) : null,
                            le ? /* @__PURE__ */ e.jsxs(e.Fragment, { children: [
                              /* @__PURE__ */ e.jsx("div", { style: { fontSize: "10px", fontWeight: 800, letterSpacing: "0.08em", textTransform: "uppercase", color: s.textSec, paddingBottom: "4px", borderBottom: `1px solid ${s.border}`, marginTop: "4px" }, children: "Layers" }),
                              /* @__PURE__ */ e.jsx(bs, { layers: c, onChange: i, availableColumns: r, theme: s })
                            ] }) : null,
                            !(n !== "heatmap" && n !== "icicle" && n !== "sunburst" && n !== "sankey" && n !== "pie" && n !== "donut" && n !== "scatter" && n !== "waterfall" && !xt.has(n) && !le) && n !== "bar" && !((n === "bar" || n === "area") && !le) && !xr && !le ? /* @__PURE__ */ e.jsx("div", { style: { fontSize: "11px", color: s.textSec, padding: "4px 0" }, children: "No parameters for this chart type." }) : null
                          ] })
                        ] }),
                        p === "data" && /* @__PURE__ */ e.jsxs(e.Fragment, { children: [
                          /* @__PURE__ */ e.jsx("div", { style: { fontSize: "10px", fontWeight: 800, letterSpacing: "0.08em", textTransform: "uppercase", color: s.textSec, paddingBottom: "4px", borderBottom: `1px solid ${s.border}`, marginTop: "4px" }, children: "General" }),
                          typeof X == "function" ? /* @__PURE__ */ e.jsx(ce, { label: "Title", theme: s, controlMinWidth: "100%", children: /* @__PURE__ */ e.jsx("input", { type: "text", value: ot || "", onChange: (d) => X(d.target.value), placeholder: "Chart title", style: { ...Ce, width: "100%" } }) }) : null,
                          /* @__PURE__ */ e.jsx(ce, { label: "Subtitle", theme: s, controlMinWidth: "100%", children: /* @__PURE__ */ e.jsx("input", { type: "text", value: Ne, onChange: (d) => Ot(d.target.value), placeholder: "Chart subtitle", style: { ...Ce, width: "100%" } }) }),
                          typeof T == "function" ? /* @__PURE__ */ e.jsx(ce, { label: "Height", theme: s, controlMinWidth: "96px", children: /* @__PURE__ */ e.jsx("input", { type: "number", min: "180", step: "20", value: V, onChange: (d) => A(d.target.value), onBlur: () => {
                            typeof T == "function" && T(V);
                          }, onKeyDown: (d) => {
                            d.key === "Enter" && typeof T == "function" && T(V);
                          }, style: Ce }) }) : null,
                          /* @__PURE__ */ e.jsx("div", { style: { fontSize: "10px", fontWeight: 800, letterSpacing: "0.08em", textTransform: "uppercase", color: s.textSec, paddingBottom: "4px", borderBottom: `1px solid ${s.border}`, marginTop: "4px" }, children: "Data & Actions" }),
                          typeof Le == "function" && t && Array.isArray(t.availableMeasures) && t.availableMeasures.length > 1 ? /* @__PURE__ */ e.jsx(ce, { label: "Measures", theme: s, controlMinWidth: "100%", children: /* @__PURE__ */ e.jsx(
                            fs,
                            {
                              available: t.availableMeasures,
                              active: Array.isArray(t.activeMeasures) ? t.activeMeasures : t.availableMeasures,
                              onChange: Le,
                              theme: s
                            }
                          ) }) : null,
                          /* @__PURE__ */ e.jsx(ce, { label: "Limits", theme: s, controlMinWidth: "100%", children: /* @__PURE__ */ e.jsx(gs, { rowLimit: de, onRowLimitChange: ee, columnLimit: ae, onColumnLimitChange: Fe, theme: s }) }),
                          typeof Xe == "function" ? /* @__PURE__ */ e.jsx(ce, { label: "Sort", theme: s, controlMinWidth: "100%", children: /* @__PURE__ */ e.jsx(ys, { sortMode: fe, onChange: Xe, theme: s }) }) : null,
                          typeof Xe == "function" ? /* @__PURE__ */ e.jsx(ce, { label: "Series Sort", theme: s, controlMinWidth: "100%", children: /* @__PURE__ */ e.jsx("div", { style: { display: "flex", gap: "5px", flexWrap: "wrap" }, children: Dn.map((d) => /* @__PURE__ */ e.jsx("button", { type: "button", onClick: () => ur(d.value), style: { border: `1px solid ${St === d.value ? s.primary : s.border}`, background: St === d.value ? s.select : s.headerSubtleBg || s.hover, color: St === d.value ? s.primary : s.text, borderRadius: s.radiusSm || "8px", padding: "5px 8px", fontSize: "11px", fontWeight: 700, cursor: "pointer" }, children: d.label }, d.value)) }) }) : null,
                          typeof Ze == "function" ? /* @__PURE__ */ e.jsx(ce, { label: "Click", theme: s, children: /* @__PURE__ */ e.jsx(vs, { interactionMode: tt, onChange: Ze, theme: s }) }) : null,
                          We && typeof ct == "function" ? /* @__PURE__ */ e.jsx(ce, { label: "Scope", theme: s, children: /* @__PURE__ */ e.jsx(ms, { scope: It, onChange: ct, theme: s }) }) : null,
                          /* @__PURE__ */ e.jsx("div", { style: { fontSize: "10px", fontWeight: 800, letterSpacing: "0.08em", textTransform: "uppercase", color: s.textSec, paddingBottom: "4px", borderBottom: `1px solid ${s.border}`, marginTop: "4px" }, children: "Presets" }),
                          /* @__PURE__ */ e.jsx("div", { style: { display: "grid", gridTemplateColumns: "repeat(2, minmax(0, 1fr))", gap: "6px" }, children: [
                            { key: "trend", label: "Trend" },
                            { key: "compare", label: "Compare" },
                            { key: "composition", label: "Composition" },
                            { key: "flow", label: "Flow" },
                            { key: "sparkline", label: "Sparkline" }
                          ].map((d) => /* @__PURE__ */ e.jsx("button", { type: "button", "data-chart-preset": d.key, onClick: () => rn(d.key), style: { ..._t, textAlign: "left" }, children: d.label }, d.key)) })
                        ] }),
                        p === "axes" && /* @__PURE__ */ e.jsxs(e.Fragment, { children: [
                          n !== "heatmap" && n !== "icicle" && n !== "sunburst" && n !== "sankey" && n !== "pie" && n !== "donut" && n !== "sparkline" ? /* @__PURE__ */ e.jsx(ce, { label: "Y-Axis Title", theme: s, controlMinWidth: "100%", children: /* @__PURE__ */ e.jsx("input", { type: "text", value: mt, onChange: (d) => or(d.target.value), placeholder: "Y-axis title", style: { ...Ce, width: "100%" } }) }) : null,
                          n !== "heatmap" && n !== "icicle" && n !== "sunburst" && n !== "sankey" && n !== "pie" && n !== "donut" && n !== "sparkline" && !xt.has(n) ? /* @__PURE__ */ e.jsxs(e.Fragment, { children: [
                            /* @__PURE__ */ e.jsx(ce, { label: "Y Range", theme: s, controlMinWidth: "100%", children: /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", gap: "6px" }, children: [
                              /* @__PURE__ */ e.jsx("input", { type: "number", value: K, onChange: (d) => be(d.target.value), placeholder: "Min", style: { ...Ce, width: "50%" } }),
                              /* @__PURE__ */ e.jsx("input", { type: "number", value: ve, onChange: (d) => Qe(d.target.value), placeholder: "Max", style: { ...Ce, width: "50%" } })
                            ] }) }),
                            /* @__PURE__ */ e.jsx(ce, { label: "Y Ticks", theme: s, controlMinWidth: "80px", children: /* @__PURE__ */ e.jsx("input", { type: "number", min: "2", max: "20", value: lt, onChange: (d) => Lt(Math.max(2, Math.min(20, Number(d.target.value) || 5))), style: { ...Ce, width: "80px" } }) }),
                            /* @__PURE__ */ e.jsx(ce, { label: "X Angle", theme: s, controlMinWidth: "100%", children: /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", gap: "4px", alignItems: "center", flexWrap: "wrap" }, children: [
                              /* @__PURE__ */ e.jsx("input", { type: "number", min: "0", max: "90", value: at, onChange: (d) => Ve(Math.max(0, Math.min(90, Number(d.target.value) || 0))), style: { ...Ce, width: "58px" }, title: "X-axis label angle (0–90°)" }),
                              /* @__PURE__ */ e.jsx("span", { style: { fontSize: "11px", color: s.textSec }, children: "°" }),
                              [0, 30, 45, 90].map((d) => /* @__PURE__ */ e.jsxs("button", { type: "button", onClick: () => Ve(d), style: { ...Ce, padding: "4px 6px", background: at === d ? s.select : s.headerSubtleBg || s.hover, color: at === d ? s.primary : s.text, border: `1px solid ${at === d ? s.primary : s.border}` }, children: [
                                d,
                                "°"
                              ] }, d))
                            ] }) })
                          ] }) : null,
                          le ? /* @__PURE__ */ e.jsx(ce, { label: "Right Axis Range", theme: s, controlMinWidth: "100%", children: /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", gap: "6px" }, children: [
                            /* @__PURE__ */ e.jsx("input", { type: "number", value: o, onChange: (d) => l(d.target.value), placeholder: "Min", style: { ...Ce, width: "50%" } }),
                            /* @__PURE__ */ e.jsx("input", { type: "number", value: a, onChange: (d) => u(d.target.value), placeholder: "Max", style: { ...Ce, width: "50%" } })
                          ] }) }) : null,
                          n !== "heatmap" && n !== "icicle" && n !== "sunburst" && n !== "sankey" && n !== "pie" && n !== "donut" && !xt.has(n) ? /* @__PURE__ */ e.jsxs(e.Fragment, { children: [
                            /* @__PURE__ */ e.jsx("div", { style: { fontSize: "10px", fontWeight: 800, letterSpacing: "0.08em", textTransform: "uppercase", color: s.textSec, paddingBottom: "4px", borderBottom: `1px solid ${s.border}`, marginTop: "4px" }, children: "Reference Lines" }),
                            /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", flexDirection: "column", gap: "6px" }, children: [
                              $e.map(
                                /** @param {any} [line] @param {any} [lineIdx] @returns {any} */
                                (d, J) => /* @__PURE__ */ e.jsx(qn, { line: d, onUpdate: (
                                  /** @param {any} [updated] @returns {any} */
                                  ((he) => ht(
                                    /** @param {any} [prev] @returns {any} */
                                    (ge) => ge.map(
                                      /** @param {any} [l] @param {any} [j] @returns {any} */
                                      (Ue, Jt) => Jt === J ? he : Ue
                                    )
                                  ))
                                ), onRemove: () => ht(
                                  /** @param {any} [prev] @returns {any} */
                                  (he) => he.filter(
                                    /** @param {any} [_] @param {any} [j] @returns {any} */
                                    (ge, Ue) => Ue !== J
                                  )
                                ), exportButtonStyle: _t, compactInputStyle: Ce, theme: s }, d.id)
                              ),
                              /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", gap: "4px", alignItems: "center" }, children: [
                                /* @__PURE__ */ e.jsx("button", { type: "button", onClick: () => jt(
                                  /** @param {any} [d] @returns {any} */
                                  (d) => ({ ...d, orient: d.orient === "v" ? "h" : "v" })
                                ), style: { ..._t, padding: "4px 7px", flexShrink: 0, fontWeight: 800, color: De.orient === "v" ? s.primary : s.textSec }, children: De.orient === "v" ? "|" : "—" }),
                                /* @__PURE__ */ e.jsx("input", { type: "number", value: De.value, onChange: (d) => jt(
                                  /** @param {any} [d] @returns {any} */
                                  (J) => ({ ...J, value: d.target.value })
                                ), placeholder: De.orient === "v" ? "Cat index" : "Value", style: { ...Ce, width: "60px", flexShrink: 0 } }),
                                /* @__PURE__ */ e.jsx("input", { type: "text", value: De.label, onChange: (d) => jt(
                                  /** @param {any} [d] @returns {any} */
                                  (J) => ({ ...J, label: d.target.value })
                                ), placeholder: "Label", style: { ...Ce, flex: 1, minWidth: 0 } }),
                                /* @__PURE__ */ e.jsx("button", { type: "button", onClick: () => {
                                  De.value !== "" && (ht(
                                    /** @param {any} [prev] @returns {any} */
                                    (d) => [...d, { id: Date.now(), value: De.value, label: De.label, orient: De.orient, color: "", dash: "dashed" }]
                                  ), jt({ value: "", label: "", orient: De.orient }));
                                }, style: { ..._t, padding: "4px 10px", flexShrink: 0 }, children: "+" })
                              ] }),
                              Ar ? /* @__PURE__ */ e.jsxs("div", { style: { fontSize: "10px", color: s.textSec }, children: [
                                "Data range: ",
                                At(Ar.min, it),
                                " — ",
                                At(Ar.max, it)
                              ] }) : null
                            ] })
                          ] }) : null
                        ] }),
                        p === "style" && /* @__PURE__ */ e.jsxs(e.Fragment, { children: [
                          /* @__PURE__ */ e.jsx("div", { style: { fontSize: "10px", fontWeight: 800, letterSpacing: "0.08em", textTransform: "uppercase", color: s.textSec, paddingBottom: "4px", borderBottom: `1px solid ${s.border}` }, children: "Colors" }),
                          /* @__PURE__ */ e.jsx("div", { style: { display: "flex", flexWrap: "wrap", gap: "6px" }, children: [...gn, ...Mt.length >= 2 ? ["custom"] : []].map((d) => {
                            const J = Ye === d, he = d === "custom" ? Mt : bn[d];
                            return /* @__PURE__ */ e.jsxs(
                              "button",
                              {
                                type: "button",
                                onClick: () => Ee(d),
                                title: d.charAt(0).toUpperCase() + d.slice(1),
                                style: { display: "flex", alignItems: "center", gap: "3px", padding: "3px 6px", border: `1.5px solid ${J ? s.primary : s.border}`, background: J ? s.select : s.headerSubtleBg || s.hover, borderRadius: s.radiusSm || "8px", cursor: "pointer" },
                                children: [
                                  (he || []).slice(0, 4).map(
                                    /** @param {any} [hex] @param {any} [i] @returns {any} */
                                    (ge, Ue) => /* @__PURE__ */ e.jsx("span", { style: { width: "8px", height: "8px", borderRadius: "50%", background: ge, flexShrink: 0 } }, Ue)
                                  ),
                                  /* @__PURE__ */ e.jsx("span", { style: { fontSize: "9px", fontWeight: J ? 700 : 600, color: J ? s.primary : s.textSec, marginLeft: "1px", textTransform: "capitalize" }, children: d === "a11y" ? "A11y" : d })
                                ]
                              },
                              d
                            );
                          }) }),
                          Array.isArray(t && t.series) && t.series.length > 0 ? /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", flexDirection: "column", gap: "4px" }, children: [
                            /* @__PURE__ */ e.jsx("div", { style: { fontSize: "10px", fontWeight: 700, color: s.textSec, textTransform: "uppercase", letterSpacing: "0.05em", marginBottom: "2px" }, children: "Override per series" }),
                            t.series.slice(0, 20).map(
                              /** @param {any} [ser] @param {any} [si] @returns {any} */
                              (d, J) => /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", alignItems: "center", gap: "5px" }, children: [
                                /* @__PURE__ */ e.jsx("div", { style: { display: "flex", gap: "2px", flexShrink: 0 }, children: H.slice(0, 6).map(
                                  /** @param {any} [hex] @param {any} [pi] @returns {any} */
                                  (he, ge) => /* @__PURE__ */ e.jsx("button", { type: "button", onClick: () => rt(
                                    /** @param {any} [prev] @returns {any} */
                                    (Ue) => ({ ...Ue, [d.name]: he })
                                  ), style: { width: "14px", height: "14px", borderRadius: "50%", background: he, border: `2px solid ${(_e[d.name] || Ae(J, s, H)) === he ? s.text : "transparent"}`, cursor: "pointer", padding: 0, flexShrink: 0 }, title: he }, ge)
                                ) }),
                                /* @__PURE__ */ e.jsx("input", { type: "color", value: _e[d.name] || Ae(J, s, H), onChange: (he) => rt(
                                  /** @param {any} [prev] @returns {any} */
                                  (ge) => ({ ...ge, [d.name]: he.target.value })
                                ), style: { width: "24px", height: "24px", padding: 0, border: `1px solid ${s.border}`, borderRadius: "4px", cursor: "pointer", background: "none", flexShrink: 0 }, title: `Custom color for ${d.name}` }),
                                /* @__PURE__ */ e.jsx("span", { style: { fontSize: "11px", color: s.text, flex: 1, overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }, children: d.name || `Series ${J + 1}` }),
                                _e[d.name] ? /* @__PURE__ */ e.jsx("button", { type: "button", onClick: () => rt(
                                  /** @param {any} [prev] @returns {any} */
                                  (he) => {
                                    const ge = { ...he };
                                    return delete ge[d.name], ge;
                                  }
                                ), style: { border: "none", background: "none", color: s.textSec, cursor: "pointer", fontSize: "10px", padding: "0 2px" }, title: "Reset to palette", children: "↺" }) : null
                              ] }, d.name || J)
                            ),
                            t.series.length > 20 ? /* @__PURE__ */ e.jsx("div", { style: { fontSize: "10px", color: s.textSec }, children: `…${t.series.length - 20} more` }) : null
                          ] }) : null,
                          /* @__PURE__ */ e.jsxs("div", { style: { borderTop: `1px solid ${s.border}`, paddingTop: "8px" }, children: [
                            /* @__PURE__ */ e.jsx("div", { style: { fontSize: "10px", fontWeight: 700, color: s.textSec, textTransform: "uppercase", letterSpacing: "0.05em", marginBottom: "6px" }, children: "Custom Palette" }),
                            /* @__PURE__ */ e.jsx(In, { customColors: Mt, onChange: Zt, theme: s, compactInputStyle: Ce }),
                            Mt.length >= 2 ? /* @__PURE__ */ e.jsx("button", { type: "button", onClick: () => Ee("custom"), style: { ..._t, marginTop: "6px", background: Ye === "custom" ? s.select : void 0, color: Ye === "custom" ? s.primary : void 0, border: `1px solid ${Ye === "custom" ? s.primary : s.border}` }, children: Ye === "custom" ? "Custom active" : "Use custom palette" }) : null
                          ] }),
                          /* @__PURE__ */ e.jsx("div", { style: { fontSize: "10px", fontWeight: 800, letterSpacing: "0.08em", textTransform: "uppercase", color: s.textSec, paddingBottom: "4px", borderBottom: `1px solid ${s.border}`, marginTop: "4px" }, children: "Effects" }),
                          /* @__PURE__ */ e.jsx(ce, { label: "Animate", theme: s, children: /* @__PURE__ */ e.jsx("button", { type: "button", onClick: () => ir(
                            /** @param {any} [v] @returns {any} */
                            (d) => !d
                          ), style: { border: `1px solid ${ut ? s.primary : s.border}`, background: ut ? s.select : s.headerSubtleBg || s.hover, color: ut ? s.primary : s.text, borderRadius: s.radiusSm || "8px", padding: "6px 8px", fontSize: "11px", fontWeight: 700, cursor: "pointer" }, children: ut ? "On" : "Off" }) }),
                          n !== "heatmap" && n !== "icicle" && n !== "sunburst" && n !== "sankey" && n !== "pie" && n !== "donut" && n !== "sparkline" && !xt.has(n) ? /* @__PURE__ */ e.jsxs(e.Fragment, { children: [
                            /* @__PURE__ */ e.jsx(ce, { label: "Gradient", theme: s, children: /* @__PURE__ */ e.jsx("button", { type: "button", onClick: () => wt(
                              /** @param {any} [v] @returns {any} */
                              (d) => !d
                            ), style: { border: `1px solid ${He ? s.primary : s.border}`, background: He ? s.select : s.headerSubtleBg || s.hover, color: He ? s.primary : s.text, borderRadius: s.radiusSm || "8px", padding: "6px 8px", fontSize: "11px", fontWeight: 700, cursor: "pointer" }, children: He ? "On" : "Off" }) }),
                            He ? /* @__PURE__ */ e.jsxs(e.Fragment, { children: [
                              /* @__PURE__ */ e.jsx(ce, { label: "Grad Dir", theme: s, controlMinWidth: "100%", children: /* @__PURE__ */ e.jsx("div", { style: { display: "flex", gap: "5px" }, children: Wr.map((d) => /* @__PURE__ */ e.jsx("button", { type: "button", onClick: () => mr(d.value), style: { border: `1px solid ${Et === d.value ? s.primary : s.border}`, background: Et === d.value ? s.select : s.headerSubtleBg || s.hover, color: Et === d.value ? s.primary : s.text, borderRadius: s.radiusSm || "8px", padding: "5px 8px", fontSize: "11px", fontWeight: 700, cursor: "pointer" }, children: d.label }, d.value)) }) }),
                              /* @__PURE__ */ e.jsx(ce, { label: "Grad Opacity", theme: s, controlMinWidth: "80px", children: /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", gap: "6px", alignItems: "center" }, children: [
                                /* @__PURE__ */ e.jsx("input", { type: "range", min: "10", max: "100", step: "5", value: Rt, onChange: (d) => jr(Number(d.target.value)), style: { flex: 1 } }),
                                /* @__PURE__ */ e.jsxs("span", { style: { fontSize: "11px", color: s.textSec, minWidth: "30px" }, children: [
                                  Rt,
                                  "%"
                                ] })
                              ] }) })
                            ] }) : null
                          ] }) : null,
                          n === "line" || n === "scatter" || n === "bubble" || n === "area" || n === "radar" || le ? /* @__PURE__ */ e.jsxs(e.Fragment, { children: [
                            /* @__PURE__ */ e.jsx("div", { style: { fontSize: "10px", fontWeight: 800, letterSpacing: "0.08em", textTransform: "uppercase", color: s.textSec, paddingBottom: "4px", borderBottom: `1px solid ${s.border}`, marginTop: "4px" }, children: "Markers" }),
                            /* @__PURE__ */ e.jsx(ce, { label: "Shape", theme: s, controlMinWidth: "100%", children: /* @__PURE__ */ e.jsxs(et, { size: "sm", "aria-label": "Marker shape", value: me, onChange: (d) => kt(d.target.value), style: { ...Ce, width: "100%" }, children: [
                              /* @__PURE__ */ e.jsx("option", { value: "none", children: "None (line only)" }),
                              /* @__PURE__ */ e.jsx("option", { value: "circle", children: "Circle" }),
                              /* @__PURE__ */ e.jsx("option", { value: "square", children: "Square" }),
                              /* @__PURE__ */ e.jsx("option", { value: "diamond", children: "Diamond" }),
                              /* @__PURE__ */ e.jsx("option", { value: "triangle", children: "Triangle" }),
                              /* @__PURE__ */ e.jsx("option", { value: "cross", children: "Cross" })
                            ] }) }),
                            /* @__PURE__ */ e.jsx(ce, { label: "Size", theme: s, controlMinWidth: "80px", children: /* @__PURE__ */ e.jsxs(et, { size: "sm", "aria-label": "Marker size", value: gt, onChange: (d) => Tt(Number(d.target.value)), style: { ...Ce, width: "92px" }, children: [
                              /* @__PURE__ */ e.jsx("option", { value: 3, children: "Small" }),
                              /* @__PURE__ */ e.jsx("option", { value: 5, children: "Medium" }),
                              /* @__PURE__ */ e.jsx("option", { value: 7, children: "Large" }),
                              /* @__PURE__ */ e.jsx("option", { value: 10, children: "XLarge" })
                            ] }) })
                          ] }) : null,
                          (n === "line" || n === "area" || le) && Array.isArray(t && t.series) && t.series.length > 0 ? /* @__PURE__ */ e.jsxs(e.Fragment, { children: [
                            /* @__PURE__ */ e.jsx("div", { style: { fontSize: "10px", fontWeight: 800, letterSpacing: "0.08em", textTransform: "uppercase", color: s.textSec, paddingBottom: "4px", borderBottom: `1px solid ${s.border}`, marginTop: "4px" }, children: "Line Style" }),
                            /* @__PURE__ */ e.jsx(Pn, { series: t.series, lineDashStyles: Vt, onChange: wr, seriesColors: _e, paletteColors: H, getColorForIndex: Ae, theme: s, compactInputStyle: Ce })
                          ] }) : null,
                          n === "bar" || n === "line" || n === "area" || n === "scatter" || le ? /* @__PURE__ */ e.jsxs(e.Fragment, { children: [
                            /* @__PURE__ */ e.jsx("div", { style: { fontSize: "10px", fontWeight: 800, letterSpacing: "0.08em", textTransform: "uppercase", color: s.textSec, paddingBottom: "4px", borderBottom: `1px solid ${s.border}`, marginTop: "4px" }, children: "Trendline" }),
                            /* @__PURE__ */ e.jsx(ce, { label: "Show", theme: s, children: /* @__PURE__ */ e.jsx("button", { type: "button", onClick: () => Je(
                              /** @param {any} [v] @returns {any} */
                              (d) => !d
                            ), style: { border: `1px solid ${G ? s.primary : s.border}`, background: G ? s.select : s.headerSubtleBg || s.hover, color: G ? s.primary : s.text, borderRadius: s.radiusSm || "8px", padding: "6px 8px", fontSize: "11px", fontWeight: 700, cursor: "pointer" }, children: G ? "On" : "Off" }) }),
                            G ? /* @__PURE__ */ e.jsxs(e.Fragment, { children: [
                              /* @__PURE__ */ e.jsx(ce, { label: "Type", theme: s, controlMinWidth: "100%", children: /* @__PURE__ */ e.jsxs(et, { size: "sm", "aria-label": "Trendline type", value: Me, onChange: (d) => Re(d.target.value), style: { ...Ce, width: "100%" }, children: [
                                /* @__PURE__ */ e.jsx("option", { value: "linear", children: "Linear Regression" }),
                                /* @__PURE__ */ e.jsx("option", { value: "moving_avg", children: "Moving Average" }),
                                /* @__PURE__ */ e.jsx("option", { value: "exponential", children: "Exponential Smoothing" })
                              ] }) }),
                              Me === "moving_avg" ? /* @__PURE__ */ e.jsx(ce, { label: "Period", theme: s, controlMinWidth: "80px", children: /* @__PURE__ */ e.jsx("input", { type: "number", min: "2", max: "50", value: Ge, onChange: (d) => lr(Math.max(2, Math.min(50, Number(d.target.value) || 3))), style: { ...Ce, width: "80px" } }) }) : null,
                              /* @__PURE__ */ e.jsxs(ce, { label: "Color", theme: s, children: [
                                /* @__PURE__ */ e.jsx("input", { type: "color", value: Pe || "#888888", onChange: (d) => x(d.target.value), style: { width: "32px", height: "28px", padding: 0, border: `1px solid ${s.border}`, borderRadius: "4px", cursor: "pointer", background: "none" }, title: "Trendline color" }),
                                Pe ? /* @__PURE__ */ e.jsx("button", { type: "button", onClick: () => x(""), style: { border: "none", background: "none", color: s.textSec, cursor: "pointer", fontSize: "10px", padding: "0 4px" }, title: "Reset to auto", children: "↺" }) : null
                              ] }),
                              /* @__PURE__ */ e.jsx(ce, { label: "Width", theme: s, controlMinWidth: "80px", children: /* @__PURE__ */ e.jsx("input", { type: "number", min: "1", max: "8", value: Dt, onChange: (d) => kr(Math.max(1, Math.min(8, Number(d.target.value) || 2))), style: { ...Ce, width: "80px" } }) })
                            ] }) : null
                          ] }) : null
                        ] }),
                        p === "labels" && /* @__PURE__ */ e.jsxs(e.Fragment, { children: [
                          n !== "icicle" && n !== "sunburst" && n !== "sankey" && n !== "sparkline" ? /* @__PURE__ */ e.jsx(ce, { label: "Data Labels", theme: s, children: /* @__PURE__ */ e.jsx("button", { type: "button", onClick: () => Yt(
                            /** @param {any} [v] @returns {any} */
                            (d) => !d
                          ), style: { border: `1px solid ${ye ? s.primary : s.border}`, background: ye ? s.select : s.headerSubtleBg || s.hover, color: ye ? s.primary : s.text, borderRadius: s.radiusSm || "8px", padding: "6px 8px", fontSize: "11px", fontWeight: 700, cursor: "pointer" }, children: ye ? "On" : "Off" }) }) : null,
                          n !== "heatmap" && n !== "icicle" && n !== "sunburst" && n !== "sankey" && n !== "pie" && n !== "donut" ? /* @__PURE__ */ e.jsx(ce, { label: "Format", theme: s, controlMinWidth: "100%", children: /* @__PURE__ */ e.jsx(et, { size: "sm", value: it, onChange: (d) => Oe(d.target.value), style: { ...Ce, width: "100%" }, title: "Value format for axis labels", children: yn.map((d) => /* @__PURE__ */ e.jsx("option", { value: d.value, children: d.label }, d.value)) }) }) : null,
                          n !== "heatmap" && n !== "icicle" && n !== "sunburst" && n !== "sankey" && n !== "sparkline" && !xt.has(n) ? /* @__PURE__ */ e.jsx(ce, { label: "Decimals", theme: s, controlMinWidth: "100%", children: /* @__PURE__ */ e.jsxs(et, { size: "sm", "aria-label": "Decimals", value: Ut, onChange: (d) => Kt(Number(d.target.value)), style: { ...Ce, width: "100%" }, children: [
                            /* @__PURE__ */ e.jsx("option", { value: -1, children: "Auto" }),
                            /* @__PURE__ */ e.jsx("option", { value: 0, children: "0  (e.g. 1,234)" }),
                            /* @__PURE__ */ e.jsx("option", { value: 1, children: "1  (e.g. 1.2)" }),
                            /* @__PURE__ */ e.jsx("option", { value: 2, children: "2  (e.g. 1.23)" }),
                            /* @__PURE__ */ e.jsx("option", { value: 3, children: "3  (e.g. 1.234)" })
                          ] }) }) : null,
                          ye && n === "bar" ? /* @__PURE__ */ e.jsx(ce, { label: "Position", theme: s, controlMinWidth: "100%", children: /* @__PURE__ */ e.jsxs(et, { size: "sm", "aria-label": "Label position", value: Bt, onChange: (d) => Gt(d.target.value), style: { ...Ce, width: "100%" }, children: [
                            /* @__PURE__ */ e.jsx("option", { value: "outside", children: "Outside" }),
                            /* @__PURE__ */ e.jsx("option", { value: "inside", children: "Inside top" }),
                            /* @__PURE__ */ e.jsx("option", { value: "center", children: "Center" })
                          ] }) }) : null,
                          n === "pie" || n === "donut" ? /* @__PURE__ */ e.jsx(ce, { label: "Callouts", theme: s, children: /* @__PURE__ */ e.jsx("button", { type: "button", onClick: () => ar(
                            /** @param {any} [v] @returns {any} */
                            (d) => !d
                          ), style: { border: `1px solid ${je ? s.primary : s.border}`, background: je ? s.select : s.headerSubtleBg || s.hover, color: je ? s.primary : s.text, borderRadius: s.radiusSm || "8px", padding: "6px 8px", fontSize: "11px", fontWeight: 700, cursor: "pointer" }, children: je ? "On" : "Off" }) }) : null,
                          n !== "sparkline" && !xt.has(n) ? /* @__PURE__ */ e.jsx(ce, { label: "Legend", theme: s, controlMinWidth: "100%", children: /* @__PURE__ */ e.jsx(Rn, { legendPosition: bt, onChange: dr, theme: s }) }) : null
                        ] })
                      ]
                    }
                  )
                ]
              }
            )
          ] }) : null
        ] }),
        Ie ? /* @__PURE__ */ e.jsx("div", { style: { display: "flex", gap: "6px", flexWrap: "wrap", alignItems: "center" }, children: /* @__PURE__ */ e.jsx(is, { model: t, theme: s }) }) : null
      ]
    }
  );
}, As = ({
  onClose: t,
  variant: n = "pane",
  source: c,
  onSourceChange: i,
  chartType: r,
  onChartTypeChange: g,
  chartLayers: m = [],
  onChartLayersChange: C,
  availableColumns: S = [],
  barLayout: E,
  onBarLayoutChange: W,
  axisMode: O,
  onAxisModeChange: Q,
  orientation: Z,
  onOrientationChange: s,
  hierarchyLevel: _,
  onHierarchyLevelChange: X,
  model: pe,
  theme: z,
  width: Y,
  chartTitle: T,
  onChartTitleChange: de,
  chartHeight: ee,
  onChartHeightChange: ae,
  onResizeStart: Fe,
  floating: fe = !1,
  onToggleFloating: Xe,
  floatingRect: Le = null,
  onFloatingDragStart: tt,
  onFloatingResizeStart: Ze,
  rowLimit: It,
  onRowLimitChange: ct,
  columnLimit: We,
  onColumnLimitChange: Ht,
  sortMode: ke,
  onSortModeChange: nr,
  onMeasureIdsChange: sr,
  interactionMode: st,
  onInteractionModeChange: Xt,
  serverScope: $t,
  onServerScopeChange: Wt,
  chartDefinitions: ft = [],
  activeChartId: Ft = null,
  onActiveChartChange: B,
  onCreateChart: we,
  onDuplicateChart: le,
  onDeleteChart: P,
  onRenameChart: Ke,
  onCategoryActivate: ot,
  allowHierarchyCharts: zt = !0,
  showServerScope: dt = !1,
  locked: Be = !1,
  onToggleLock: qe,
  dockPosition: L = "right",
  onDockPositionChange: Te,
  immersiveMode: ye,
  onImmersiveModeChange: Yt,
  onSettingsWidthBudgetChange: Ye,
  standalone: Ee = !1,
  showResizeHandle: it = !0,
  title: Oe = "Chart Panel",
  showDefinitionManager: mt = !0,
  initialSettings: or = {},
  onSettingsChange: K,
  initialSettingsPaneOpen: be = !1
}) => {
  vn("PivotChartPanel", Ft);
  const [ve, Qe] = v.useState(!1), [$e, ht] = v.useState(!1), [De, jt] = v.useState(be), [at, Ve] = v.useState(348), Ne = v.useRef(null), Ot = v.useRef(Tr(
    Y,
    430,
    hr,
    Vr
  )), lt = v.useRef(Ye), Lt = v.useRef(null), me = typeof ye == "boolean" ? ye : $e, kt = () => {
    const G = !me;
    if (typeof Yt == "function") {
      Yt(G);
      return;
    }
    ht(G);
  }, gt = fe && Be, Tt = (G) => ({
    border: `1px solid ${G === c ? z.primary : z.border}`,
    background: G === c ? z.select : z.headerSubtleBg || z.hover,
    color: G === c ? z.primary : z.text,
    borderRadius: z.radiusSm || "8px",
    padding: "6px 8px",
    fontSize: "11px",
    fontWeight: 700,
    cursor: "pointer"
  }), He = (G = !1) => ({
    border: `1px solid ${G ? z.primary : z.border}`,
    background: G ? z.select : z.headerSubtleBg || z.hover,
    color: G ? z.primary : z.text,
    borderRadius: z.radiusSm || "8px",
    padding: "6px 8px",
    fontSize: "11px",
    fontWeight: 700,
    cursor: "pointer",
    display: "inline-flex",
    alignItems: "center",
    justifyContent: "center",
    gap: "6px",
    minWidth: "32px"
  }), wt = (G) => ({
    ...He(L === G),
    minWidth: "56px",
    padding: "6px 10px"
  }), _e = !me && De ? at + 9 : 0, rt = Tr(
    Y,
    430,
    hr,
    Vr
  ), ut = Le && Number.isFinite(Number(Le.width)) ? Math.max(hr, Math.floor(Number(Le.width))) : rt, ir = Le && Number.isFinite(Number(Le.height)) ? Math.max(mn, Math.floor(Number(Le.height))) : Math.max(jn, (Number(ee) || rr) + Kr);
  v.useEffect(() => {
    lt.current = Ye;
  }, [Ye]);
  const je = v.useCallback((G, Je = {}) => {
    const Me = Number(G), Re = G !== null && Number.isFinite(Me) ? Math.max(320, Math.ceil(Me)) : null;
    if (!Je.force && Lt.current === Re) return;
    Lt.current = Re;
    const Ge = lt.current;
    typeof Ge == "function" && Ge(Re);
  }, []), ar = ve ? {
    position: "fixed",
    inset: "16px",
    zIndex: 10040,
    display: "flex",
    minWidth: 0,
    minHeight: 0
  } : fe ? {
    position: "absolute",
    left: `${Le && Le.left || 24}px`,
    top: `${Le && Le.top || 24}px`,
    width: `${ut + _e}px`,
    height: `${ir}px`,
    zIndex: 240,
    display: "flex",
    minWidth: 0,
    minHeight: 0
  } : Ee ? {
    display: "flex",
    flexGrow: 1,
    flexShrink: 1,
    flexBasis: "auto",
    width: "100%",
    height: "100%",
    minWidth: 0,
    minHeight: 0,
    overflow: "hidden"
  } : {
    display: "flex",
    width: `${rt + _e}px`,
    minWidth: `${rt + _e}px`,
    maxWidth: `${rt + _e}px`,
    flexShrink: 0
  };
  return v.useEffect(() => {
    if (!Ee || fe || ve) return;
    const G = Ne.current;
    if (!G) return;
    const Je = () => {
      const Re = G.clientWidth;
      Re > 0 && !De && (Ot.current = Math.max(hr, Re));
    };
    if (Je(), typeof ResizeObserver > "u") return;
    const Me = new ResizeObserver(Je);
    return Me.observe(G), () => Me.disconnect();
  }, [fe, ve, De, Ee]), v.useEffect(() => {
    if (!Ee || fe || ve || me || !De) {
      je(null);
      return;
    }
    const G = Ot.current || rt;
    je(G + _e);
  }, [
    rt,
    je,
    me,
    fe,
    ve,
    De,
    Ee,
    _e
  ]), v.useEffect(() => () => {
    je(null, { force: !0 });
  }, [je]), /* @__PURE__ */ e.jsxs("div", { style: ar, children: [
    !ve && !fe && !Ee && it ? /* @__PURE__ */ e.jsx(
      "div",
      {
        onMouseDown: (G) => {
          G.preventDefault(), Fe && Fe();
        },
        style: {
          width: "8px",
          cursor: "col-resize",
          background: "transparent",
          position: "relative",
          flexShrink: 0
        },
        title: "Resize chart panel",
        children: /* @__PURE__ */ e.jsx("div", { style: {
          position: "absolute",
          top: "50%",
          left: "50%",
          transform: "translate(-50%, -50%)",
          width: "3px",
          height: "72px",
          borderRadius: "999px",
          background: z.border,
          opacity: 0.9
        } })
      }
    ) : null,
    /* @__PURE__ */ e.jsxs("aside", { ref: Ne, style: {
      width: ve || fe || Ee ? "100%" : `calc(100% - ${it ? 8 : 0}px)`,
      height: ve || fe || Ee ? "100%" : "auto",
      minWidth: 0,
      minHeight: 0,
      borderLeft: Ee || fe || ve ? "none" : `1px solid ${z.border}`,
      border: fe || ve ? `1px solid ${z.border}` : "none",
      borderRadius: fe || ve ? z.radius || "16px" : 0,
      background: z.sidebarBg || z.surfaceBg || z.background,
      padding: ve ? "12px" : "14px",
      overflow: "hidden",
      boxShadow: fe || ve ? z.shadowMd || "0 18px 40px rgba(15,23,42,0.24)" : Ee ? "none" : `-10px 0 24px ${z.pinnedBoundaryShadow || "rgba(15,23,42,0.12)"}`,
      display: "flex",
      flexDirection: "column",
      gap: me ? "8px" : "0",
      position: "relative"
    }, children: [
      n === "preview" ? null : /* @__PURE__ */ e.jsxs(
        "div",
        {
          onMouseDown: (G) => {
            fe && !ve && !gt && typeof tt == "function" && tt(G);
          },
          style: { display: "flex", alignItems: "center", justifyContent: "space-between", gap: "12px", marginBottom: me ? "0" : "12px", cursor: fe && !ve && !gt ? "move" : "default" },
          children: [
            me ? /* @__PURE__ */ e.jsx("div", {}) : /* @__PURE__ */ e.jsx("div", { style: { display: "flex", flexDirection: "column", gap: "4px", minWidth: 0 }, children: /* @__PURE__ */ e.jsx("div", { style: { fontSize: "15px", fontWeight: 800, color: z.text }, children: Oe }) }),
            /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", alignItems: "center", gap: "6px" }, onMouseDown: (G) => G.stopPropagation(), children: [
              typeof Xe == "function" ? /* @__PURE__ */ e.jsx(
                "button",
                {
                  type: "button",
                  onClick: Xe,
                  style: He(fe),
                  title: fe ? "Dock chart panel" : "Float chart over table",
                  "aria-label": fe ? "Dock chart panel" : "Float chart over table",
                  children: fe ? "Dock" : "Float"
                }
              ) : null,
              /* @__PURE__ */ e.jsx(
                "button",
                {
                  type: "button",
                  onClick: kt,
                  style: He(me),
                  title: me ? "Exit immersive mode" : "Enter immersive mode",
                  "aria-label": me ? "Exit immersive mode" : "Enter immersive mode",
                  children: "Immersive"
                }
              ),
              /* @__PURE__ */ e.jsx(
                "button",
                {
                  type: "button",
                  onClick: () => Qe(
                    /** @param {any} [isActive] @returns {any} */
                    (G) => !G
                  ),
                  style: He(ve),
                  title: ve ? "Exit full screen" : "Open chart full screen",
                  "aria-label": ve ? "Exit full screen" : "Open chart full screen",
                  children: ve ? /* @__PURE__ */ e.jsx(nt.FullscreenExit, {}) : /* @__PURE__ */ e.jsx(nt.Fullscreen, {})
                }
              ),
              /* @__PURE__ */ e.jsx(
                "button",
                {
                  onClick: t,
                  style: He(!1),
                  title: Ee ? "Close chart pane" : "Close chart panel",
                  "aria-label": Ee ? "Close chart pane" : "Close chart panel",
                  children: ve ? /* @__PURE__ */ e.jsx(nt.Close, {}) : "Close"
                }
              )
            ] })
          ]
        }
      ),
      !me && mt ? /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", gap: "8px", marginBottom: "10px", flexWrap: "wrap", alignItems: "center" }, children: [
        Array.isArray(ft) && ft.length > 0 ? /* @__PURE__ */ e.jsxs(e.Fragment, { children: [
          /* @__PURE__ */ e.jsx(
            et,
            {
              size: "sm",
              "aria-label": "Active chart",
              value: Ft || "",
              onChange: (G) => {
                typeof B == "function" && B(G.target.value);
              },
              style: {
                border: `1px solid ${z.border}`,
                background: z.surfaceBg || z.background || "#fff",
                color: z.text,
                borderRadius: z.radiusSm || "8px",
                padding: "6px 8px",
                fontSize: "11px",
                fontWeight: 700,
                minWidth: "160px"
              },
              children: ft.map((G) => /* @__PURE__ */ e.jsx("option", { value: G.id, children: G.name || G.id }, G.id))
            }
          ),
          /* @__PURE__ */ e.jsx(
            "input",
            {
              type: "text",
              value: (ft.find((G) => G.id === Ft) || {}).name || "",
              onChange: (G) => {
                typeof Ke == "function" && Ke(G.target.value);
              },
              placeholder: "Chart name",
              style: {
                border: `1px solid ${z.border}`,
                background: z.surfaceBg || z.background || "#fff",
                color: z.text,
                borderRadius: z.radiusSm || "8px",
                padding: "6px 8px",
                fontSize: "11px",
                fontWeight: 700,
                minWidth: "180px"
              }
            }
          )
        ] }) : null,
        typeof we == "function" ? /* @__PURE__ */ e.jsx("button", { type: "button", style: He(!1), onClick: we, children: "New" }) : null,
        typeof le == "function" ? /* @__PURE__ */ e.jsx("button", { type: "button", style: He(!1), onClick: le, children: "Duplicate" }) : null,
        typeof P == "function" ? /* @__PURE__ */ e.jsx(
          "button",
          {
            type: "button",
            style: He(!1),
            onClick: P,
            disabled: !Array.isArray(ft) || ft.length <= 1,
            children: "Delete"
          }
        ) : null
      ] }) : null,
      !me && Ee && !fe && typeof Te == "function" ? /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", gap: "6px", marginBottom: "10px", flexWrap: "wrap", alignItems: "center" }, children: [
        /* @__PURE__ */ e.jsx("button", { type: "button", onClick: () => Te("left"), style: wt("left"), title: "Dock chart pane to the left", children: "Left" }),
        /* @__PURE__ */ e.jsx("button", { type: "button", onClick: () => Te("right"), style: wt("right"), title: "Dock chart pane to the right", children: "Right" }),
        /* @__PURE__ */ e.jsx("button", { type: "button", onClick: () => Te("top"), style: wt("top"), title: "Dock chart pane to the top", children: "Top" }),
        /* @__PURE__ */ e.jsx("button", { type: "button", onClick: () => Te("bottom"), style: wt("bottom"), title: "Dock chart pane to the bottom", children: "Bottom" })
      ] }) : null,
      me ? null : /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", gap: "6px", marginBottom: "12px", flexWrap: "wrap" }, children: [
        /* @__PURE__ */ e.jsx("button", { style: Tt("pivot"), onClick: () => i("pivot"), children: "Pivot View" }),
        /* @__PURE__ */ e.jsx("button", { style: Tt("selection"), onClick: () => i("selection"), children: "Selection" })
      ] }),
      /* @__PURE__ */ e.jsx(
        en,
        {
          model: pe,
          chartType: r,
          chartLayers: m,
          onChartLayersChange: C,
          availableColumns: S,
          barLayout: E,
          axisMode: O,
          onChartTypeChange: g,
          onBarLayoutChange: W,
          onAxisModeChange: Q,
          orientation: Z,
          onOrientationChange: s,
          hierarchyLevel: _,
          onHierarchyLevelChange: X,
          rowLimit: It,
          onRowLimitChange: ct,
          columnLimit: We,
          onColumnLimitChange: Ht,
          title: T,
          onTitleChange: de,
          chartHeight: ee,
          onChartHeightChange: ae,
          sortMode: ke,
          onSortModeChange: nr,
          onMeasureIdsChange: sr,
          interactionMode: st,
          onInteractionModeChange: Xt,
          serverScope: $t,
          onServerScopeChange: Wt,
          showServerScope: dt,
          theme: z,
          immersiveMode: me,
          onCategoryActivate: ot,
          allowHierarchyCharts: zt,
          floating: fe,
          locked: Be,
          onToggleLock: qe,
          configOpen: De,
          onConfigChange: jt,
          settingsPanelWidth: at,
          onSettingsPanelWidthChange: Ve,
          initialSettings: or,
          onSettingsChange: K
        }
      ),
      fe && !ve && !Be ? /* @__PURE__ */ e.jsxs(e.Fragment, { children: [
        /* @__PURE__ */ e.jsx(
          "div",
          {
            onMouseDown: (G) => typeof Ze == "function" && Ze("right", G),
            style: { position: "absolute", top: 0, right: 0, width: "10px", height: "100%", cursor: "ew-resize" }
          }
        ),
        /* @__PURE__ */ e.jsx(
          "div",
          {
            onMouseDown: (G) => typeof Ze == "function" && Ze("bottom", G),
            style: { position: "absolute", left: 0, bottom: 0, width: "100%", height: "10px", cursor: "ns-resize" }
          }
        ),
        /* @__PURE__ */ e.jsx(
          "div",
          {
            onMouseDown: (G) => typeof Ze == "function" && Ze("corner", G),
            style: { position: "absolute", right: 0, bottom: 0, width: "18px", height: "18px", cursor: "nwse-resize" }
          }
        )
      ] }) : null
    ] })
  ] });
}, zs = (t) => t.open ? /* @__PURE__ */ e.jsx(As, { ...t }) : null, Ls = ({ chartState: t, currentRows: n = null, onClose: c, theme: i, position: r = "right", onPositionChange: g }) => {
  const [m, C] = v.useState(t && t.chartType ? t.chartType : "bar"), [S, E] = v.useState(t && t.barLayout ? t.barLayout : "grouped"), [W, O] = v.useState(t && t.axisMode ? t.axisMode : "vertical"), [Q, Z] = v.useState(t && t.defaultOrientation ? t.defaultOrientation : "rows"), [s, _] = v.useState(t && t.defaultHierarchyLevel !== void 0 ? t.defaultHierarchyLevel : "all"), [X, pe] = v.useState(t && t.rowLimit ? t.rowLimit : Yr), [z, Y] = v.useState(t && t.columnLimit ? t.columnLimit : Or), [T, de] = v.useState(t && t.sortMode ? t.sortMode : "natural"), [ee, ae] = v.useState(t && Array.isArray(t.chartLayers) ? t.chartLayers : []), [Fe, fe] = v.useState(null);
  v.useEffect(() => {
    C(t && t.chartType ? t.chartType : "bar"), E(t && t.barLayout ? t.barLayout : "grouped"), O(t && t.axisMode ? t.axisMode : "vertical"), Z(t && t.defaultOrientation ? t.defaultOrientation : "rows"), _(t && t.defaultHierarchyLevel !== void 0 ? t.defaultHierarchyLevel : "all"), pe(t && t.rowLimit ? t.rowLimit : Yr), Y(t && t.columnLimit ? t.columnLimit : Or), de(t && t.sortMode ? t.sortMode : "natural"), ae(t && Array.isArray(t.chartLayers) ? t.chartLayers : []);
  }, [t]);
  const Xe = v.useMemo(() => {
    if (!t || !Array.isArray(t.visibleCols)) return [];
    if (!(t.selectionMap && t.visibleRows))
      return $r(t.visibleCols);
    const We = un(t.selectionMap, t.visibleRows, t.visibleCols);
    if (!We) return [];
    const Ht = new Set(
      (We.colIndexes || []).map(
        /** @param {any} [index] @returns {any} */
        (ke) => t.visibleCols[ke]
      ).filter(
        /** @param {any} [column] @returns {any} */
        (ke) => ke && ke.id && !xn.has(ke.id)
      ).map(
        /** @param {any} [column] @returns {any} */
        (ke) => ke.id
      )
    );
    return $r(t.visibleCols).filter(
      /** @param {any} [column] @returns {any} */
      (ke) => Ht.has(ke.id)
    );
  }, [t]), Le = v.useMemo(() => t ? t.selectionMap && t.visibleRows && t.visibleCols ? m === "combo" ? pn(t.selectionMap, n || t.visibleRows, t.visibleCols, {
    hierarchyLevel: s,
    maxHierarchyLevel: t.maxHierarchyLevel || 1,
    maxRows: X,
    rowFields: t.rowFields || [],
    colFields: t.colFields || [],
    sortMode: T,
    layers: ee
  }) : fn(t.selectionMap, n || t.visibleRows, t.visibleCols, {
    orientation: Q,
    hierarchyLevel: s,
    maxHierarchyLevel: t.maxHierarchyLevel || 1,
    maxRows: X,
    maxColumns: z,
    rowFields: t.rowFields || [],
    colFields: t.colFields || [],
    sortMode: T
  }) : t.model : null, [ee, t, n, m, s, Q, X, z, T]);
  if (v.useEffect(() => {
    if (S !== "stacked") return;
    if (m === "combo") {
      E("grouped");
      return;
    }
    (m === "area" ? Le && Array.isArray(Le.series) && Le.series.length > 1 : Ur(Le)) || E("grouped");
  }, [Le, S, m]), !t) return null;
  const tt = r === "top" || r === "bottom", Ze = Math.max(420, Number.isFinite(Number(Fe)) ? Math.floor(Number(Fe)) : 420), It = Math.max(360, Number(t.chartHeight || rr) + Kr), ct = (We, Ht) => ({
    border: `1px solid ${We === r ? i.primary : i.border}`,
    background: We === r ? i.select : i.headerSubtleBg || i.hover,
    color: We === r ? i.primary : i.text,
    borderRadius: i.radiusSm || "8px",
    padding: "5px 8px",
    fontSize: "11px",
    fontWeight: 700,
    cursor: "pointer"
  });
  return /* @__PURE__ */ e.jsx(
    "aside",
    {
      "data-chart-modal-position": r,
      style: {
        display: "flex",
        flexDirection: "column",
        width: tt ? "100%" : `${Ze}px`,
        minWidth: tt ? 0 : `${Math.max(320, Ze)}px`,
        maxWidth: tt ? "100%" : "70%",
        height: tt ? `${It}px` : void 0,
        minHeight: tt ? "320px" : 0,
        flexShrink: 0,
        overflow: "hidden",
        borderLeft: r === "right" ? `1px solid ${i.border}` : "none",
        borderRight: r === "left" ? `1px solid ${i.border}` : "none",
        borderTop: r === "bottom" ? `1px solid ${i.border}` : "none",
        borderBottom: r === "top" ? `1px solid ${i.border}` : "none",
        background: i.sidebarBg || i.surfaceBg || i.background
      },
      children: /* @__PURE__ */ e.jsxs("div", { style: { padding: "12px 14px", overflow: "hidden", flex: 1, minHeight: 0, display: "flex", flexDirection: "column", gap: "12px" }, children: [
        /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", alignItems: "center", justifyContent: "space-between", gap: "8px" }, children: [
          /* @__PURE__ */ e.jsx("div", { style: { fontSize: "14px", fontWeight: 800, color: i.text }, children: t.title || "Range Chart" }),
          /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", alignItems: "center", gap: "4px" }, children: [
            typeof g == "function" ? /* @__PURE__ */ e.jsxs(e.Fragment, { children: [
              /* @__PURE__ */ e.jsx(
                "button",
                {
                  type: "button",
                  onClick: () => g("left"),
                  style: ct("left"),
                  title: "Dock chart pane to the left",
                  "aria-label": "Dock left",
                  children: "Left"
                }
              ),
              /* @__PURE__ */ e.jsx(
                "button",
                {
                  type: "button",
                  onClick: () => g("right"),
                  style: ct("right"),
                  title: "Dock chart pane to the right",
                  "aria-label": "Dock right",
                  children: "Right"
                }
              ),
              /* @__PURE__ */ e.jsx(
                "button",
                {
                  type: "button",
                  onClick: () => g("top"),
                  style: ct("top"),
                  title: "Dock chart pane to the top",
                  "aria-label": "Dock top",
                  children: "Top"
                }
              ),
              /* @__PURE__ */ e.jsx(
                "button",
                {
                  type: "button",
                  onClick: () => g("bottom"),
                  style: ct("bottom"),
                  title: "Dock chart pane to the bottom",
                  "aria-label": "Dock bottom",
                  children: "Bottom"
                }
              )
            ] }) : null,
            /* @__PURE__ */ e.jsx(
              "button",
              {
                onClick: c,
                style: {
                  border: `1px solid ${i.border}`,
                  background: i.headerSubtleBg || i.hover,
                  color: i.text,
                  borderRadius: i.radiusSm || "8px",
                  padding: "5px 10px",
                  fontSize: "11px",
                  fontWeight: 700,
                  cursor: "pointer"
                },
                children: "Close"
              }
            )
          ] })
        ] }),
        /* @__PURE__ */ e.jsx(
          en,
          {
            model: Le,
            chartType: m,
            chartLayers: ee,
            onChartLayersChange: ae,
            availableColumns: Xe,
            barLayout: S,
            axisMode: W,
            onChartTypeChange: C,
            onBarLayoutChange: E,
            onAxisModeChange: O,
            orientation: Q,
            onOrientationChange: Z,
            hierarchyLevel: s,
            onHierarchyLevelChange: _,
            title: t.title || "Range Chart",
            rowLimit: X,
            onRowLimitChange: pe,
            columnLimit: z,
            onColumnLimitChange: Y,
            sortMode: T,
            onSortModeChange: de,
            theme: i,
            allowHierarchyCharts: !(t.selectionMap && t.visibleRows && t.visibleCols),
            onSettingsWidthBudgetChange: fe
          }
        )
      ] })
    }
  );
};
export {
  Ls as PivotChartModal,
  zs as PivotChartPanel
};
