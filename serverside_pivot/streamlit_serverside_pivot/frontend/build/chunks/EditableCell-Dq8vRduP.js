import { aF as Ie, aG as je, aH as De, aI as D, aJ as ue, j as u, T as Ce, aK as se, aL as Te, aM as ke, aN as Be } from "./index-oKyar2Ul.js";
import { a as r } from "./charts-DthW1Q8W.js";
const Fe = ({
  getValue: ce,
  row: m,
  column: a,
  columnConfig: o,
  displayValue: z,
  format: oe,
  numberGroupSeparator: de,
  validationRules: U,
  onCellEdit: W,
  onEditBlocked: X,
  setProps: Z,
  handleContextMenu: fe,
  editingDisabled: pe = !1,
  editingDisabledReason: H = null,
  rowEditMode: w = "cell",
  editorConfig: V = null,
  rowEditSession: l = null,
  onRequestRowStart: q,
  onRowDraftChange: O,
  onRequestRowSave: L,
  onRequestRowCancel: ee,
  requestEditorOptions: C,
  editorOptions: E = [],
  editorOptionsLoading: N = !1,
  editorOptionsError: p = null
}) => {
  const P = ce(), d = m && m.original && m.original._path || m.id, v = Ie(), c = v && typeof v.resolveCurrentCellValue == "function" ? v.resolveCurrentCellValue(d, a.id, P) : P, te = v && typeof v.resolveCellDisplayValue == "function" ? v.resolveCellDisplayValue(d, a.id, z !== void 0 ? z : P) : void 0, G = te !== void 0 ? te : z !== void 0 ? z : P, s = !!(l && l.active), J = !!(v && v.editValueDisplayMode === "original" && !s), T = je(
    Array.isArray(E) && E.length > 0 ? E : V && Array.isArray(V.options) ? V.options : []
  ), xe = w === "row" || w === "hybrid", t = {
    ...V && typeof V == "object" ? V : {},
    options: T
  }, i = De(t.editor, c), k = pe || !t || t.editable === !1, B = l && l.drafts && Object.prototype.hasOwnProperty.call(l.drafts, a.id) ? l.drafts[a.id] : void 0, $ = l && l.errors ? l.errors[a.id] : null, le = l && l.focusColumnId ? String(l.focusColumnId) : null, Y = !!(s && l && l.status !== "saving" && (!l.autoSave || !le || le === a.id || B !== void 0 || $)), [R, K] = r.useState(null), I = r.useRef(null), ae = r.useRef(`pivot-editor-${Math.random().toString(36).slice(2, 10)}`), f = !s && R !== null && !J ? R : B !== void 0 ? B : G, [y, x] = r.useState(D(f, t)), [h, g] = r.useState(!!Y), [Q, M] = r.useState($ || null), A = r.useRef(null), ne = r.useRef(D(f, t)), re = r.useRef(0), he = Array.isArray(t.validationRules) && t.validationRules.length > 0 ? t.validationRules : U && U[a.id] ? U[a.id] : [];
  r.useEffect(() => {
    const e = D(f, t), n = ne.current, b = String(e) !== String(n);
    (!h || b) && x(e), ne.current = e;
  }, [f, h, t]), r.useEffect(() => {
    h && A.current && (A.current.focus(), typeof A.current.select == "function" && i !== "checkbox" && i !== "select" && A.current.select());
  }, [i, h]), r.useEffect(() => {
    !k || !h || (g(!1), x(D(f, t)));
  }, [f, k, h, t]), r.useEffect(() => {
    if (R !== null) {
      if (J) {
        K(null);
        return;
      }
      String(G) === String(R) && K(null);
    }
  }, [J, G, R]), r.useEffect(() => {
    if (!s) {
      g(!1);
      return;
    }
    g(Y);
  }, [s, Y]), r.useEffect(() => {
    M($ || null);
  }, [$]), r.useEffect(() => {
    !h || !C || t.optionsSource && C(t, a.id, o || null);
  }, [a.id, o, h, C, t]), r.useEffect(() => () => {
    I.current && clearTimeout(I.current);
  }, []);
  const ve = (e) => ke(e, he, {
    columnId: a.id,
    columnLabel: a.id,
    rowValues: s ? {
      ...l && l.originalValues || {},
      ...l && l.drafts || {},
      [a.id]: e
    } : null
  }), ye = () => Te(
    f,
    t,
    /** @param {any} [nextValue] @returns {any} */
    (e) => Be(e, oe, void 0, de)
  ), ge = (e) => {
    const n = {
      rowId: d,
      colId: a.id,
      value: e,
      oldValue: c,
      rowPath: d || null,
      source: "inline-edit",
      timestamp: Date.now()
    };
    if (o && typeof o == "object" && o.field && (n.aggregation = {
      field: o.field,
      agg: o.agg,
      weightField: o.weightField || null,
      windowFn: o.windowFn || null
    }), typeof W == "function") {
      W(n);
      return;
    }
    Z && Z({ cellUpdate: n });
  }, _ = (e) => (typeof O != "function" || O(d, a.id, e, {
    columnConfig: o || null,
    editorConfig: t,
    currentValue: c
  }), !0), F = ({ keepEditing: e = !1, nextValue: n = y } = {}) => {
    const b = se(n, t, c), ie = ve(b);
    return ie.valid ? (M(null), s ? (_(b), l && l.autoSave && typeof L == "function" ? (g(!1), L(d), !0) : (e || g(!1), !0)) : (String(b) !== String(c) && (K(b), I.current && clearTimeout(I.current), I.current = setTimeout(() => {
      I.current = null, K(null);
    }, 2e3), ge(b)), e || g(!1), !0)) : (M(ie.error || "Invalid value"), s && _(b), !1);
  }, be = () => {
    if (k) {
      const n = Date.now();
      H && typeof X == "function" && n - re.current > 400 && (re.current = n, X({
        rowId: d,
        colId: a.id,
        reason: H
      }));
      return;
    }
    if (!s && xe && typeof q == "function") {
      q(m, {
        trigger: "cell",
        focusColumnId: a.id,
        autoSave: !0
      });
      return;
    }
    x(D(B !== void 0 ? B : c ?? "", t)), g(!0), typeof C == "function" && t.optionsSource && C(t, a.id, o || null);
  }, me = () => {
    F();
  }, S = {
    width: "100%",
    height: "100%",
    border: Q ? "2px solid #dc2626" : "2px solid #2196f3",
    borderRadius: "0",
    padding: i === "checkbox" ? "0 6px" : "0 4px",
    margin: 0,
    outline: "none",
    fontFamily: "inherit",
    fontSize: "inherit",
    textAlign: i === "number" ? "right" : "left",
    background: "transparent",
    ...ue
  }, j = {
    ref: A,
    "data-edit-rowid": d,
    "data-edit-colid": a.id,
    "data-editor-type": i,
    onBlur: me,
    /** @param {any} [e] @returns {any} */
    onKeyDown: (e) => {
      if (e.key === "Enter" && i !== "textarea") {
        if (e.preventDefault(), s) {
          F() && l && !l.autoSave && (e.ctrlKey || e.metaKey) && typeof L == "function" && L(d);
          return;
        }
        F();
      }
      if (e.key === "Escape") {
        if (e.preventDefault(), s && typeof ee == "function") {
          ee(d);
          return;
        }
        g(!1), M(null), x(D(c ?? "", t));
      }
    },
    style: S
  }, Ve = () => i === "textarea" ? /* @__PURE__ */ u.jsx(
    "textarea",
    {
      ...j,
      rows: t.rows || 3,
      value: y,
      onChange: (e) => x(e.target.value),
      placeholder: t.placeholder || "",
      style: {
        ...S,
        resize: "none",
        paddingTop: "6px",
        paddingBottom: "6px",
        minHeight: "100%"
      }
    }
  ) : i === "checkbox" ? /* @__PURE__ */ u.jsx(
    "label",
    {
      style: {
        ...S,
        display: "flex",
        alignItems: "center",
        justifyContent: "center",
        cursor: k ? "default" : "pointer"
      },
      children: /* @__PURE__ */ u.jsx(
        "input",
        {
          ...j,
          type: "checkbox",
          checked: !!y,
          onChange: (e) => {
            const n = !!e.target.checked;
            if (x(n), s) {
              _(n);
              return;
            }
            F({ nextValue: n });
          },
          style: { width: "16px", height: "16px" }
        }
      )
    }
  ) : i === "select" ? /* @__PURE__ */ u.jsxs(
    Ce,
    {
      ...j,
      size: "sm",
      value: y ?? "",
      onChange: (e) => {
        const n = e.target.value;
        if (x(n), s) {
          _(se(n, t, c));
          return;
        }
        t.saveOnChange !== !1 && F({ nextValue: n });
      },
      disabled: N || !!p,
      title: p || void 0,
      style: {
        ...S,
        ...p ? { border: "2px solid #dc2626" } : {}
      },
      children: [
        N && /* @__PURE__ */ u.jsx("option", { value: "", children: "Loading…" }),
        p && /* @__PURE__ */ u.jsx("option", { value: "", children: "Error loading options" }),
        !N && !p && !t.allowCustomValue && /* @__PURE__ */ u.jsx("option", { value: "", children: "Select…" }),
        !p && T.map(
          /** @param {any} [option] @returns {any} */
          (e) => /* @__PURE__ */ u.jsx("option", { value: e.value, children: e.label }, `${String(e.value)}:${e.label}`)
        )
      ]
    }
  ) : i === "richSelect" ? /* @__PURE__ */ u.jsxs(u.Fragment, { children: [
    /* @__PURE__ */ u.jsx(
      "input",
      {
        ...j,
        type: "text",
        value: y,
        list: !p && T.length > 0 ? ae.current : void 0,
        onChange: (e) => x(e.target.value),
        placeholder: N ? "Loading…" : p ? "Error loading options" : t.placeholder || "",
        title: p || j.title,
        style: {
          ...S,
          ...p ? { border: "2px solid #dc2626" } : {}
        }
      }
    ),
    T.length > 0 && /* @__PURE__ */ u.jsx("datalist", { id: ae.current, children: T.map(
      /** @param {any} [option] @returns {any} */
      (e) => /* @__PURE__ */ u.jsx("option", { value: String(e.value), children: e.label }, `${String(e.value)}:${e.label}`)
    ) })
  ] }) : /* @__PURE__ */ u.jsx(
    "input",
    {
      ...j,
      type: i === "date" ? "date" : i === "number" ? "number" : "text",
      value: y,
      min: t.min,
      max: t.max,
      step: t.step,
      onChange: (e) => x(e.target.value),
      placeholder: t.placeholder || ""
    }
  );
  return h ? Ve() : /* @__PURE__ */ u.jsx(
    "div",
    {
      onDoubleClick: (e) => {
        e.stopPropagation(), be();
      },
      onContextMenu: (e) => fe(e, f, a.id, m),
      "data-display-rowid": d,
      "data-display-colid": a.id,
      "data-display-value": f != null ? String(f) : "",
      style: {
        width: "100%",
        height: "100%",
        display: "flex",
        alignItems: "center",
        justifyContent: i === "number" ? "flex-end" : "flex-start",
        paddingRight: i === "number" ? "8px" : "0",
        paddingLeft: i === "number" ? "0" : "8px",
        cursor: k ? "default" : "cell",
        border: Q ? "1px solid red" : "1px solid transparent",
        ...ue
      },
      title: Q || H || void 0,
      children: ye()
    }
  );
};
export {
  Fe as default
};
