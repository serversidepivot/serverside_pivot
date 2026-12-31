import { buildReportRows as X } from "./clientReportRows-BTuYQBUB.js";
import { C as Y, f as Z } from "./index-BnjNEZbf.js";
function oe(c, r) {
  return {
    format: c.format,
    filename: c.filename,
    contentType: c.mimeType,
    data: r,
    rows: c.rowCount,
    columns: c.colCount
  };
}
class z {
  static buildDataPlan(r, u = 0) {
    const l = r.rawRequest.payload, o = !!((l == null ? void 0 : l.all_rows) ?? (l == null ? void 0 : l.allRows));
    return {
      ...r,
      ...o ? { expandedAll: !0, expandedAmbiguous: !1, collapsedPaths: [] } : {},
      colStart: null,
      colEnd: null,
      start: 0,
      end: Math.max(1e7, u + 1e4)
    };
  }
  static prepare(r, u, l) {
    const o = r.rawRequest.payload && typeof r.rawRequest.payload == "object" ? r.rawRequest.payload : {}, B = typeof o.format == "string" ? o.format.trim().toLowerCase() : "csv", d = B === "xls" ? "xlsx" : B, h = o.styleOptions && typeof o.styleOptions == "object" ? o.styleOptions : o.style_options && typeof o.style_options == "object" ? o.style_options : {}, w = o.includeHeaders !== void 0 ? !!o.includeHeaders : o.include_headers !== void 0 ? !!o.include_headers : h.includeHeaders !== void 0 ? !!h.includeHeaders : !0, I = typeof o.partId == "string" && o.partId ? o.partId : null, $ = typeof o.partLabel == "string" && o.partLabel.trim() ? o.partLabel.trim() : null, E = z.buildDataPlan(r, (l == null ? void 0 : l.rows.length) ?? u.filteredRows.length), v = Y.buildDataResponse(
      E,
      u,
      l ?? (r.viewMode === "report" ? X(E, u) : void 0)
    );
    let C = Array.isArray(v.data) ? v.data : [];
    if (I && Number.isFinite(Number(o.rowStart)) && Number.isFinite(Number(o.rowEnd))) {
      const e = Math.max(0, Math.floor(Number(o.rowStart))), t = Math.max(e, Math.floor(Number(o.rowEnd)));
      C = C.slice(e, t);
    }
    const P = Array.isArray(v.columns) ? v.columns : [], M = Array.isArray(o.colIds) ? o.colIds : Array.isArray(o.col_ids) ? o.col_ids : null, p = h.headerLabels && typeof h.headerLabels == "object" ? h.headerLabels : {}, k = r.layoutMode === "tabular" || r.viewMode === "table", f = [], O = /* @__PURE__ */ Object.create(null), x = (e, t, s, n) => {
      if (!e || O[e]) return;
      O[e] = !0;
      const a = (typeof p[t] == "string" && p[t] ? String(p[t]) : typeof p[e] == "string" && p[e] ? String(p[e]) : "") || (s ? r.rowFields.join(" / ") || "Hierarchy" : n ? Z(t) : t);
      f.push({ key: e, colId: t, header: a, isHierarchy: s });
    };
    if (M && M.length > 0) {
      for (const e of M)
        if (!(typeof e != "string" || !e || e === "__row_number__" || e === "__colPending"))
          if (e === "hierarchy")
            if (r.layoutMode === "tabular" && r.viewMode !== "table")
              for (const t of r.rowFields)
                x(t, t, !1, !0);
            else
              x("_id", "hierarchy", !0, !0);
          else
            x(e, e, !1, !0);
    } else if (I && r.colStart !== null && r.colEnd !== null) {
      const e = P.slice(r.colStart, r.colEnd + 1);
      for (const t of e)
        x(t, t, t === "_id", !1);
    } else
      for (const e of P)
        x(e, e, e === "_id", !1);
    const j = f.map((e) => e.header), y = C.map(
      (e) => f.map((t) => {
        if (t.isHierarchy) {
          const n = e._reportDisplayLabel ?? e._label ?? e._id ?? "", i = Number.isFinite(Number(e.depth)) ? Math.max(0, Math.floor(Number(e.depth))) : 0;
          return `${d !== "json" && !k && i > 0 ? "  ".repeat(i) : ""}${String(n)}`;
        }
        const s = e[t.key];
        return s === void 0 ? null : s;
      })
    ), T = d === "xlsx" ? "xlsx" : d === "tsv" ? "tsv" : d === "json" ? "json" : d === "html" ? "html" : "csv", J = d === "xlsx" ? "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet" : d === "json" ? "application/json;charset=utf-8;" : d === "html" ? "text/html;charset=utf-8;" : d === "tsv" ? "text/tab-separated-values;charset=utf-8;" : "text/csv;charset=utf-8;", K = typeof o.filename == "string" && o.filename.trim() ? o.filename.trim() : $ ? `pivot_export_${$}.${T}` : `pivot_export.${T}`, S = j.map((e) => Math.max(String(e || "").length, 8));
    for (const e of y)
      for (let t = 0; t < f.length; t += 1) {
        const s = e[t] === null || e[t] === void 0 ? 0 : String(e[t]).length;
        s > S[t] && (S[t] = s);
      }
    let F = w ? [j] : [], q = [];
    const _ = h.mergedHeaderRows;
    if (w && d === "xlsx" && Array.isArray(_) && _.length > 0 && f.length > 0) {
      const e = /* @__PURE__ */ Object.create(null);
      for (let a = 0; a < f.length; a += 1)
        e[f[a].colId] = a, e[f[a].key] === void 0 && (e[f[a].key] = a);
      const t = _.length, s = [];
      for (let a = 0; a < t; a += 1)
        s.push(f.map(() => ""));
      const n = [];
      let i = !1;
      for (let a = 0; a < t; a += 1) {
        const V = Array.isArray(_[a]) ? _[a] : [];
        for (const H of V) {
          if (!H || typeof H != "object") continue;
          const m = H, W = Array.isArray(m.columnIds) ? m.columnIds : [], b = [];
          for (const A of W)
            typeof A == "string" && e[A] !== void 0 && b.push(e[A]);
          if (b.length === 0) continue;
          b.sort((A, Q) => A - Q);
          const g = b[0], L = b[b.length - 1], G = Number.isFinite(Number(m.rowSpan)) ? Math.max(1, Math.floor(Number(m.rowSpan))) : 1, D = Math.min(t - 1, a + G - 1), N = m.label === null || m.label === void 0 ? "" : String(m.label);
          s[a][g] = N, N.length > S[g] && g === L && (S[g] = N.length), (L > g || D > a) && n.push({ s: { r: a, c: g }, e: { r: D, c: L } }), i = !0;
        }
      }
      i && (F = s, q = n);
    }
    let R = "";
    if (d === "json") {
      const e = C.map((t, s) => {
        const n = {};
        for (let i = 0; i < f.length; i += 1)
          n[f[i].header || f[i].colId] = y[s][i];
        return n;
      });
      R = JSON.stringify(e, null, 2);
    } else if (d === "html") {
      const e = w ? `<thead><tr>${j.map((s) => `<th>${U(String(s ?? ""))}</th>`).join("")}</tr></thead>` : "", t = y.map((s) => `<tr>${s.map((n) => `<td>${U(n == null ? "" : String(n))}</td>`).join("")}</tr>`).join(`
`);
      R = `<table>${e}<tbody>${t}</tbody></table>`;
    } else if (d !== "xlsx") {
      const e = d === "tsv" ? "	" : ",", t = (n) => {
        if (n == null) return "";
        const i = Array.isArray(n) ? n.join(", ") : String(n);
        return i.includes(e) || i.includes('"') || i.includes(`
`) || i.includes("\r") ? `"${i.replace(/"/g, '""')}"` : i;
      }, s = [];
      w && s.push(j.map((n) => t(n)).join(e));
      for (const n of y)
        s.push(n.map((i) => t(i)).join(e));
      R = s.join(`
`);
    }
    return {
      format: d,
      filename: K,
      mimeType: J,
      content: R,
      includeHeaders: w,
      exportColumns: f,
      headers: j,
      headerRows: F,
      rows: y,
      merges: q,
      colWidths: S,
      rowCount: y.length,
      colCount: f.length
    };
  }
}
function re(c) {
  if (typeof Buffer < "u")
    return new Uint8Array(Buffer.from(c, "utf-8"));
  if (typeof TextEncoder < "u")
    return new TextEncoder().encode(c);
  const r = unescape(encodeURIComponent(c)), u = new Uint8Array(r.length);
  for (let l = 0; l < r.length; l += 1)
    u[l] = r.charCodeAt(l);
  return u;
}
function ne(c) {
  try {
    if (typeof Buffer < "u")
      return Buffer.from(c).toString("base64");
    if (typeof btoa == "function") {
      const r = [];
      for (let l = 0; l < c.length; l += 32768)
        r.push(String.fromCharCode(...Array.from(c.subarray(l, l + 32768))));
      return btoa(r.join(""));
    }
  } catch {
  }
  return "";
}
function U(c) {
  return c.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;");
}
export {
  z as ClientExportBuilder,
  oe as buildPreparedExportPayload,
  ne as encodeBytesBase64,
  re as encodeBytesToUtf8
};
