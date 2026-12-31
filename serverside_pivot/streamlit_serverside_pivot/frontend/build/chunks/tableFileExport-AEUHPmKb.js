import { c as j } from "./charts-DthW1Q8W.js";
import { aR as D, aS as H, aT as G, aU as $, aV as k, aW as U, aX as J, aY as Q } from "./index-BnjNEZbf.js";
var M = { exports: {} }, Z = M.exports, I;
function ee() {
  return I || (I = 1, (function(e, i) {
    (function(r, o) {
      o();
    })(Z, function() {
      function r(n, t) {
        return typeof t > "u" ? t = { autoBom: !1 } : typeof t != "object" && (console.warn("Deprecated: Expected third argument to be a object"), t = { autoBom: !t }), t.autoBom && /^\s*(?:text\/\S*|application\/xml|\S*\/\S*\+xml)\s*;.*charset\s*=\s*utf-8/i.test(n.type) ? new Blob(["\uFEFF", n], { type: n.type }) : n;
      }
      function o(n, t, m) {
        var s = new XMLHttpRequest();
        s.open("GET", n), s.responseType = "blob", s.onload = function() {
          p(s.response, t, m);
        }, s.onerror = function() {
          console.error("could not download file");
        }, s.send();
      }
      function a(n) {
        var t = new XMLHttpRequest();
        t.open("HEAD", n, !1);
        try {
          t.send();
        } catch {
        }
        return 200 <= t.status && 299 >= t.status;
      }
      function c(n) {
        try {
          n.dispatchEvent(new MouseEvent("click"));
        } catch {
          var t = document.createEvent("MouseEvents");
          t.initMouseEvent("click", !0, !0, window, 0, 0, 0, 80, 20, !1, !1, !1, !1, 0, null), n.dispatchEvent(t);
        }
      }
      var f = typeof window == "object" && window.window === window ? window : typeof self == "object" && self.self === self ? self : typeof j == "object" && j.global === j ? j : void 0, u = f.navigator && /Macintosh/.test(navigator.userAgent) && /AppleWebKit/.test(navigator.userAgent) && !/Safari/.test(navigator.userAgent), p = f.saveAs || (typeof window != "object" || window !== f ? function() {
      } : "download" in HTMLAnchorElement.prototype && !u ? function(n, t, m) {
        var s = f.URL || f.webkitURL, l = document.createElement("a");
        t = t || n.name || "download", l.download = t, l.rel = "noopener", typeof n == "string" ? (l.href = n, l.origin === location.origin ? c(l) : a(l.href) ? o(n, t, m) : c(l, l.target = "_blank")) : (l.href = s.createObjectURL(n), setTimeout(function() {
          s.revokeObjectURL(l.href);
        }, 4e4), setTimeout(function() {
          c(l);
        }, 0));
      } : "msSaveOrOpenBlob" in navigator ? function(n, t, m) {
        if (t = t || n.name || "download", typeof n != "string") navigator.msSaveOrOpenBlob(r(n, m), t);
        else if (a(n)) o(n, t, m);
        else {
          var s = document.createElement("a");
          s.href = n, s.target = "_blank", setTimeout(function() {
            c(s);
          });
        }
      } : function(n, t, m, s) {
        if (s = s || open("", "_blank"), s && (s.document.title = s.document.body.innerText = "downloading..."), typeof n == "string") return o(n, t, m);
        var l = n.type === "application/octet-stream", d = /constructor/i.test(f.HTMLElement) || f.safari, h = /CriOS\/[\d]+/.test(navigator.userAgent);
        if ((h || l && d || u) && typeof FileReader < "u") {
          var g = new FileReader();
          g.onloadend = function() {
            var S = g.result;
            S = h ? S : S.replace(/^data:[^;]*;/, "data:attachment/file;"), s ? s.location.href = S : location = S, s = null;
          }, g.readAsDataURL(n);
        } else {
          var b = f.URL || f.webkitURL, x = b.createObjectURL(n);
          s ? s.location = x : location.href = x, s = null, setTimeout(function() {
            b.revokeObjectURL(x);
          }, 4e4);
        }
      });
      f.saveAs = p.saveAs = p, e.exports = p;
    });
  })(M)), M.exports;
}
var P = ee();
let W = null, X = null;
function te() {
  return W || (W = import(
    /* webpackChunkName: "pivot-xlsx" */
    "./xlsx.mini.min-CAaJI6wp.js"
  ).then((e) => e.x)), W.then(
    /** @param {any} [module] @returns {any} */
    (e) => e.default || e
  );
}
function oe() {
  return X || (X = import(
    /* webpackChunkName: "pivot-xlsx-html" */
    "./xlsx-DB8zJ2ze.js"
  )), X.then(
    /** @param {any} [module] @returns {any} */
    (e) => e.default || e
  );
}
function L(e) {
  return String(e ?? "").replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;").replace(/'/g, "&apos;");
}
function A(e, i) {
  if (!e || typeof e != "string") return i || null;
  const r = e.trim();
  if (/^#[0-9a-f]{6}$/i.test(r)) return r.toUpperCase();
  if (/^#[0-9a-f]{3}$/i.test(r)) return ("#" + r.slice(1).split("").map(
    /** @param {any} [c] @returns {any} */
    (a) => a + a
  ).join("")).toUpperCase();
  if (/^#[0-9a-f]{8}$/i.test(r)) return r.slice(0, 7).toUpperCase();
  const o = r.match(/^rgba?\s*\(\s*(\d+)\s*,\s*(\d+)\s*,\s*(\d+)/i);
  return o ? ("#" + [o[1], o[2], o[3]].map((a) => (+a).toString(16).padStart(2, "0")).join("")).toUpperCase() : i || null;
}
function ne(e) {
  return ["Bottom", "Left", "Right", "Top"].map(
    (i) => `<Border ss:Position="${i}" ss:LineStyle="Continuous" ss:Weight="1" ss:Color="${e}"/>`
  ).join("");
}
function R(e, { bg: i, fg: r, bold: o, hAlign: a, wrap: c, numFmt: f, borderColor: u } = {}) {
  let p = `<Style ss:ID="${e}">`;
  return p += `<Alignment ss:Horizontal="${a || "General"}" ss:Vertical="Center"${c ? ' ss:WrapText="1"' : ""}/>`, u && (p += `<Borders>${ne(u)}</Borders>`), p += `<Font ss:FontName="Calibri" ss:Size="11"${o ? ' ss:Bold="1"' : ""}${r ? ` ss:Color="${r}"` : ""}/>`, i && (p += `<Interior ss:Color="${i}" ss:Pattern="Solid"/>`), f && (p += `<NumberFormat ss:Format="${L(f)}"/>`), p + "</Style>";
}
function se(e) {
  const i = A((e || {}).border, "#CCCCCC"), r = A((e || {}).headerBg || (e || {}).headerSubtleBg, "#1E3A5F"), o = A((e || {}).headerText, "#FFFFFF"), a = A((e || {}).totalBg || (e || {}).totalBgStrong, "#E8EEF8"), c = A((e || {}).totalText || (e || {}).text, "#1A2B3C"), f = A((e || {}).surfaceBg || (e || {}).background, "#FFFFFF"), u = A((e || {}).textSec || (e || {}).text, "#333333"), p = A((e || {}).hierarchyBg || (e || {}).surfaceInset, "#F5F7FA"), n = "#,##0.##";
  return [
    '<Style ss:ID="Default"><Alignment ss:Vertical="Center"/><Font ss:FontName="Calibri" ss:Size="11"/></Style>',
    R("sHdr", { bg: r, fg: o, bold: !0, hAlign: "Center", wrap: !0, borderColor: i }),
    R("sHdrT", { bg: a, fg: c, bold: !0, hAlign: "Center", wrap: !0, borderColor: i }),
    R("sDtxt", { bg: f, fg: u, hAlign: "Left", borderColor: i }),
    R("sDnum", { bg: f, fg: u, hAlign: "Right", borderColor: i, numFmt: n }),
    R("sDhir", { bg: p, fg: u, hAlign: "Left", borderColor: i }),
    R("sTtxt", { bg: a, fg: c, bold: !0, hAlign: "Left", borderColor: i }),
    R("sTnum", { bg: a, fg: c, bold: !0, hAlign: "Right", borderColor: i, numFmt: n })
  ].join("");
}
function re(e, i, r) {
  return !e || !e.length ? "" : e.map(
    /** @param {any} [hg] @returns {any} */
    (o) => {
      let a = "", c = 1, f = 1;
      return o.headers.forEach(
        /** @param {any} [h] @returns {any} */
        (u) => {
          if (!u.column || U.has(u.column.id)) return;
          const p = u.colSpan || 1;
          if (u.isPlaceholder) {
            c += p;
            return;
          }
          const n = u.rowSpan || 1, t = typeof i == "function" ? i(u.column, c - 1) : $(u.column);
          let l = `ss:StyleID="${(typeof r == "function" ? r(u.column) : !1) ? "sHdrT" : "sHdr"}"`;
          c !== f && (l = `ss:Index="${c}" ` + l), p > 1 && (l += ` ss:MergeAcross="${p - 1}"`), n > 1 && (l += ` ss:MergeDown="${n - 1}"`), a += `<Cell ${l}><Data ss:Type="String">${L(t)}</Data></Cell>`, c += p, f = c;
        }
      ), `<Row>${a}</Row>`;
    }
  ).join("");
}
function le(e, i, r, o, a, c, f) {
  let u = "";
  return e.forEach(
    /** @param {any} [rowLike] @param {any} [rowIndex] @returns {any} */
    (p, n) => {
      const t = typeof c == "function" && c(p);
      let m = "";
      i.forEach(
        /** @param {any} [col] @returns {any} */
        (s) => {
          const l = typeof a == "function" && a(s), d = !l && typeof f == "function" && f(s), h = typeof r == "function" ? r(p, s, n) : k(p, s, n), g = typeof o == "function" ? o(p, s, n) : null, b = !l && typeof g == "number" && Number.isFinite(g);
          let x;
          l ? x = "sDhir" : t || d ? x = b ? "sTnum" : "sTtxt" : x = b ? "sDnum" : "sDtxt", b ? m += `<Cell ss:StyleID="${x}"><Data ss:Type="Number">${g}</Data></Cell>` : m += `<Cell ss:StyleID="${x}"><Data ss:Type="String">${L(String(h ?? ""))}</Data></Cell>`;
        }
      ), u += `<Row>${m}</Row>`;
    }
  ), u;
}
function fe({
  table: e = null,
  rows: i = null,
  columns: r = null,
  getHeaderLabel: o = null,
  isHeaderTotalCol: a = null,
  getCellValue: c = null,
  getCellRawValue: f = null,
  isHierarchyCol: u = null,
  isTotalRow: p = null,
  isTotalCol: n = null,
  themeColors: t = {},
  filename: m = "pivot.xls",
  sheetName: s = "Pivot"
} = {}) {
  const l = D(e, { columns: Array.isArray(r) ? r : void 0 }), d = Array.isArray(i) ? i : H(e, null), h = e && typeof e.getHeaderGroups == "function" ? e.getHeaderGroups() : [], g = se(t), b = l.map(
    /** @param {any} [col] @returns {any} */
    (N) => {
      const C = J(N);
      return C && C > 0 ? `<Column ss:Width="${Math.round(C * 0.75)}"/>` : '<Column ss:AutoFitWidth="1" ss:Width="60"/>';
    }
  ).join(""), x = re(h, o, a), S = le(d, l, c, f, u, p, n), F = h.length, E = F > 0 ? `<WorksheetOptions xmlns="urn:schemas-microsoft-com:office:excel"><FreezePanes/><FrozenNoSplit/><SplitHorizontal>${F}</SplitHorizontal><TopRowBottomPane>${F}</TopRowBottomPane></WorksheetOptions>` : "", T = `<?xml version="1.0"?>
<?mso-application progid="Excel.Sheet"?>
<Workbook xmlns="urn:schemas-microsoft-com:office:spreadsheet" xmlns:ss="urn:schemas-microsoft-com:office:spreadsheet" xmlns:x="urn:schemas-microsoft-com:office:excel"><Styles>${g}</Styles><Worksheet ss:Name="${L(s)}"><Table ss:DefaultRowHeight="18">${b}${x}${S}</Table>${E}</Worksheet></Workbook>`, _ = new Blob([T], { type: "application/vnd.ms-excel;charset=utf-8" }), B = String(m || "pivot.xls");
  return P.saveAs(_, /\.(xls|xlsx)$/i.test(B) ? B : B + ".xls"), { rows: d.length, columns: l.length };
}
async function ae({
  table: e = null,
  rows: i = null,
  columns: r = null,
  getHeaderLabel: o = null,
  getHeaderStack: a = null,
  getCellValue: c = null,
  getCellRawValue: f = null,
  filename: u = "pivot.xlsx",
  sheetName: p = "Pivot",
  xlsxLargeNumbers: n = void 0
} = {}) {
  const [t, { normalizeXlsxLargeNumbers: m, xlsxCellValue: s }] = await Promise.all([
    te(),
    import(
      /* webpackChunkName: "pivot-xlsx" */
      "./xlsxValues-GmwFvXML.js"
    )
  ]), l = m(n), d = D(e, { columns: Array.isArray(r) ? r : void 0 }), h = Array.isArray(i) ? i : H(e, null), g = d.map(
    /** @param {any} [column] @param {any} [columnIndex] @returns {any} */
    (v, w) => {
      const y = typeof o == "function" ? o(v, w) : $(v);
      return Math.max(String(y || "").length, 8);
    }
  ), b = d.map(
    /** @param {any} [column] @param {any} [columnIndex] @returns {any} */
    (v, w) => typeof o == "function" ? o(v, w) : $(v)
  ), x = Q(d, { getHeaderStack: a, getHeaderLabel: o }), S = x.rows.length > 0 ? x.rows.map(
    /** @param {any} p0 @returns {any} */
    ({ cells: v }) => {
      const w = Array(d.length).fill("");
      return v.forEach(
        /** @param {any} [cell] @returns {any} */
        (y) => {
          w[y.startIndex] = y.label;
        }
      ), w;
    }
  ) : [b], F = h.map(
    /** @param {any} [rowLike] @param {any} [rowIndex] @returns {any} */
    (v, w) => d.map(
      /** @param {any} [column] @param {any} [columnIndex] @returns {any} */
      (y, O) => {
        const z = typeof f == "function" ? f(v, y, w) : void 0, Y = z !== void 0 ? z : typeof c == "function" ? c(v, y, w) : k(v, y, w), V = s(Y, l) ?? "", q = String(V).length;
        return q > g[O] && (g[O] = q), V;
      }
    )
  ), E = t.utils.aoa_to_sheet([...S, ...F]), T = [];
  x.rows.forEach(
    /** @param {any} p0 @param {any} [rowIndex] @returns {any} */
    ({ cells: v }, w) => {
      v.forEach(
        /** @param {any} [cell] @returns {any} */
        (y) => {
          (y.colSpan > 1 || y.rowSpan > 1) && T.push({
            s: { r: w, c: y.startIndex },
            e: { r: w + y.rowSpan - 1, c: y.endIndex }
          });
        }
      );
    }
  ), T.length > 0 && (E["!merges"] = T), E["!cols"] = g.map(
    /** @param {any} [width] @returns {any} */
    (v) => ({ wch: Math.min(Math.max(v + 2, 8), 60) })
  );
  const _ = t.utils.book_new();
  t.utils.book_append_sheet(_, E, p);
  const B = t.write(_, { bookType: "xlsx", type: "array" }), N = new Blob([B], { type: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet" }), C = String(u || "pivot.xlsx"), K = /\.xlsx$/i.test(C) ? C : /\.xls$/i.test(C) ? C.replace(/\.xls$/i, ".xlsx") : `${C}.xlsx`;
  return P.saveAs(N, K || "pivot.xlsx"), { rows: h.length, columns: d.length };
}
function ie({
  table: e = null,
  rows: i = null,
  columns: r = null,
  getHeaderLabel: o = null,
  getCellValue: a = null,
  getCellRawValue: c = null,
  filename: f = "pivot.csv"
} = {}) {
  const u = D(e, { columns: Array.isArray(r) ? r : void 0 }), p = Array.isArray(i) ? i : H(e, null), n = u.map(
    /** @param {any} [column] @param {any} [columnIndex] @returns {any} */
    (d, h) => G(
      typeof o == "function" ? o(d, h) : $(d)
    )
  ), t = p.map(
    /** @param {any} [rowLike] @param {any} [rowIndex] @returns {any} */
    (d, h) => u.map(
      /** @param {any} [column] @param {any} [columnIndex] @returns {any} */
      (g, b) => {
        const x = typeof c == "function" ? c(d, g, h) : void 0, S = x !== void 0 ? x : typeof a == "function" ? a(d, g, h) : k(d, g, h);
        return G(S);
      }
    )
  ), m = [n, ...t].map((d) => d.join(",")).join(`\r
`), s = new Blob([`\uFEFF${m}`], { type: "text/csv;charset=utf-8" }), l = String(f || "pivot.csv");
  return P.saveAs(s, /\.csv$/i.test(l) ? l : `${l}.csv`), { rows: p.length, columns: u.length };
}
function pe(e, i) {
  const r = i.getHeaderGroups(), o = r[r.length - 1], a = (o && o.headers != null ? o.headers : []).filter(
    /** @param {any} [h] @returns {any} */
    (t) => !U.has(t.column.id) && !t.isPlaceholder
  ), c = a.length, f = [], u = [];
  r.forEach(
    /** @param {any} [hg] @param {any} [rowIdx] @returns {any} */
    (t, m) => {
      const s = new Array(c).fill("");
      let l = 0;
      t.headers.forEach(
        /** @param {any} [h] @returns {any} */
        (d) => {
          if (U.has(d.column.id)) return;
          const h = d.colSpan != null ? d.colSpan : 1;
          if (!d.isPlaceholder) {
            const g = $(d.column) || (typeof d.column.id == "string" ? d.column.id.replace(/^group_/, "").replace(/\|\|\|/g, " > ") : "");
            s[l] = g, h > 1 && m < r.length - 1 && u.push({ s: { r: m, c: l }, e: { r: m, c: l + h - 1 } });
          }
          l += h;
        }
      ), f.push(s);
    }
  );
  const p = a.map(
    /** @param {any} [h] @returns {any} */
    (t) => $(t.column).length || (t.column.id != null ? String(t.column.id).length : 0)
  ), n = e.map(
    /** @param {any} [rowLike] @param {any} [index] @returns {any} */
    (t, m) => a.map(
      /** @param {any} [h] @param {any} [ci] @returns {any} */
      (s, l) => {
        const d = k(t, s.column, m), h = String(d).length;
        return h > p[l] && (p[l] = h), d;
      }
    )
  );
  return {
    aoa: [...f, ...n],
    merges: u,
    wsCols: p.map(
      /** @param {any} [w] @returns {any} */
      (t) => ({ wch: Math.min(Math.max(t + 2, 8), 60) })
    ),
    headerRowCount: f.length
  };
}
async function de(e, i = "pivot.xlsx") {
  const r = await oe(), o = e && e.html ? e.html : "", a = r.read(o || "<table></table>", { type: "string" }), c = r.write(a, { bookType: "xlsx", type: "array" }), f = new Blob([c], { type: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet" }), u = String(i || "pivot.xlsx");
  P.saveAs(f, /\.xlsx$/i.test(u) ? u : `${u.replace(/\.xls$/i, "")}.xlsx`);
}
async function me(e, i, r = null, o = {}) {
  const a = H(e, r), c = D(e, o);
  return await ae({
    table: e,
    rows: a,
    columns: c,
    getHeaderLabel: o.getHeaderLabel,
    getHeaderStack: o.getHeaderStack,
    getCellValue: o.getCellValue,
    getCellRawValue: o.getCellRawValue,
    filename: o.filename || "pivot.xlsx",
    xlsxLargeNumbers: o.xlsxLargeNumbers
  }), { rows: a.length, columns: c.length, requestedRows: i || a.length };
}
async function he(e, i, r = null, o = {}) {
  const a = H(e, r), c = D(e, o);
  return ie({
    table: e,
    rows: a,
    columns: c,
    getHeaderLabel: o.getHeaderLabel,
    getCellValue: o.getCellValue,
    getCellRawValue: o.getCellRawValue,
    filename: o.filename || "pivot.csv"
  }), { rows: a.length, columns: c.length, requestedRows: i || a.length };
}
export {
  ie as buildCsvExport,
  pe as buildExportAoa,
  fe as buildSpreadsheetMlExport,
  ae as buildXlsxExport,
  de as downloadHtmlTableAsExcel,
  me as exportPivotTable,
  he as exportPivotTableCsv
};
