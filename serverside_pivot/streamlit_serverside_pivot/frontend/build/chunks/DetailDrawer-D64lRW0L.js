import { x as t } from "./index-BnjNEZbf.js";
import "./charts-DthW1Q8W.js";
import { D as s } from "./DetailSurfaceContent-BXLnaeGZ.js";
function l({
  detailState: o,
  onClose: i,
  onPageChange: a,
  onSort: e,
  onFilter: n,
  theme: r,
  height: x = 320
}) {
  return o ? /* @__PURE__ */ t.jsx("div", { style: {
    position: "absolute",
    left: 0,
    right: 0,
    bottom: 0,
    height: `${Math.max(220, Number(x) || 320)}px`,
    borderTop: `1px solid ${r.border}`,
    background: r.surfaceBg || r.background,
    zIndex: 85,
    boxShadow: "0 -10px 24px rgba(15,23,42,0.12)",
    overflow: "hidden"
  }, children: /* @__PURE__ */ t.jsx(
    s,
    {
      detailState: o,
      onClose: i,
      onPageChange: a,
      onSort: e,
      onFilter: n,
      theme: r
    }
  ) }) : null;
}
export {
  l as default
};
