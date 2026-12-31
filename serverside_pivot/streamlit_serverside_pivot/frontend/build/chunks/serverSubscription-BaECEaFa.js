import { c as p, S as w, a as g, g as F } from "./index-BnjNEZbf.js";
const N = 1e3;
class L {
  constructor(t, e) {
    this.apply = t, this.resync = e, this.id = null, this.seq = 0, this.early = /* @__PURE__ */ new Map(), this.beat = null, this.timer = null;
  }
  /** The number of the last frame that was applied. */
  get applied() {
    return this.seq;
  }
  /** Start with another subscription, or with none. */
  reset(t) {
    this.id = t, this.seq = 0, this.forget();
  }
  take(t) {
    if (t.subscriptionId && this.id && t.subscriptionId !== this.id) return;
    const { type: e, seq: s, baseSeq: i } = t;
    if (typeof s != "number") {
      this.apply(t);
      return;
    }
    (e === "SNAPSHOT" ? s > this.seq : e === "PATCH" && i === this.seq) ? this.show(t, s) : e === "PATCH" && typeof i == "number" && i > this.seq ? this.early.set(i, t) : e === "HEARTBEAT" && s >= this.seq && (this.beat = t), this.goOn();
  }
  show(t, e) {
    this.seq = e, this.apply(t);
  }
  goOn() {
    let t = this.early.get(this.seq);
    for (; t; )
      this.early.delete(this.seq), this.show(t, t.seq), t = this.early.get(this.seq);
    this.early.forEach((s, i) => {
      i < this.seq && this.early.delete(i);
    });
    const { beat: e } = this;
    e && e.seq <= this.seq && (this.beat = null, e.seq === this.seq && this.apply(e)), this.early.size === 0 && !this.beat ? (this.timer && clearTimeout(this.timer), this.timer = null) : this.timer || (this.timer = setTimeout(() => {
      this.timer = null, this.resync();
    }, N));
  }
  forget() {
    this.early.clear(), this.beat = null, this.timer && clearTimeout(this.timer), this.timer = null;
  }
}
const R = 1e3, E = 2e3, I = 15e3, k = 3e4, y = 15e3, D = 2e3, T = "visible_reload", A = "[]";
class u extends Error {
  constructor(t, e) {
    super(e), this.status = t;
  }
}
const M = (r) => r instanceof u && r.status >= 400 && r.status < 500 && ![408, 410, 425, 429].includes(r.status), B = (r) => r instanceof u && r.status === 410, x = (r) => (r == null ? void 0 : r.name) === "AbortError", O = (r) => r instanceof Error ? r.message : String(r);
async function _(r) {
  let t;
  try {
    const e = await r.json();
    t = [e.message, e.detail, e.error].find((s) => typeof s == "string" && s);
  } catch {
  }
  return new u(r.status, typeof t == "string" ? t : `HTTP ${r.status}`);
}
function z(r) {
  const t = F(r.valConfigs);
  return {
    rowFields: r.rowFields,
    colFields: r.colFields,
    valConfigs: r.valConfigs.map((e, s) => ({
      id: t[s],
      field: e.field,
      agg: e.agg || "sum",
      label: e.label || null,
      weightField: e.weightField || null,
      orderBy: e.orderBy || null,
      percentile: e.percentile ?? null,
      windowFn: e.windowFn || null,
      formula: e.formula || null,
      formulaRef: e.formulaRef || null,
      formulaScope: e.formulaScope || null,
      format: e.format || null
    })),
    customDimensions: r.customDimensions || [],
    groupAllowUnbalanced: !!r.groupAllowUnbalanced,
    unbalancedValues: r.unbalancedValues || null,
    showRowTotals: r.showRowTotals !== !1,
    filters: r.filters || {},
    sorting: r.sorting || [],
    expanded: r.expanded || {}
  };
}
const m = (r) => r.frame || r;
class H {
  constructor(t, e, s) {
    this.store = t, this.kind = e, this.latest = s, this.closed = !1, this.off = !1, this.id = null, this.turn = 0, this.opening = !1, this.failures = 0, this.forgotten = { at: 0, times: 0 }, this.heard = p(), this.commands = new AbortController(), this.stream = null, this.timers = /* @__PURE__ */ new Map(), this.acking = !1, this.acked = 0, this.told = { view: "", versions: "" }, this.telling = !1, this.compared = null, this.looked = !1, this.next = null, this.seen = {}, this.reading = null, this.readAgainAt = 0, this.structure = 0, this.uncovered = /* @__PURE__ */ new Map(), this.wake = () => {
      this.closed || this.off || typeof document < "u" && document.hidden || (this.timers.has("open") ? (this.cancel("open"), this.open()) : this.kind === "dash" ? this.timers.has("poll") && this.poll(0) : this.id && this.silence() > I / 2 && this.fail(new Error("The connection was lost"), !0));
    }, this.look = () => {
      this.looked || (this.looked = !0, Promise.resolve().then(() => {
        this.looked = !1, !this.closed && this.id && !this.store.isHeld() && this.compared !== this.store.wantedBaseline() && this.tell("Compare");
      }));
    }, this.syncCadence = () => {
      const { cadenceMs: n } = this.store.getStatus();
      this.closed || this.kind !== "sse" || !this.id || n === this.cadence || (this.cadence = n, this.command("set_cadence", { subscriptionId: this.id, cadenceMs: n }).catch((o) => this.report("Cadence", o)));
    }, this.order = new L((n) => this.show(n), () => this.tell("Viewport sync")), this.cadence = t.getStatus().cadenceMs, this.table = this.context.table, this.accepted = this.options();
    const i = (n) => () => {
      t.patchStatus({ lastError: null }), n();
    };
    t.setControlHandlers({
      setCadence: this.syncCadence,
      pause: i(() => this.control("pause", "Pause")),
      resume: i(() => this.control("resume", "Resume")),
      freeze: i(() => this.control("freeze", "Freeze")),
      unfreeze: i(() => this.control("unfreeze", "Unfreeze")),
      captureBaseline: (n) => i(() => this.captureBaseline(n))(),
      selectBaseline: (n) => i(() => {
        t.patchStatus({ chosenBaseline: n }), (this.compared !== t.wantedBaseline() || !this.id) && this.tell("Select baseline");
      })(),
      setSortLock: i(() => this.tell("Sort lock")),
      setChangedOnly: i(() => this.tell("Changed only")),
      modifyViewport: () => this.tell("Viewport sync"),
      reconnect: () => this.reopen()
    }), this.unlisten = t.subscribeStatus(this.look), typeof window < "u" && window.addEventListener && (["online", "pageshow"].forEach((n) => window.addEventListener(n, this.wake)), document.addEventListener("visibilitychange", this.wake)), this.open();
  }
  close() {
    this.leave(), this.closed = !0, this.unlisten(), this.commands.abort(), this.store.setControlHandlers({}), typeof window < "u" && window.removeEventListener && (["online", "pageshow"].forEach((t) => window.removeEventListener(t, this.wake)), document.removeEventListener("visibilitychange", this.wake));
  }
  /* ------------------------------------------------------------ requests */
  get context() {
    return this.latest().queryContext;
  }
  get config() {
    return this.latest().streamingConfig || {};
  }
  send(t, e, s, i) {
    return fetch(t, {
      method: "POST",
      headers: { "Content-Type": "application/json", ...i ? { Accept: i } : {}, ...this.config.headers || {} },
      // A request names the pivot it comes from: a Dash application can have several.
      body: JSON.stringify({ pivotId: this.latest().pivotId, table: this.table, ...e }),
      credentials: "same-origin",
      ...s
    });
  }
  get endpoint() {
    return this.kind === "sse" ? this.config.subscriptionEndpoint || "/v1/runtime/subscription" : this.config.dashEndpoint || "/_serverside_pivot/subscription";
  }
  /** Send a command. An answer that does not come counts as a lost connection. */
  async command(t, e, s) {
    let i;
    const n = new Promise((o, a) => {
      i = setTimeout(() => a(new Error("The server does not answer")), k);
    });
    try {
      const o = await Promise.race([
        this.send(this.endpoint, { action: t, payload: e, ...s ? { state: s } : {} }, { signal: this.commands.signal }),
        n
      ]);
      if (!o.ok) throw await _(o);
      return await o.json();
    } finally {
      clearTimeout(i);
    }
  }
  after(t, e, s) {
    this.cancel(t), this.timers.set(t, setTimeout(() => {
      this.timers.delete(t), this.closed || s();
    }, e));
  }
  cancel(t) {
    const e = this.timers.get(t);
    e !== void 0 && clearTimeout(e), this.timers.delete(t);
  }
  /* ----------------------------------------------------- opening, ending */
  /** The rows are there, or the host does not tell them. */
  get ready() {
    var s;
    const { queryContext: t, transitionInFlight: e } = this.latest();
    return !e && (t.screen === void 0 || !!((s = t.screen) != null && s.complete));
  }
  open() {
    if (this.closed || this.off || this.id || this.opening || this.timers.has("open") || !this.ready) return;
    this.opening = !0;
    const t = ++this.turn, { store: e } = this;
    e.getStatus().connectionStatus !== "error" && e.patchStatus({ connectionStatus: "connecting" }), this.order.reset(null), this.acked = 0, this.table = this.context.table, this.cadence = e.getStatus().cadenceMs;
    const s = this.view(), { start: i } = e.getStatus(), n = {
      action: "subscribe",
      state: this.state(),
      payload: { ...this.payload(), ...this.latest().defaultBaseline === w ? { startBaseline: (i == null ? void 0 : i.id) ?? !0 } : {} }
    };
    this.compared = e.wantedBaseline();
    const o = (a) => {
      this.opening = !1, this.id = a.subscriptionId || null, this.order.reset(this.id), this.told = s, this.accepted = this.options(), this.syncCadence(), this.take(a), this.tellIfNew(), this.readRows();
    };
    (this.kind === "sse" ? this.listen(t, n, o) : this.startPolling(t, n, o)).catch((a) => {
      t !== this.turn || this.closed || (this.opening = !1, this.fail(a, !0));
    });
  }
  /** Leave the subscription. What it showed stays on the screen. */
  leave() {
    var e;
    this.turn += 1, this.opening = this.telling = !1, this.next = this.reading = null, this.verdict = void 0, this.timers.forEach((s) => clearTimeout(s)), this.timers.clear(), (e = this.stream) == null || e.abort(), this.stream = null, this.order.reset(null);
    const { id: t } = this;
    this.id = null, t && this.send(this.endpoint, { action: "unsubscribe", payload: { subscriptionId: t } }, { keepalive: !0 }).catch(() => {
    });
  }
  /** Subscribe anew, at once or after ``ms``. */
  reopen(t = 0) {
    if (!this.closed) {
      if (this.leave(), t > 0) {
        this.after("open", t, () => this.open()), this.watchRows();
        return;
      }
      this.off = !1, this.failures = 0, this.store.patchStatus({ connectionStatus: "connecting", lastError: null }), this.open();
    }
  }
  /** The connection does not work. ``anew``: the subscription went with it. */
  fail(t, e) {
    if (this.closed || x(t)) return;
    const { store: s } = this;
    if (t instanceof u && (t.status === 401 || t.status === 403)) {
      this.revoke(t.message);
      return;
    }
    if (B(t) && this.recover()) return;
    if (M(t)) {
      this.refuse(t.message);
      return;
    }
    s.patchStatus({ connectionStatus: "error", lastError: O(t) }), this.watchRows();
    const i = Math.min(y, 1e3 * 2 ** this.failures);
    this.failures += 1, e ? this.reopen(i) : this.poll(i);
  }
  /** The server does not keep this view up to date. It is not asked again: the table shows its normal answers. */
  refuse(t) {
    const { store: e } = this, s = !!this.id;
    this.leave(), this.off = !0, e.endStream(), e.patchStatus({
      connectionStatus: "refused",
      lastError: t,
      subscriptionId: null,
      mode: null,
      message: null,
      freshness: null,
      paused: !1,
      frozenSnapshotId: null,
      frozenRevision: null,
      bufferedUpdates: 0
    }), s && e.requestRefresh();
  }
  revoke(t) {
    this.leave(), this.off = !0, this.store.endStream(), this.store.ingestFrame({ type: "AUTH_REVOKED", reason: t });
  }
  /**
   * A pinned baseline or a frozen snapshot expired on the server: forget it and subscribe without it. The answer to
   * a subscription that had neither of them is a failure like any other.
   */
  recover() {
    const { store: t } = this, { chosenBaseline: e, frozenSnapshotId: s } = t.getStatus();
    return (!e || e === w) && !s ? !1 : (this.leave(), t.patchStatus({
      chosenBaseline: this.latest().defaultBaseline ?? null,
      activeBaselineId: null,
      activeBaselineLabel: null,
      frozenSnapshotId: null,
      frozenRevision: null,
      paused: !1,
      connectionStatus: "connecting",
      lastError: null
    }), this.refreshBaselines(), this.open(), !0);
  }
  silence() {
    const t = p();
    return Math.max(t.at - this.heard.at, t.tick - this.heard.tick);
  }
  /* ---------------------------------------------------------- transports */
  /** Read an event stream until it ends. */
  async listen(t, e, s) {
    const i = this.stream = new AbortController(), n = () => {
      this.heard = p(), this.after("silence", I, () => {
        this.opening = !1, this.fail(new Error("The connection was lost"), !0);
      });
    };
    n();
    const o = await this.send(
      this.config.streamEndpoint || "/v1/runtime/stream",
      e,
      { signal: i.signal },
      "text/event-stream"
    );
    if (t !== this.turn) return;
    if (!o.ok) throw await _(o);
    if (!o.body) throw new Error("The stream is empty");
    const a = o.body.getReader(), l = new TextDecoder();
    let c = "", h = !0;
    for (; ; ) {
      const { done: f, value: C } = await a.read();
      if (t !== this.turn || this.closed) {
        a.cancel().catch(() => {
        });
        return;
      }
      if (f) throw new Error("The connection was lost");
      n(), c += l.decode(C, { stream: !0 });
      const S = c.split(/\r?\n\r?\n/);
      c = S.pop() || "";
      for (const q of S) {
        const b = q.split(/\r?\n/).filter((v) => v.startsWith("data:")).map((v) => v.slice(5).trim());
        let d = null;
        try {
          b.length > 0 && (d = JSON.parse(b.join(`
`)));
        } catch {
        }
        d && t === this.turn && (h && d.subscriptionId && d.type !== "INVALIDATE" ? (h = !1, s(d), this.refreshBaselines()) : this.take(d));
      }
    }
  }
  async startPolling(t, e, s) {
    const i = m(await this.command(e.action, e.payload, e.state));
    if (t !== this.turn || this.closed) {
      i.subscriptionId && this.send(this.endpoint, { action: "unsubscribe", payload: { subscriptionId: i.subscriptionId } }, { keepalive: !0 }).catch(() => {
      });
      return;
    }
    s(i), t === this.turn && (this.refreshBaselines(), this.poll());
  }
  poll(t = Math.max(80, this.store.getStatus().cadenceMs || 250)) {
    this.after("poll", t, async () => {
      const { turn: e } = this;
      if (this.latest().transitionInFlight) {
        this.poll();
        return;
      }
      try {
        const s = await this.command("poll", {
          subscriptionId: this.id,
          ackSeq: this.order.applied,
          serverEpochId: this.store.getStatus().serverEpochId
        });
        if (e !== this.turn || this.closed) return;
        this.take(m(s)), e === this.turn && this.poll();
      } catch (s) {
        e === this.turn && this.fail(s, !1);
      }
    });
  }
  /* -------------------------------------------------------------- frames */
  take(t) {
    if (!(this.closed || !t || typeof t != "object" || !(!t.subscriptionId || !this.id || t.subscriptionId === this.id)))
      if (t.type === "AUTH_REVOKED")
        this.revoke(t.message || t.reason);
      else if (t.type === "INVALIDATE") {
        this.store.patchStatus({ connectionStatus: "resyncing" });
        const s = Date.now(), i = s - this.forgotten.at < 2 * y ? this.forgotten.times + 1 : 0;
        this.forgotten = { at: s, times: i }, this.reopen(i ? Math.min(y, 500 * 2 ** i) : 1);
      } else t.type === "ERROR" ? this.fail(new Error(t.message || t.error || t.reason || "Streaming error"), this.kind === "sse") : (t.type === "SNAPSHOT" || t.type === "PATCH" || t.type === "HEARTBEAT") && this.order.take(t);
  }
  /** Show a frame whose turn it is. */
  show(t) {
    const { screen: e } = this.context;
    this.store.ingestFrame(t), this.ageRows(), this.store.getStatus().connectionStatus === "live" && (this.failures = 0), t.type !== "HEARTBEAT" && this.acknowledge(), t.rowsCurrent !== void 0 && (this.verdict = t.rowsCurrent);
    const s = t.structureRevision ?? this.structure;
    e === void 0 && this.structure && s > this.structure && (this.verdict = !1), this.structure = s, this.watchRows(), this.readRows();
  }
  /** Tell an event stream what was applied, one message at a time. Polling says it with every question. */
  acknowledge() {
    const t = this.order.applied;
    if (this.kind !== "sse" || !this.id || this.acking || t <= this.acked) return;
    const { turn: e } = this;
    this.acking = !0, this.command("ack", { subscriptionId: this.id, seq: t }).catch(() => {
    }).then(() => {
      this.acking = !1, !(e !== this.turn || this.closed) && (this.acked = t, this.acknowledge());
    });
  }
  /* ------------------------------------------------ the rows on the screen */
  options() {
    const { chosenBaseline: t, sortLock: e, changedOnly: s } = this.store.getStatus();
    return { chosenBaseline: t, sortLock: e, changedOnly: s };
  }
  state() {
    const t = this.context;
    return t.state || z(t);
  }
  /** The canonical keys of the rows on the screen. A tree or a report has rows of its own, which have none. */
  keys() {
    const { screen: t, rowsAreGroups: e } = this.context;
    return t && e !== !1 && t.rowKeys.every(Boolean) ? t.rowKeys.slice(0, D) : [];
  }
  payload() {
    const t = this.context, e = this.store.getStatus(), { screen: s } = t, i = ((s == null ? void 0 : s.versions) || []).map((o) => this.store.getReadMark(o)), n = this.id && i.length > 0 && i.every((o) => (o == null ? void 0 : o.subscriptionId) === this.id);
    return {
      startRow: s ? s.startRow : t.viewportStart ?? 0,
      endRow: s ? s.startRow + Math.max(1, s.rowKeys.length) - 1 : t.viewportEnd ?? 100,
      layoutMode: t.layoutMode,
      baselineId: this.store.wantedBaseline(),
      sortMode: e.sortLock === "in_place" ? "in_place" : "live_sort",
      changedOnly: e.changedOnly,
      cadenceMs: e.cadenceMs,
      ...s ? {
        rowKeys: this.keys(),
        rowCount: s.rowCount ?? void 0,
        rowsRevision: n ? Math.min(...i.map((o) => (o == null ? void 0 : o.changedRevision) ?? 0)) : void 0,
        rowsTogether: s.versions.length === 1
      } : {}
    };
  }
  /** The rows on the screen and what they depend on, to tell whether the server knows them. */
  view() {
    const { screen: t, expanded: e, layoutMode: s, viewportStart: i, viewportEnd: n } = this.context;
    return {
      view: JSON.stringify([
        e,
        s,
        t ? [t.startRow, t.rowCount, t.rowKeys] : [i, n]
      ]),
      versions: t ? t.versions.join() : ""
    };
  }
  changed() {
    if (this.closed) return;
    const { queryContext: t, transitionInFlight: e } = this.latest(), { screen: s, expanded: i, layoutMode: n } = t, { seen: o } = this;
    if (s && o.screen === s && o.expanded === i && o.layout === n && o.moving === e) return;
    if (this.seen = { screen: s, expanded: i, layout: n, moving: e }, !this.id) {
      this.open();
      return;
    }
    if (this.ageRows(), this.watchRows(), !this.ready) return;
    const { reading: a } = this;
    a && s && s.versions.every((l) => l > a.after) && this.endReading(), this.tellIfNew(), this.readRows();
  }
  /** Tell the server which rows are on the screen, unless it knows them and found them right. */
  tellIfNew() {
    const t = this.view(), { told: e, store: s } = this;
    if (t.view === e.view && (t.versions === e.versions || this.verdict === !0)) return;
    const i = s.getStatus();
    i.paused && !i.frozenSnapshotId && this.context.screen && this.keys().every((n) => s.covers(n) || n === A) || this.tell("Viewport sync");
  }
  /** Send the rows on the screen with the options of the bar: one command at a time, then the newest. */
  tell(t) {
    if (this.store.getStatus().connectionStatus === "refused" && this.reopen(), this.closed || !this.id) return;
    if (this.telling || !this.ready) {
      this.telling ? this.next = t : t !== "Viewport sync" && (this.told = { view: "", versions: "" });
      return;
    }
    const { turn: e, store: s } = this, i = this.options();
    this.cancel("tell"), this.telling = !0, this.next = null, this.told = this.view();
    const n = this.compared;
    this.compared = s.wantedBaseline(), this.command("modify_viewport", { ...this.payload(), subscriptionId: this.id }, this.state()).then((o) => {
      e !== this.turn || this.closed || (this.accepted = i, this.telling = this.next !== null, this.take(m(o)));
    }).catch((o) => {
      if (e !== this.turn || this.closed) return;
      const a = M(o);
      (a || t !== "Viewport sync") && this.report(t, o), e === this.turn && (a ? (s.patchStatus(this.accepted), s.wantedBaseline() === w && n !== w && s.patchStatus({ chosenBaseline: null }), this.compared = s.wantedBaseline()) : this.after("tell", E, () => this.tell(t)));
    }).then(() => {
      e !== this.turn || this.closed || (this.telling = !1, this.next ? this.tell(this.next) : this.timers.has("tell") || this.tellIfNew(), this.readRows());
    });
  }
  /**
   * Have the grid read its rows again if the server said that they are not the right ones: at once, then not more
   * often than every two seconds, and not while it takes longer than half the time.
   */
  readRows() {
    const { screen: t } = this.context;
    if (this.verdict !== !1 || !this.id || this.reading || this.telling || this.store.isHeld() || t !== void 0 && !this.ready) return;
    const e = this.readAgainAt - Date.now();
    if (e > 0) {
      this.timers.has("read") || this.after("read", e, () => this.readRows());
      return;
    }
    this.reading = { startedAt: Date.now(), after: Math.max(0, ...(t == null ? void 0 : t.versions) || []) }, this.store.readRows() ? t === void 0 ? (this.verdict = void 0, this.endReading()) : this.after("read", k, () => {
      this.reading = null, this.readRows();
    }) : (this.reading = null, this.after("read", 250, () => this.readRows()));
  }
  endReading() {
    if (!this.reading) return;
    const { startedAt: t } = this.reading;
    this.readAgainAt = t + Math.max(E, 2 * (Date.now() - t)), this.reading = null, this.cancel("read");
  }
  /**
   * The age of rows that the grid reads itself is that of the oldest answer on the screen. An answer is as old as the
   * view was when it was asked for, or as the view is now if nothing changed since. Nobody knows the age of the rows
   * that were there before the subscription.
   */
  ageRows() {
    var c;
    const { store: t } = this, { mode: e, freshness: s, changedRevision: i } = t.getStatus(), n = t.getToldFreshness(), o = (((c = this.context.screen) == null ? void 0 : c.versions) || []).map((h) => t.getReadMark(h));
    if (e !== T || !n || n.state === "stopped" || o.length === 0) return;
    const a = p();
    let l = n;
    for (const h of o) {
      const f = (h == null ? void 0 : h.subscriptionId) === this.id;
      if (!h || !f && !s) return;
      f && h.changedRevision >= i && g(n, a) < g(h.asOf, a) && (h.asOf = n), g(h.asOf, a) > g(l, a) && (l = h.asOf);
    }
    t.patchStatus({ freshness: { ...l, state: "refreshed", maxStalenessMs: n.maxStalenessMs } });
  }
  /** Mark the rows on the screen that the live view has not covered for a while. */
  watchRows() {
    const { store: t } = this, { mode: e, changedOnly: s, connectionStatus: i } = t.getStatus(), n = Date.now(), o = /* @__PURE__ */ new Map(), a = /* @__PURE__ */ new Set();
    let l = 1 / 0;
    this.id && i === "live" && e && e !== T && !s && this.keys().forEach((c) => {
      if (c === A || t.covers(c)) return;
      const h = this.uncovered.get(c) ?? n;
      o.set(c, h), n - h >= R ? a.add(c) : l = Math.min(l, h + R);
    }), this.uncovered = o, t.setLateRows(a), l < 1 / 0 ? this.after("late", l - n, () => this.watchRows()) : this.cancel("late");
  }
  /* ------------------------------------------------------------ controls */
  /** Say why a command failed. What the viewer had stays. */
  report(t, e) {
    if (!(this.closed || x(e))) {
      if (e instanceof u && (e.status === 401 || e.status === 403)) {
        this.revoke(e.message);
        return;
      }
      B(e) && this.recover() || this.store.patchStatus({ lastError: `${t} failed: ${O(e)}` });
    }
  }
  control(t, e) {
    if (!this.id) return;
    const { turn: s } = this;
    this.command(t, { subscriptionId: this.id }).then((i) => {
      s === this.turn && (this.take(m(i)), this.tellIfNew());
    }).catch((i) => {
      s === this.turn && this.report(e, i);
    });
  }
  captureBaseline(t) {
    this.command("capture_baseline", { label: t }).then(async (e) => {
      await this.refreshBaselines();
      const s = e.snapshot || e, i = String(s.snapshotId || s.snapshot_id || s.baselineId || "");
      !i || this.closed || (this.store.patchStatus({ chosenBaseline: i }), this.id ? this.tell("Capture baseline") : this.open());
    }).catch((e) => this.report("Capture baseline", e));
  }
  async refreshBaselines() {
    try {
      const t = await this.command("list_baselines", {}), e = [t.snapshots, t.baselines].find(Array.isArray);
      if (!e || this.closed) return;
      this.store.patchStatus({
        baselines: e.map((s) => ({
          snapshotId: String(s.snapshotId || s.snapshot_id || s.baselineId || ""),
          label: String(s.label || ""),
          kind: s.kind === "freeze_snapshot" ? "freeze_snapshot" : "baseline",
          sourceRevision: Number(s.sourceRevision ?? s.source_revision ?? 0),
          strategy: typeof s.strategy == "string" ? s.strategy : void 0,
          createdAt: Number(s.createdAt ?? s.created_at ?? Date.now()),
          immutableVerified: !!(s.immutableVerified ?? s.immutable_verified ?? !0)
        }))
      });
    } catch {
    }
  }
}
const P = (r, t, e) => new H(r, t, e);
export {
  R as LATE_ROW_MS,
  E as READ_ROWS_MS,
  I as SILENT_MS,
  P as connectToServer
};
