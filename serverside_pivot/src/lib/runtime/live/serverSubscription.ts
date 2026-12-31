/**
 * The live view that a server keeps up to date for one table: over an event stream (FastAPI) or by polling (Dash).
 *
 * The grid reads its rows by itself. The live view gives the figures for them: it is told which rows are on the screen,
 * and it says when they are not the right ones any more, so that the grid reads them again.
 */
import { getServerMeasureIds } from '../../utils/measureIdentity';
import { START, type ProtocolV2Frame, type StreamingConfig, type SubscriptionStatusSnapshot } from '../streamingTypes';
import type { SubscriptionQueryContext, ViewportSubscriptionStore } from '../useViewportSubscriptionStore';
import { ageOf, clocks, type Clocks } from './freshness';
import { FrameOrder } from './frames';

export type ServerKind = 'sse' | 'dash';

/** What the table asks for now. */
export interface ServerInputs {
    readonly pivotId?: unknown;
    readonly streamingConfig?: StreamingConfig | null;
    readonly queryContext: SubscriptionQueryContext;
    readonly transitionInFlight: boolean;
    /** What the view is compared with if nobody chose anything: its start, or nothing. */
    readonly defaultBaseline?: string | null;
}

export interface ServerConnection {
    /** The table may show other rows now. */
    changed(): void;
    close(): void;
}

/** A row that the live view has not covered for this long is marked: what it shows is not live. */
export const LATE_ROW_MS = 1000;
/** Least time from the start of one read of the rows to the next. */
export const READ_ROWS_MS = 2000;
/** The server sends a message at least every five seconds: a stream that says nothing for this long is dead. */
export const SILENT_MS = 15_000;
const ANSWER_MS = 30_000;
const MOST_RETRY_MS = 15_000;
const MOST_ROWS = 2000;
const RELOAD = 'visible_reload';
const GRAND_TOTAL = '[]';

type Timer = ReturnType<typeof setTimeout>;
type TimerName = 'open' | 'poll' | 'silence' | 'tell' | 'late' | 'read';
type Row = Record<string, unknown>;
type Options = Pick<SubscriptionStatusSnapshot, 'chosenBaseline' | 'sortLock' | 'changedOnly'>;

class ServerFailure extends Error {
    public constructor(public readonly status: number, message: string) {
        super(message);
    }
}

/** An answer that stays the same however often the question is asked. */
const isRefusal = (error: unknown): error is ServerFailure => (
    error instanceof ServerFailure && error.status >= 400 && error.status < 500 && ![408, 410, 425, 429].includes(error.status)
);
const isExpired = (error: unknown): boolean => error instanceof ServerFailure && error.status === 410;
const isAbort = (error: unknown): boolean => (error as Error | null)?.name === 'AbortError';
const textOf = (error: unknown): string => (error instanceof Error ? error.message : String(error));

async function failureOf(response: Response): Promise<ServerFailure> {
    let told: unknown;
    try {
        const body = await response.json() as { message?: unknown; detail?: unknown; error?: unknown };
        told = [body.message, body.detail, body.error].find((part) => typeof part === 'string' && part);
    } catch {
        // The answer has no text for the viewer.
    }
    return new ServerFailure(response.status, typeof told === 'string' ? told : `HTTP ${response.status}`);
}

/** The state of a view, for a host that does not give the whole state of its table. */
function stateOf(ctx: SubscriptionQueryContext): Row {
    const measureIds = getServerMeasureIds(ctx.valConfigs);
    return {
        rowFields: ctx.rowFields,
        colFields: ctx.colFields,
        valConfigs: ctx.valConfigs.map((v, index) => ({
            id: measureIds[index],
            field: v.field,
            agg: v.agg || 'sum',
            label: v.label || null,
            weightField: v.weightField || null,
            orderBy: v.orderBy || null,
            percentile: v.percentile ?? null,
            windowFn: v.windowFn || null,
            formula: v.formula || null,
            formulaRef: v.formulaRef || null,
            formulaScope: v.formulaScope || null,
            format: v.format || null,
        })),
        customDimensions: ctx.customDimensions || [],
        groupAllowUnbalanced: Boolean(ctx.groupAllowUnbalanced),
        unbalancedValues: ctx.unbalancedValues || null,
        showRowTotals: ctx.showRowTotals !== false,
        filters: ctx.filters || {},
        sorting: ctx.sorting || [],
        expanded: ctx.expanded || {},
    };
}

const frameOf = (answer: Row): ProtocolV2Frame => (answer.frame || answer) as unknown as ProtocolV2Frame;

class ServerSubscription implements ServerConnection {
    private closed = false;
    /** Refused, or the right to it is gone: nothing is asked until the viewer does something. */
    private off = false;
    private id: string | null = null;
    /** Counts the subscriptions, so that nothing that belongs to an earlier one goes on. */
    private turn = 0;
    private opening = false;
    private failures = 0;
    private forgotten = { at: 0, times: 0 };
    private table: string;
    private heard: Clocks = clocks();
    private readonly commands = new AbortController();
    private stream: AbortController | null = null;
    private readonly timers = new Map<TimerName, Timer>();
    private readonly order: FrameOrder;
    private cadence: number;
    private acking = false;
    private acked = 0;

    /** What the server was told of the screen last. */
    private told: { view: string; versions: string } = { view: '', versions: '' };
    private telling = false;
    /** What the server was last asked to compare the view with. */
    private compared: string | null = null;
    private looked = false;
    private readonly unlisten: () => void;
    /** The command to send once the one in flight is answered. */
    private next: string | null = null;
    private accepted: Options;
    private seen: { screen?: unknown; expanded?: unknown; layout?: unknown; moving?: boolean } = {};

    private verdict: boolean | undefined;
    private reading: { startedAt: number; after: number } | null = null;
    private readAgainAt = 0;
    private structure = 0;
    private uncovered = new Map<string, number>();

    public constructor(
        private readonly store: ViewportSubscriptionStore,
        private readonly kind: ServerKind,
        private readonly latest: () => ServerInputs,
    ) {
        this.order = new FrameOrder((frame) => this.show(frame), () => this.tell('Viewport sync'));
        this.cadence = store.getStatus().cadenceMs;
        this.table = this.context.table;
        this.accepted = this.options();
        const act = (run: () => void) => () => {
            store.patchStatus({ lastError: null });
            run();
        };
        store.setControlHandlers({
            setCadence: this.syncCadence,
            pause: act(() => this.control('pause', 'Pause')),
            resume: act(() => this.control('resume', 'Resume')),
            freeze: act(() => this.control('freeze', 'Freeze')),
            unfreeze: act(() => this.control('unfreeze', 'Unfreeze')),
            captureBaseline: (label) => act(() => this.captureBaseline(label))(),
            selectBaseline: (baselineId) => act(() => {
                store.patchStatus({ chosenBaseline: baselineId });
                if (this.compared !== store.wantedBaseline() || !this.id) this.tell('Select baseline');
            })(),
            setSortLock: act(() => this.tell('Sort lock')),
            setChangedOnly: act(() => this.tell('Changed only')),
            modifyViewport: () => this.tell('Viewport sync'),
            reconnect: () => this.reopen(),
        });
        this.unlisten = store.subscribeStatus(this.look);
        if (typeof window !== 'undefined' && window.addEventListener) {
            ['online', 'pageshow'].forEach((name) => window.addEventListener(name, this.wake));
            document.addEventListener('visibilitychange', this.wake);
        }
        this.open();
    }

    public close(): void {
        this.leave();
        this.closed = true;
        this.unlisten();
        this.commands.abort();
        this.store.setControlHandlers({});
        if (typeof window !== 'undefined' && window.removeEventListener) {
            ['online', 'pageshow'].forEach((name) => window.removeEventListener(name, this.wake));
            document.removeEventListener('visibilitychange', this.wake);
        }
    }

    /* ------------------------------------------------------------ requests */

    private get context(): SubscriptionQueryContext {
        return this.latest().queryContext;
    }

    private get config(): StreamingConfig {
        return this.latest().streamingConfig || {};
    }

    private send(url: string, body: Row, options: RequestInit, accept?: string): Promise<Response> {
        return fetch(url, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json', ...(accept ? { Accept: accept } : {}), ...(this.config.headers || {}) },
            // A request names the pivot it comes from: a Dash application can have several.
            body: JSON.stringify({ pivotId: this.latest().pivotId, table: this.table, ...body }),
            credentials: 'same-origin',
            ...options,
        });
    }

    private get endpoint(): string {
        return this.kind === 'sse'
            ? (this.config.subscriptionEndpoint || '/v1/runtime/subscription')
            : (this.config.dashEndpoint || '/_serverside_pivot/subscription');
    }

    /** Send a command. An answer that does not come counts as a lost connection. */
    private async command(action: string, payload: Row, state?: Row): Promise<Row> {
        let timer: Timer | undefined;
        const late = new Promise<never>((_, reject) => {
            timer = setTimeout(() => reject(new Error('The server does not answer')), ANSWER_MS);
        });
        try {
            const response = await Promise.race([
                this.send(this.endpoint, { action, payload, ...(state ? { state } : {}) }, { signal: this.commands.signal }), late,
            ]);
            if (!response.ok) throw await failureOf(response);
            return await response.json() as Row;
        } finally {
            clearTimeout(timer);
        }
    }

    private after(name: TimerName, ms: number, run: () => void): void {
        this.cancel(name);
        this.timers.set(name, setTimeout(() => {
            this.timers.delete(name);
            if (!this.closed) run();
        }, ms));
    }

    private cancel(name: TimerName): void {
        const timer = this.timers.get(name);
        if (timer !== undefined) clearTimeout(timer);
        this.timers.delete(name);
    }

    /* ----------------------------------------------------- opening, ending */

    /** The rows are there, or the host does not tell them. */
    private get ready(): boolean {
        const { queryContext, transitionInFlight } = this.latest();
        return !transitionInFlight && (queryContext.screen === undefined || Boolean(queryContext.screen?.complete));
    }

    private open(): void {
        if (this.closed || this.off || this.id || this.opening || this.timers.has('open') || !this.ready) return;
        this.opening = true;
        const turn = ++this.turn;
        const { store } = this;
        if (store.getStatus().connectionStatus !== 'error') store.patchStatus({ connectionStatus: 'connecting' });
        this.order.reset(null);
        this.acked = 0;
        this.table = this.context.table;
        this.cadence = store.getStatus().cadenceMs;
        const sent = this.view();
        const { start } = store.getStatus();
        const body = {
            action: 'subscribe', state: this.state(),
            payload: { ...this.payload(), ...(this.latest().defaultBaseline === START ? { startBaseline: start?.id ?? true } : {}) },
        };
        this.compared = store.wantedBaseline();
        const opened = (frame: ProtocolV2Frame) => {
            this.opening = false;
            this.id = frame.subscriptionId || null;
            this.order.reset(this.id);
            this.told = sent;
            this.accepted = this.options();
            this.syncCadence(); // it may have changed before the subscription had an id
            this.take(frame);
            this.tellIfNew();
            this.readRows();
        };
        (this.kind === 'sse' ? this.listen(turn, body, opened) : this.startPolling(turn, body, opened))
            .catch((error: unknown) => {
                if (turn !== this.turn || this.closed) return;
                this.opening = false;
                this.fail(error, true);
            });
    }

    /** Leave the subscription. What it showed stays on the screen. */
    private leave(): void {
        this.turn += 1;
        this.opening = this.telling = false;
        this.next = this.reading = null;
        this.verdict = undefined;
        this.timers.forEach((timer) => clearTimeout(timer));
        this.timers.clear();
        this.stream?.abort();
        this.stream = null;
        this.order.reset(null);
        const { id } = this;
        this.id = null;
        if (!id) return;
        this.send(this.endpoint, { action: 'unsubscribe', payload: { subscriptionId: id } }, { keepalive: true })
            .catch(() => undefined);
    }

    /** Subscribe anew, at once or after ``ms``. */
    private reopen(ms = 0): void {
        if (this.closed) return;
        this.leave();
        if (ms > 0) {
            this.after('open', ms, () => this.open());
            this.watchRows();
            return;
        }
        this.off = false;
        this.failures = 0;
        this.store.patchStatus({ connectionStatus: 'connecting', lastError: null });
        this.open();
    }

    /** The connection does not work. ``anew``: the subscription went with it. */
    private fail(error: unknown, anew: boolean): void {
        if (this.closed || isAbort(error)) return;
        const { store } = this;
        if (error instanceof ServerFailure && (error.status === 401 || error.status === 403)) {
            this.revoke(error.message);
            return;
        }
        if (isExpired(error) && this.recover()) return;
        if (isRefusal(error)) {
            this.refuse(error.message);
            return;
        }
        store.patchStatus({ connectionStatus: 'error', lastError: textOf(error) });
        this.watchRows();
        const wait = Math.min(MOST_RETRY_MS, 1000 * 2 ** this.failures);
        this.failures += 1;
        if (anew) this.reopen(wait);
        else this.poll(wait);
    }

    /** The server does not keep this view up to date. It is not asked again: the table shows its normal answers. */
    private refuse(message: string): void {
        const { store } = this;
        const hadRows = Boolean(this.id);
        this.leave();
        this.off = true;
        store.endStream();
        store.patchStatus({
            connectionStatus: 'refused', lastError: message, subscriptionId: null, mode: null, message: null, freshness: null,
            paused: false, frozenSnapshotId: null, frozenRevision: null, bufferedUpdates: 0,
        });
        if (hadRows) store.requestRefresh();
    }

    private revoke(message?: string): void {
        this.leave();
        this.off = true;
        this.store.endStream();
        this.store.ingestFrame({ type: 'AUTH_REVOKED', reason: message });
    }

    /**
     * A pinned baseline or a frozen snapshot expired on the server: forget it and subscribe without it. The answer to
     * a subscription that had neither of them is a failure like any other.
     */
    private recover(): boolean {
        const { store } = this;
        const { chosenBaseline, frozenSnapshotId } = store.getStatus();
        if ((!chosenBaseline || chosenBaseline === START) && !frozenSnapshotId) return false;
        this.leave();
        store.patchStatus({
            chosenBaseline: this.latest().defaultBaseline ?? null, activeBaselineId: null, activeBaselineLabel: null, frozenSnapshotId: null, frozenRevision: null, paused: false,
            connectionStatus: 'connecting', lastError: null,
        });
        this.refreshBaselines();
        this.open();
        return true;
    }

    /** The computer slept, or the page was not shown: do not wait for the next timer. */
    private wake = (): void => {
        if (this.closed || this.off || (typeof document !== 'undefined' && document.hidden)) return;
        if (this.timers.has('open')) {
            this.cancel('open');
            this.open();
        } else if (this.kind === 'dash') {
            if (this.timers.has('poll')) this.poll(0);
        } else if (this.id && this.silence() > SILENT_MS / 2) {
            this.fail(new Error('The connection was lost'), true);
        }
    };

    private silence(): number {
        const now = clocks();
        return Math.max(now.at - this.heard.at, now.tick - this.heard.tick);
    }

    /* ---------------------------------------------------------- transports */

    /** Read an event stream until it ends. */
    private async listen(turn: number, body: Row, opened: (frame: ProtocolV2Frame) => void): Promise<void> {
        const stream = this.stream = new AbortController();
        const hear = () => {
            this.heard = clocks();
            this.after('silence', SILENT_MS, () => {
                this.opening = false;
                this.fail(new Error('The connection was lost'), true);
            });
        };
        hear();
        const response = await this.send(
            this.config.streamEndpoint || '/v1/runtime/stream', body, { signal: stream.signal }, 'text/event-stream');
        if (turn !== this.turn) return;
        if (!response.ok) throw await failureOf(response);
        if (!response.body) throw new Error('The stream is empty');
        const reader = response.body.getReader();
        const decoder = new TextDecoder();
        let buffer = '';
        let first = true;
        while (true) {
            const { done, value } = await reader.read();
            if (turn !== this.turn || this.closed) {
                reader.cancel().catch(() => undefined);
                return;
            }
            if (done) throw new Error('The connection was lost');
            hear();
            buffer += decoder.decode(value, { stream: true });
            const events = buffer.split(/\r?\n\r?\n/);
            buffer = events.pop() || '';
            for (const event of events) {
                const data = event.split(/\r?\n/).filter((line) => line.startsWith('data:')).map((line) => line.slice(5).trim());
                let frame: ProtocolV2Frame | null = null;
                try {
                    if (data.length > 0) frame = JSON.parse(data.join('\n')) as ProtocolV2Frame;
                } catch {
                    // Not one of its frames.
                }
                if (frame && turn === this.turn) {
                    if (first && frame.subscriptionId && frame.type !== 'INVALIDATE') {
                        first = false;
                        opened(frame);
                        this.refreshBaselines();
                    } else {
                        this.take(frame);
                    }
                }
            }
        }
    }

    private async startPolling(turn: number, body: Row, opened: (frame: ProtocolV2Frame) => void): Promise<void> {
        const frame = frameOf(await this.command(body.action as string, body.payload as Row, body.state as Row));
        if (turn !== this.turn || this.closed) {
            // It was answered too late: nobody will ask for its frames.
            if (frame.subscriptionId) {
                this.send(this.endpoint, { action: 'unsubscribe', payload: { subscriptionId: frame.subscriptionId } }, { keepalive: true })
                    .catch(() => undefined);
            }
            return;
        }
        opened(frame);
        if (turn !== this.turn) return;
        this.refreshBaselines();
        this.poll();
    }

    private poll(ms = Math.max(80, this.store.getStatus().cadenceMs || 250)): void {
        this.after('poll', ms, async () => {
            const { turn } = this;
            // A user's action never waits behind a live update.
            if (this.latest().transitionInFlight) {
                this.poll();
                return;
            }
            try {
                const answer = await this.command('poll', {
                    subscriptionId: this.id, ackSeq: this.order.applied, serverEpochId: this.store.getStatus().serverEpochId,
                });
                if (turn !== this.turn || this.closed) return;
                this.take(frameOf(answer));
                if (turn === this.turn) this.poll();
            } catch (error) {
                if (turn === this.turn) this.fail(error, false);
            }
        });
    }

    /* -------------------------------------------------------------- frames */

    private take(frame: ProtocolV2Frame): void {
        if (this.closed || !frame || typeof frame !== 'object') return;
        const own = !frame.subscriptionId || !this.id || frame.subscriptionId === this.id;
        if (!own) return;
        if (frame.type === 'AUTH_REVOKED') {
            this.revoke(frame.message || frame.reason);
        } else if (frame.type === 'INVALIDATE') {
            // The server does not know the subscription any more. What is shown stays until the new one answers.
            this.store.patchStatus({ connectionStatus: 'resyncing' });
            const now = Date.now();
            const times = now - this.forgotten.at < 2 * MOST_RETRY_MS ? this.forgotten.times + 1 : 0;
            this.forgotten = { at: now, times };
            this.reopen(times ? Math.min(MOST_RETRY_MS, 500 * 2 ** times) : 1);
        } else if (frame.type === 'ERROR') {
            this.fail(new Error(frame.message || frame.error || frame.reason || 'Streaming error'), this.kind === 'sse');
        } else if (frame.type === 'SNAPSHOT' || frame.type === 'PATCH' || frame.type === 'HEARTBEAT') {
            this.order.take(frame);
        }
    }

    /** Show a frame whose turn it is. */
    private show(frame: ProtocolV2Frame): void {
        const { screen } = this.context;
        this.store.ingestFrame(frame);
        this.ageRows();
        if (this.store.getStatus().connectionStatus === 'live') this.failures = 0;
        if (frame.type !== 'HEARTBEAT') this.acknowledge();
        // While the server is being told of other rows it speaks of the ones before: the answer to that comes last.
        if (frame.rowsCurrent !== undefined) this.verdict = frame.rowsCurrent;
        // A host that does not tell its rows reads them again when a row or a column came or went.
        const structure = frame.structureRevision ?? this.structure;
        if (screen === undefined && this.structure && structure > this.structure) this.verdict = false;
        this.structure = structure;
        this.watchRows();
        this.readRows();
    }

    /** Tell an event stream what was applied, one message at a time. Polling says it with every question. */
    private acknowledge(): void {
        const seq = this.order.applied;
        if (this.kind !== 'sse' || !this.id || this.acking || seq <= this.acked) return;
        const { turn } = this;
        this.acking = true;
        this.command('ack', { subscriptionId: this.id, seq }).catch(() => undefined).then(() => {
            this.acking = false;
            if (turn !== this.turn || this.closed) return;
            this.acked = seq;
            this.acknowledge();
        });
    }

    /* ------------------------------------------------ the rows on the screen */

    private options(): Options {
        const { chosenBaseline, sortLock, changedOnly } = this.store.getStatus();
        return { chosenBaseline, sortLock, changedOnly };
    }

    /** Ask for the differences since the start once somebody looks at them, and no longer than they do. A pause goes
     * on: the server would end it. */
    private look = (): void => {
        if (this.looked) return;
        this.looked = true;
        Promise.resolve().then(() => { // after the command, if this comes from one
            this.looked = false;
            if (!this.closed && this.id && !this.store.isHeld() && this.compared !== this.store.wantedBaseline()) this.tell('Compare');
        });
    };

    private state(): Row {
        const ctx = this.context;
        return ctx.state || stateOf(ctx);
    }

    /** The canonical keys of the rows on the screen. A tree or a report has rows of its own, which have none. */
    private keys(): readonly string[] {
        const { screen, rowsAreGroups } = this.context;
        return screen && rowsAreGroups !== false && screen.rowKeys.every(Boolean) ? screen.rowKeys.slice(0, MOST_ROWS) : [];
    }

    private payload(): Row {
        const ctx = this.context;
        const status = this.store.getStatus();
        const { screen } = ctx;
        const marks = (screen?.versions || []).map((version) => this.store.getReadMark(version));
        const known = this.id && marks.length > 0 && marks.every((mark) => mark?.subscriptionId === this.id);
        return {
            startRow: screen ? screen.startRow : ctx.viewportStart ?? 0,
            endRow: screen ? screen.startRow + Math.max(1, screen.rowKeys.length) - 1 : ctx.viewportEnd ?? 100,
            layoutMode: ctx.layoutMode,
            baselineId: this.store.wantedBaseline(),
            sortMode: status.sortLock === 'in_place' ? 'in_place' : 'live_sort',
            changedOnly: status.changedOnly,
            cadenceMs: status.cadenceMs,
            ...(screen ? {
                rowKeys: this.keys(),
                rowCount: screen.rowCount ?? undefined,
                rowsRevision: known ? Math.min(...marks.map((mark) => mark?.changedRevision ?? 0)) : undefined,
                rowsTogether: screen.versions.length === 1,
            } : {}),
        };
    }

    /** The rows on the screen and what they depend on, to tell whether the server knows them. */
    private view(): { view: string; versions: string } {
        const { screen, expanded, layoutMode, viewportStart, viewportEnd } = this.context;
        return {
            view: JSON.stringify([
                expanded, layoutMode, screen ? [screen.startRow, screen.rowCount, screen.rowKeys] : [viewportStart, viewportEnd],
            ]),
            versions: screen ? screen.versions.join() : '',
        };
    }

    public changed(): void {
        if (this.closed) return;
        const { queryContext: ctx, transitionInFlight } = this.latest();
        const { screen, expanded, layoutMode } = ctx;
        const { seen } = this;
        if (screen && seen.screen === screen && seen.expanded === expanded && seen.layout === layoutMode
            && seen.moving === transitionInFlight) return;
        this.seen = { screen, expanded, layout: layoutMode, moving: transitionInFlight };
        if (!this.id) {
            this.open();
            return;
        }
        this.ageRows();
        this.watchRows();
        if (!this.ready) return;
        const { reading } = this;
        if (reading && screen && screen.versions.every((version) => version > reading.after)) this.endReading();
        this.tellIfNew();
        this.readRows();
    }

    /** Tell the server which rows are on the screen, unless it knows them and found them right. */
    private tellIfNew(): void {
        const now = this.view();
        const { told, store } = this;
        if (now.view === told.view && (now.versions === told.versions || this.verdict === true)) return;
        const status = store.getStatus();
        // The server ends a pause when it is asked for other rows: only for rows that it did not show yet.
        if (status.paused && !status.frozenSnapshotId && this.context.screen && this.keys().every((key) => store.covers(key) || key === GRAND_TOTAL)) return;
        this.tell('Viewport sync');
    }

    /** Send the rows on the screen with the options of the bar: one command at a time, then the newest. */
    private tell(label: string): void {
        // A view that was refused with other options may be possible with these.
        if (this.store.getStatus().connectionStatus === 'refused') this.reopen();
        if (this.closed || !this.id) return;
        if (this.telling || !this.ready) {
            if (this.telling) this.next = label;
            else if (label !== 'Viewport sync') this.told = { view: '', versions: '' }; // told with the rows, once they are there
            return;
        }
        const { turn, store } = this;
        const options = this.options();
        this.cancel('tell');
        this.telling = true;
        this.next = null;
        this.told = this.view();
        const before = this.compared;
        this.compared = store.wantedBaseline();
        this.command('modify_viewport', { ...this.payload(), subscriptionId: this.id }, this.state())
            .then((answer) => {
                if (turn !== this.turn || this.closed) return;
                this.accepted = options;
                this.telling = this.next !== null;
                this.take(frameOf(answer));
            })
            .catch((error: unknown) => {
                if (turn !== this.turn || this.closed) return;
                const refused = isRefusal(error);
                // The connection's own failures are shown by what listens to it: the rows are told again.
                if (refused || label !== 'Viewport sync') this.report(label, error);
                if (turn !== this.turn) return;
                if (refused) {
                    store.patchStatus(this.accepted);
                    // The viewer can choose the start again: the page does not ask for it again by itself.
                    if (store.wantedBaseline() === START && before !== START) store.patchStatus({ chosenBaseline: null });
                    this.compared = store.wantedBaseline();
                } else this.after('tell', READ_ROWS_MS, () => this.tell(label));
            })
            .then(() => {
                if (turn !== this.turn || this.closed) return;
                this.telling = false;
                if (this.next) this.tell(this.next);
                else if (!this.timers.has('tell')) this.tellIfNew();
                this.readRows();
            });
    }

    /**
     * Have the grid read its rows again if the server said that they are not the right ones: at once, then not more
     * often than every two seconds, and not while it takes longer than half the time.
     */
    private readRows(): void {
        const { screen } = this.context;
        if (this.verdict !== false || !this.id || this.reading || this.telling || this.store.isHeld()) return;
        if (screen !== undefined && !this.ready) return; // they are being read
        const wait = this.readAgainAt - Date.now();
        if (wait > 0) {
            if (!this.timers.has('read')) this.after('read', wait, () => this.readRows());
            return;
        }
        this.reading = { startedAt: Date.now(), after: Math.max(0, ...(screen?.versions || [])) };
        if (!this.store.readRows()) {
            this.reading = null;
            this.after('read', 250, () => this.readRows());
        } else if (screen === undefined) {
            this.verdict = undefined;
            this.endReading();
        } else {
            this.after('read', ANSWER_MS, () => {
                this.reading = null;
                this.readRows();
            });
        }
    }

    private endReading(): void {
        if (!this.reading) return;
        const { startedAt } = this.reading;
        this.readAgainAt = startedAt + Math.max(READ_ROWS_MS, 2 * (Date.now() - startedAt));
        this.reading = null;
        this.cancel('read');
    }

    /**
     * The age of rows that the grid reads itself is that of the oldest answer on the screen. An answer is as old as the
     * view was when it was asked for, or as the view is now if nothing changed since. Nobody knows the age of the rows
     * that were there before the subscription.
     */
    private ageRows(): void {
        const { store } = this;
        const { mode, freshness, changedRevision } = store.getStatus();
        const told = store.getToldFreshness();
        const marks = (this.context.screen?.versions || []).map((version) => store.getReadMark(version));
        if (mode !== RELOAD || !told || told.state === 'stopped' || marks.length === 0) return;
        const now = clocks();
        let oldest = told;
        for (const mark of marks) {
            const own = mark?.subscriptionId === this.id;
            if (!mark || (!own && !freshness)) return;
            if (own && mark.changedRevision >= changedRevision && ageOf(told, now) < ageOf(mark.asOf, now)) mark.asOf = told;
            if (ageOf(mark.asOf, now) > ageOf(oldest, now)) oldest = mark.asOf;
        }
        store.patchStatus({ freshness: { ...oldest, state: 'refreshed', maxStalenessMs: told.maxStalenessMs } });
    }

    /** Mark the rows on the screen that the live view has not covered for a while. */
    private watchRows(): void {
        const { store } = this;
        const { mode, changedOnly, connectionStatus } = store.getStatus();
        const now = Date.now();
        const uncovered = new Map<string, number>();
        const late = new Set<string>();
        let soonest = Infinity;
        if (this.id && connectionStatus === 'live' && mode && mode !== RELOAD && !changedOnly) {
            this.keys().forEach((key) => {
                if (key === GRAND_TOTAL || store.covers(key)) return;
                const since = this.uncovered.get(key) ?? now;
                uncovered.set(key, since);
                if (now - since >= LATE_ROW_MS) late.add(key);
                else soonest = Math.min(soonest, since + LATE_ROW_MS);
            });
        }
        this.uncovered = uncovered;
        store.setLateRows(late);
        if (soonest < Infinity) this.after('late', soonest - now, () => this.watchRows());
        else this.cancel('late');
    }

    /* ------------------------------------------------------------ controls */

    /** Say why a command failed. What the viewer had stays. */
    private report(label: string, error: unknown): void {
        if (this.closed || isAbort(error)) return;
        if (error instanceof ServerFailure && (error.status === 401 || error.status === 403)) {
            this.revoke(error.message);
            return;
        }
        if (isExpired(error) && this.recover()) return;
        this.store.patchStatus({ lastError: `${label} failed: ${textOf(error)}` });
    }

    private control(action: string, label: string): void {
        if (!this.id) return;
        const { turn } = this;
        this.command(action, { subscriptionId: this.id })
            .then((answer) => {
                if (turn !== this.turn) return;
                this.take(frameOf(answer));
                this.tellIfNew();
            })
            .catch((error) => { if (turn === this.turn) this.report(label, error); });
    }

    private captureBaseline(label?: string): void {
        this.command('capture_baseline', { label })
            .then(async (answer) => {
                await this.refreshBaselines();
                const snapshot = (answer.snapshot || answer) as Row;
                const snapshotId = String(snapshot.snapshotId || snapshot.snapshot_id || snapshot.baselineId || '');
                if (!snapshotId || this.closed) return;
                this.store.patchStatus({ chosenBaseline: snapshotId });
                if (this.id) this.tell('Capture baseline');
                else this.open();
            })
            .catch((error) => this.report('Capture baseline', error));
    }

    private async refreshBaselines(): Promise<void> {
        try {
            const answer = await this.command('list_baselines', {});
            const listed = [answer.snapshots, answer.baselines].find(Array.isArray) as Row[] | undefined;
            if (!listed || this.closed) return;
            this.store.patchStatus({
                baselines: listed.map((b) => ({
                    snapshotId: String(b.snapshotId || b.snapshot_id || b.baselineId || ''),
                    label: String(b.label || ''),
                    kind: (b.kind === 'freeze_snapshot' ? 'freeze_snapshot' : 'baseline'),
                    sourceRevision: Number(b.sourceRevision ?? b.source_revision ?? 0),
                    strategy: typeof b.strategy === 'string' ? b.strategy : undefined,
                    createdAt: Number(b.createdAt ?? b.created_at ?? Date.now()),
                    immutableVerified: Boolean(b.immutableVerified ?? b.immutable_verified ?? true),
                })),
            });
        } catch {
            // The bar goes on with the list that it has.
        }
    }

    /** Tell an open event stream the chosen cadence. Polling takes it before every question. */
    private syncCadence = (): void => {
        const { cadenceMs } = this.store.getStatus();
        if (this.closed || this.kind !== 'sse' || !this.id || cadenceMs === this.cadence) return;
        this.cadence = cadenceMs;
        this.command('set_cadence', { subscriptionId: this.id, cadenceMs }).catch((error) => this.report('Cadence', error));
    };
}

export const connectToServer = (
    store: ViewportSubscriptionStore, kind: ServerKind, latest: () => ServerInputs,
): ServerConnection => new ServerSubscription(store, kind, latest);
