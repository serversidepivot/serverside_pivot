/**
 * Reactive External Viewport Subscription Store & Transport Orchestrator (Component 6).
 *
 * Design principles:
 * - Single Value Truth: incoming PATCH cell values are written directly into `useRowCache`
 *   (via `onPatchRows`) while visual diff/tick/sparkline metadata lives in this external store.
 * - Per-Cell Granular Subscription: each rendered leaf cell subscribes ONLY to its own
 *   `cellKey = `${rowId}::${colId}`` so ticking 3 cells triggers 3 leaf re-renders, never a
 *   full-table re-render.
 * - One state on the screen: the live figures are the only ones shown for the rows that the live view covers and for
 *   the grand total. The grid's own answers give the rows, and the figures of rows that are not covered yet.
 * - React 16/17/18/19 compatible (`useSyncExternalStore` when present, safe state fallback otherwise).
 * - Unified across all 3 transports:
 *   1. FastAPI SSE (`POST /v1/runtime/stream` + `POST /v1/runtime/subscription`)
 *   2. Dash Same-Origin Fast-Lane (`POST /_serverside_pivot/subscription`)
 *   3. Client-Side Engine (`ClientPivotTransport.getSubscriptionEngine()`)
 *   The first two are loaded when they are used (`live/serverSubscription.ts`).
 */

import React, { useEffect, useMemo, useRef, useState } from 'react';
import { canonicalRowKey, displayRowKey } from './rowIdentity';
import {
    decodeWireNumeric,
    START,
    type BaselineCellDiff,
    type BaselineDescriptor,
    type CellLiveMeta,
    type ConnectionStatus,
    type DiffConfig,
    type DiffDisplayMode,
    type ExplainPosition,
    type PinnedExplainCell,
    type ProtocolV2Frame,
    type LiveFreshness,
    type ReceivedFreshness,
    type RowLifecycleKind,
    type SortLockMode,
    type StreamCellPatch,
    type StreamingConfig,
    type StreamRowOp,
    type StreamUpdateBatch,
    type SubscriptionStatusSnapshot,
    type VarianceDriver,
} from './streamingTypes';
import type { ClientPivotTransport } from './client/clientPivotTransport';
import type { NormalizedValConfig } from './client/types';
import type { ServerConnection, ServerInputs, ServerKind } from './live/serverSubscription';
import type { ScreenRows } from '../hooks/rowModel/useScreenRows';

const MAX_SPARKLINE_POINTS = 30;
const MAX_READ_MARKS = 500;
/** The mode in which the server holds no figures: the grid reads its own rows again. */
const RELOAD = 'visible_reload';

/** The keys under which grids and transports know the grand total. */
const GRAND_TOTAL_KEYS = ['__grand_total__', '__GRAND_TOTAL__', 'Grand Total', '[]'];

/** Whether a row property is a figure: internal properties start with "_", but so do the row totals. */
const isFigure = (colId: string): boolean => colId !== 'depth' && (!colId.startsWith('_') || colId.startsWith('__RowTotal__'));

export function makeLiveCellKey(rowKey: string, colId: string): string {
    return `${rowKey}::${colId}`;
}

const sameWireValue = (left: unknown, right: unknown): boolean => {
    const number = decodeWireNumeric(left);
    return number !== null ? number === decodeWireNumeric(right) : left === right;
};

const emptyCellMeta = (rowKey: string, colId: string): CellLiveMeta => ({
    rowKey, colId, value: null, prevValue: null, tickSeq: 0, tickDir: null, tickDelta: null, tickPct: null,
    baselineValue: null, baselineDelta: null, baselinePct: null, deltaUnit: 'abs', sparklineHistory: [],
    varianceDrivers: [], rowLifecycle: 'normal', softStale: false, updatedAt: 0,
});

function appendSparklinePoint(prev: readonly number[], rawValue: unknown): number[] {
    const num = decodeWireNumeric(rawValue);
    if (num === null) return prev.slice();
    const next = prev.length >= MAX_SPARKLINE_POINTS ? prev.slice(prev.length - MAX_SPARKLINE_POINTS + 1) : prev.slice();
    next.push(num);
    return next;
}

/** React 16/17/18/19 safe external-store subscription hook. */
export function useExternalStoreSnapshot<T>(
    subscribe: (listener: () => void) => () => void,
    getSnapshot: () => T,
): T {
    const reactAny = React as unknown as {
        useSyncExternalStore?: <S>(sub: (l: () => void) => () => void, snap: () => S, serverSnap?: () => S) => S;
    };
    if (typeof reactAny.useSyncExternalStore === 'function') {
        return reactAny.useSyncExternalStore(subscribe, getSnapshot, getSnapshot);
    }
    const [value, setValue] = useState<T>(getSnapshot);
    useEffect(() => {
        setValue(getSnapshot());
        return subscribe(() => {
            setValue(getSnapshot());
        });
    }, [subscribe, getSnapshot]);
    return value;
}

export interface ViewportSubscriptionCallbacks {
    onPatchRows?: (
        patchesByRowKey: Map<string, Record<string, unknown>>,
        sourceRevision: number,
        visibleRowKeys: Set<string>,
    ) => void;
    onAuthoritativeSnapshot?: (frame: ProtocolV2Frame) => void;
    onTriggerViewportRefresh?: () => void;
    /** Read the visible rows again, all with one request. False: not now. */
    onReadRows?: () => boolean;
}

/** What was known of the live view when the grid asked for rows. */
export interface ReadMark {
    readonly subscriptionId: string | null;
    readonly changedRevision: number;
    /** The last moment for which these rows are known to be right. The answer has every change that was told before. */
    asOf: ReceivedFreshness;
}

/** What one frame changes: the cells and rows to draw again, and the figures for the grid. */
interface FrameChanges {
    readonly cells: Set<string>;
    readonly rows: Set<string>;
    readonly patches: Map<string, Record<string, unknown>>;
    readonly covered: Set<string>;
    readonly changed: Set<string>;
}

export interface SubscriptionQueryContext {
    readonly table: string;
    readonly rowFields: readonly string[];
    readonly colFields: readonly string[];
    readonly valConfigs: readonly NormalizedValConfig[];
    readonly filters?: Record<string, unknown>;
    readonly sorting?: readonly { id: string; desc?: boolean }[];
    readonly customDimensions?: readonly unknown[];
    readonly showRowTotals?: boolean;
    readonly groupAllowUnbalanced?: boolean;
    readonly unbalancedValues?: readonly unknown[] | null;
    /** False when the grid's rows are not the groups of `rowFields` (trees, reports, tables, measures on rows). */
    readonly rowsAreGroups?: boolean;
    readonly expanded?: boolean | Record<string, unknown>;
    readonly viewportStart?: number;
    readonly viewportEnd?: number;
    /** The whole state of the table, as its own requests have it. Without it the state is made from the fields above. */
    readonly state?: Record<string, unknown> | null;
    readonly layoutMode?: string;
    /** The rows of the blocks on the screen; null while they are not known. Undefined: the host does not tell them. */
    readonly screen?: (ScreenRows & { readonly rowCount?: number | null }) | null;
}

/**
 * Imperative external store managing per-cell tick/diff metadata, rolling sparklines,
 * row lifecycle badges, and toolbar control state.
 */
export class ViewportSubscriptionStore {
    /** Which canonical row a display key names. Null: it names more than one, so it identifies none of them. */
    private displayOwners: Map<string, string | null> = new Map();
    private cellMap: Map<string, CellLiveMeta>;
    private rowLifecycleMap: Map<string, RowLifecycleKind>;
    private currentViewportRowKeys: Set<string>;
    private changedRowKeys: Set<string>;
    /** Cells whose value the server is computing again. */
    private syncingCells: Set<string> = new Set();
    /** Rows on the screen that the live view has not covered for a while. */
    private lateRows: ReadonlySet<string> = new Set();
    /** Properties of a live row that name it. They are the grid's own, as its other labels. */
    private labels: ReadonlySet<string> = new Set();
    /** What the live view had told when the grid asked for rows, by the number of the request. */
    private reads: Map<number, ReadMark> = new Map();
    /** How old the live view was in the last frame that said it. */
    private told: ReceivedFreshness | null = null;
    /**
     * Latest row values delivered by the stream, keyed by row key. They override what ordinary viewport fetches bring:
     * for the rows of the window, and during a hold (frozen or paused) for every row that was streamed, so scrolling
     * or a refresh never leaks other values into a held view.
     */
    private streamRowValues: Map<string, Record<string, unknown>> = new Map();
    private cellListeners: Map<string, Set<() => void>>;
    private rowListeners: Map<string, Set<() => void>>;
    private statusListeners: Set<() => void>;
    private status: SubscriptionStatusSnapshot;
    private callbacks: ViewportSubscriptionCallbacks;

    // Transport control delegates wired by the active hook
    private controlHandlers: {
        pause?: () => void;
        resume?: () => void;
        freeze?: () => void;
        unfreeze?: () => void;
        captureBaseline?: (label?: string) => void;
        selectBaseline?: (baselineId: string | null) => void;
        setCadence?: (ms: number) => void;
        setSortLock?: (mode: SortLockMode) => void;
        setChangedOnly?: (enabled: boolean) => void;
        modifyViewport?: () => void;
        reconnect?: () => void;
    };
    private transitionInFlight: boolean;

    public constructor(initial?: Partial<SubscriptionStatusSnapshot>) {
        this.cellMap = new Map();
        this.rowLifecycleMap = new Map();
        this.currentViewportRowKeys = new Set();
        this.changedRowKeys = new Set();
        this.cellListeners = new Map();
        this.rowListeners = new Map();
        this.statusListeners = new Set();
        this.callbacks = {};
        this.controlHandlers = {};
        this.transitionInFlight = false;
        this.status = {
            active: false,
            connectionStatus: 'idle',
            mode: null,
            message: null,
            noCopy: null,
            freshness: null,
            subscriptionId: null,
            serverEpochId: null,
            sourceRevision: 0,
            changedRevision: 0,
            structureRevision: 0,
            lastAckSeq: 0,
            queryEpoch: 0,
            paused: false,
            bufferedUpdates: 0,
            frozenSnapshotId: null,
            frozenRevision: null,
            cadenceMs: 250,
            sortLock: 'in_place',
            diffDisplayMode: 'value',
            changedOnly: false,
            activeBaselineId: null,
            activeBaselineLabel: null,
            chosenBaseline: null,
            start: null,
            previewing: false,
            baselines: [],
            lastError: null,
            lastFrameAt: null,
            tickCount: 0,
            flashEnabled: true,
            flashDurationMs: 550,
            showSparklineTooltip: true,
            showPnlExplain: true,
            pinnedExplainCell: null,
            explainPosition: 'right',
            ...(initial || {}),
        };
    }

    public setCallbacks(callbacks: ViewportSubscriptionCallbacks): void {
        this.callbacks = callbacks;
    }

    public setControlHandlers(handlers: ViewportSubscriptionStore['controlHandlers']): void {
        this.controlHandlers = handlers;
    }

    public setTransitionInFlight(inFlight: boolean): void {
        this.transitionInFlight = Boolean(inFlight);
    }

    /**
     * Clear cell/row maps on structural query changes (filter, sort, dimensions)
     * so cells immediately display the authoritative new grid response without
     * lingering pre-filter/pre-sort values.
     */
    public resetForQueryChange(): void {
        this.cellMap.clear();
        this.streamRowValues.clear();
        this.rowLifecycleMap.clear();
        this.currentViewportRowKeys.clear();
        this.changedRowKeys.clear();
        this.syncingCells.clear();
        this.lateRows = new Set();
        this.cellListeners.forEach((set) => {
            set.forEach((fn) => fn());
        });
        this.rowListeners.forEach((set) => {
            set.forEach((fn) => fn());
        });
    }

    public syncViewport = (): void => {
        if (this.controlHandlers.modifyViewport) {
            this.controlHandlers.modifyViewport();
        }
    };

    public getStatus = (): SubscriptionStatusSnapshot => this.status;

    public subscribeStatus = (listener: () => void): (() => void) => {
        this.statusListeners.add(listener);
        return () => {
            this.statusListeners.delete(listener);
        };
    };

    public getCellMeta(rowKey: string, colId: string): CellLiveMeta | null {
        return this.cellMap.get(makeLiveCellKey(rowKey, colId)) ?? null;
    }

    public subscribeCell(rowKey: string, colId: string, listener: () => void): () => void {
        const key = makeLiveCellKey(rowKey, colId);
        let set = this.cellListeners.get(key);
        if (!set) {
            set = new Set();
            this.cellListeners.set(key, set);
        }
        set.add(listener);
        return () => {
            const current = this.cellListeners.get(key);
            if (!current) return;
            current.delete(listener);
            if (current.size === 0) this.cellListeners.delete(key);
        };
    }

    public getRowLifecycle(rowKey: string): RowLifecycleKind {
        return this.rowLifecycleMap.get(rowKey) ?? 'normal';
    }

    public hasRowChanged(rowKey: string): boolean {
        if (!rowKey) return false;
        return this.changedRowKeys.has(rowKey);
    }

    public subscribeRow(rowKey: string, listener: () => void): () => void {
        let set = this.rowListeners.get(rowKey);
        if (!set) {
            set = new Set();
            this.rowListeners.set(rowKey, set);
        }
        set.add(listener);
        return () => {
            const current = this.rowListeners.get(rowKey);
            if (!current) return;
            current.delete(listener);
            if (current.size === 0) this.rowListeners.delete(rowKey);
        };
    }

    public patchStatus(partial: Partial<SubscriptionStatusSnapshot>): void {
        const wasHeld = this.isHeld();
        this.status = { ...this.status, ...partial };
        this.statusListeners.forEach((fn) => fn());
        // Releasing a hold: rows outside the stream window may still show held values.
        if (wasHeld && !this.isHeld() && this.callbacks.onTriggerViewportRefresh) {
            this.callbacks.onTriggerViewportRefresh();
        }
    }

    /** The browser engine knows every group, so there an unshared display path identifies a row. */
    private displayKeyed = false;

    public setDisplayKeyed(enabled: boolean): void {
        this.displayKeyed = enabled;
    }

    /** The key under which the live figures of a grid row are kept. */
    public getRowKey(row: Record<string, unknown> | null | undefined): string {
        const canonical = canonicalRowKey(row);
        const display = displayRowKey(row);
        return this.displayKeyed && display && !this.isAmbiguous(display)
            ? display
            : canonical || display || '';
    }

    /** Ask the grid to read its visible rows again. */
    public requestRefresh(): void {
        if (this.callbacks.onTriggerViewportRefresh) this.callbacks.onTriggerViewportRefresh();
    }

    /** Have the grid read its visible rows again, all with one request. False: it cannot now. */
    public readRows(): boolean {
        if (this.callbacks.onReadRows) return this.callbacks.onReadRows();
        this.requestRefresh();
        return true;
    }

    /** True while the view is frozen on a snapshot or paused. */
    public isHeld(): boolean {
        return Boolean(this.status.active && (this.status.frozenSnapshotId || this.status.paused));
    }

    /** Overlay held stream values onto a row. Returns the row unchanged while the stream is live. */
    public overlayHeldRow = <T>(row: T): T => (this.isHeld() ? this.overlayStreamRow(row) : row);

    /**
     * A row that an ordinary viewport fetch brought, with the figures to show for it. The browser engine gives the grid
     * rows of its own state, so there only a hold keeps other figures.
     */
    public overlayGridRow = <T>(row: T): T => (this.displayKeyed ? this.overlayHeldRow(row) : this.overlayShownRow(row));

    /** The names of the row fields: a live row has them as labels, not as figures. */
    public setLabels(names: readonly string[]): void {
        this.labels = new Set(names);
    }

    private isFigure(colId: string): boolean {
        return isFigure(colId) && !this.labels.has(colId);
    }

    /** The grid asks for rows. What was known by then says later whether they are still the right ones. */
    public noteRead = (version: number): void => {
        if (!Number.isFinite(version) || this.reads.has(version)) return;
        const { subscriptionId, changedRevision } = this.status;
        const asOf = this.told ?? this.received({ state: 'refreshed', ageMs: 0, maxStalenessMs: null });
        this.reads.set(version, { subscriptionId, changedRevision, asOf });
        if (this.reads.size > MAX_READ_MARKS) this.reads.delete(this.reads.keys().next().value as number);
    };

    public getReadMark(version: number): ReadMark | undefined {
        return this.reads.get(version);
    }

    public getToldFreshness(): ReceivedFreshness | null {
        return this.told;
    }

    private received(freshness: LiveFreshness): ReceivedFreshness {
        const at = Date.now();
        return { ...freshness, at, tick: typeof performance === 'undefined' ? at : performance.now() };
    }

    /** Whether the last complete frame, with its row operations since, has this row. */
    public covers(rowKey: string): boolean {
        return this.currentViewportRowKeys.has(rowKey);
    }

    /** True for a row that the screen has shown for a while without the live view covering it. */
    public isRowLate(rowKey: string): boolean {
        return this.lateRows.has(rowKey);
    }

    public setLateRows(rows: ReadonlySet<string>): void {
        const before = this.lateRows;
        if (before.size === 0 && rows.size === 0) return;
        this.lateRows = rows;
        before.forEach((key) => { if (!rows.has(key)) this.emitRow(key); });
        rows.forEach((key) => { if (!before.has(key)) this.emitRow(key); });
    }

    /** The live view has ended: the table shows its own figures, and none of them waits for a newer one. */
    public endStream(): void {
        this.currentViewportRowKeys.clear();
        this.streamRowValues.clear();
        this.displayOwners.clear();
        this.setLateRows(new Set());
        this.settleCells(this.syncingCells);
    }

    /** These cells are not being computed any more. */
    private settleCells(cells: Iterable<string>): void {
        Array.from(cells).forEach((key) => {
            this.syncingCells.delete(key);
            const meta = this.cellMap.get(key);
            if (!meta || !meta.softStale) return;
            this.cellMap.set(key, { ...meta, softStale: false });
            this.emitCell(key);
        });
    }

    private isAmbiguous(display: string): boolean {
        return this.displayOwners.get(display) === null;
    }

    /** Note which row a display key names. Once a second row has it, its figures are kept under canonical keys only. */
    private own(row: Record<string, unknown>): void {
        const display = displayRowKey(row);
        const canonical = canonicalRowKey(row);
        if (display === null || !canonical) return;
        const owner = this.displayOwners.get(display);
        if (owner === canonical || owner === null) return;
        this.displayOwners.set(display, owner === undefined ? canonical : null);
        if (owner === undefined || display === owner || display === canonical) return;
        this.uncover(display);
        this.cellMap.forEach((meta, key) => { if (meta.rowKey === display) this.cellMap.delete(key); });
    }

    private uncover(rowKey: string): void {
        this.currentViewportRowKeys.delete(rowKey);
        this.streamRowValues.delete(rowKey);
    }

    /** True when the stream keeps this row up to date: it is in the table's current window. */
    public isRowStreamed(row: Record<string, unknown> | null | undefined): boolean {
        return this.currentViewportRowKeys.has(this.getRowKey(row));
    }

    /**
     * The row with the figures that the table shows for it, for a chart beside the table. A row outside the
     * table's window is returned unchanged: what was once streamed for it may be old.
     */
    public overlayShownRow = <T>(row: T): T => (
        this.isHeld() || this.isRowStreamed(row as unknown as Record<string, unknown>) ? this.overlayStreamRow(row) : row
    );

    private overlayStreamRow = <T>(row: T): T => {
        if (!row || typeof row !== 'object' || this.streamRowValues.size === 0) return row;
        const r = row as unknown as Record<string, unknown>;
        const canonical = this.displayKeyed ? this.getRowKey(r) : canonicalRowKey(r);
        const candidates = canonical ? [canonical] : [r._path, r._id, r.id];
        for (let i = 0; i < candidates.length; i += 1) {
            const key = candidates[i];
            if (key === undefined || key === null || key === '') continue;
            const held = this.streamRowValues.get(String(key));
            if (held) return { ...r, ...held } as unknown as T;
        }
        return row;
    };

    private static readonly MAX_STREAM_ROWS = 20000;

    private recordStreamRows(
        patchesByRowKey: Map<string, Record<string, unknown>>,
        options?: { readonly clear?: boolean; readonly replace?: boolean },
    ): void {
        if (options?.clear) {
            this.streamRowValues.clear();
        }
        const replace = Boolean(options?.replace);
        patchesByRowKey.forEach((patch, key) => {
            const prev = this.streamRowValues.get(key);
            if (prev) this.streamRowValues.delete(key);
            this.streamRowValues.set(key, (!replace && prev) ? { ...prev, ...patch } : { ...patch });
        });
        // Map iterates oldest-first: drop the least recently streamed rows past the cap.
        let excess = this.streamRowValues.size - ViewportSubscriptionStore.MAX_STREAM_ROWS;
        if (excess > 0) {
            for (const key of this.streamRowValues.keys()) {
                if (excess <= 0) break;
                this.streamRowValues.delete(key);
                excess -= 1;
            }
        }
    }

    private emitCell(key: string): void {
        const set = this.cellListeners.get(key);
        if (set) {
            set.forEach((fn) => fn());
        }
    }

    private emitRow(rowKey: string): void {
        const set = this.rowListeners.get(rowKey);
        if (set) {
            set.forEach((fn) => fn());
        }
    }

    public setDiffDisplayMode = (mode: DiffDisplayMode): void => {
        if (this.status.diffDisplayMode === mode) return;
        this.patchStatus({ diffDisplayMode: mode });
        // Notify all subscribed cells so they re-render with the new display mode
        this.cellListeners.forEach((set) => {
            set.forEach((fn) => fn());
        });
    };

    public pauseLive = (): void => {
        if (this.controlHandlers.pause) this.controlHandlers.pause();
    };

    public resumeLive = (): void => {
        if (this.controlHandlers.resume) this.controlHandlers.resume();
    };

    public freezeSnapshot = (): void => {
        if (this.controlHandlers.freeze) this.controlHandlers.freeze();
    };

    public unfreezeSnapshot = (): void => {
        if (this.controlHandlers.unfreeze) this.controlHandlers.unfreeze();
    };

    public captureBaseline = (label?: string): void => {
        if (this.controlHandlers.captureBaseline) this.controlHandlers.captureBaseline(label);
    };

    public selectBaseline = (baselineId: string | null): void => {
        if (this.controlHandlers.selectBaseline) this.controlHandlers.selectBaseline(baselineId);
    };

    /**
     * What the figures are to be compared with now. A comparison takes the server much longer than the figures alone,
     * so nobody who does not look at the differences asks for those since the start.
     */
    public wantedBaseline(): string | null {
        const { chosenBaseline, start, diffDisplayMode, changedOnly, pinnedExplainCell, previewing } = this.status;
        if (chosenBaseline !== START) return chosenBaseline;
        return start && (diffDisplayMode !== 'value' || changedOnly || pinnedExplainCell || previewing) ? START : null;
    }

    private previewTimer: ReturnType<typeof setTimeout> | null = null;

    /** The preview of a cell opened or closed. A pointer that crosses the table opens one after the other. */
    public preview = (open: boolean): void => {
        if (this.previewTimer) clearTimeout(this.previewTimer);
        this.previewTimer = open === this.status.previewing ? null : setTimeout(() => {
            this.previewTimer = null;
            this.patchStatus({ previewing: open });
        }, open ? PREVIEW_AFTER_MS : PREVIEW_ENDS_MS);
    };

    public setCadenceMs = (ms: number): void => {
        this.patchStatus({ cadenceMs: ms });
        if (this.controlHandlers.setCadence) this.controlHandlers.setCadence(ms);
    };

    public setSortLock = (mode: SortLockMode): void => {
        this.patchStatus({ sortLock: mode });
        if (this.controlHandlers.setSortLock) this.controlHandlers.setSortLock(mode);
    };

    public setChangedOnly = (enabled: boolean): void => {
        this.patchStatus({ changedOnly: enabled });
        if (this.controlHandlers.setChangedOnly) this.controlHandlers.setChangedOnly(enabled);
    };

    public reconnect = (): void => {
        if (this.controlHandlers.reconnect) this.controlHandlers.reconnect();
    };

    public openExplainPanel = (cell: PinnedExplainCell): void => {
        this.patchStatus({ pinnedExplainCell: cell });
    };

    public closeExplainPanel = (): void => {
        if (this.status.pinnedExplainCell === null) return;
        this.patchStatus({ pinnedExplainCell: null });
    };

    private labelOf(baselineId: string | null | undefined): string | null {
        if (baselineId === null) return null;
        return this.status.baselines.find((b) => b.snapshotId === baselineId)?.label ?? this.status.activeBaselineLabel;
    }

    /** The age of what is shown. Rows that the grid has to read again are as old as before the change until it did. */
    private freshnessOf(frame: ProtocolV2Frame, known: ReceivedFreshness | null): ReceivedFreshness | null {
        if (!frame.freshness) return known;
        this.told = this.received(frame.freshness);
        return frame.mode === RELOAD && frame.rowsCurrent === false && this.told.state !== 'stopped' ? known : this.told;
    }

    /** Bring the rows that the grid has to the live figures. */
    private patchGrid(patches: Map<string, Record<string, unknown>>, sourceRevision?: number): void {
        if (this.transitionInFlight || !this.callbacks.onPatchRows || patches.size === 0) return;
        this.callbacks.onPatchRows(
            patches,
            sourceRevision ?? this.status.sourceRevision,
            this.currentViewportRowKeys.size > 0 ? this.currentViewportRowKeys : new Set(patches.keys()),
        );
    }

    /** Take a complete row of the view: every figure, with its difference to the baseline. */
    private ingestRow(row: Record<string, unknown>, changes: FrameChanges, now: number): void {
        const displayKey = String(row._path || row._id || row._canonicalPath || '');
        const canonicalKey = String(row._canonicalPath || row._rowKey || displayKey);
        if (!displayKey && !canonicalKey) return;
        const keysToIndex = Array.from(new Set([displayKey, canonicalKey].filter(
            (k) => Boolean(k) && (k === canonicalKey || !this.isAmbiguous(k)),
        )));
        keysToIndex.forEach((k) => changes.covered.add(k));

        const rawLifecycle = row._lifecycle ?? row._diffStatus;
        const lifecycle: RowLifecycleKind = rawLifecycle === 'new'
            ? 'new'
            : (rawLifecycle === 'removed' ? 'removed' : 'normal');
        keysToIndex.forEach((k) => {
            if (this.rowLifecycleMap.get(k) !== lifecycle) {
                this.rowLifecycleMap.set(k, lifecycle);
                changes.rows.add(k);
            }
        });

        const baselineDiffs = (row._baselineDiff && typeof row._baselineDiff === 'object')
            ? (row._baselineDiff as Record<string, BaselineCellDiff>)
            : null;
        const srvBaseline = (row._baseline && typeof row._baseline === 'object')
            ? (row._baseline as Record<string, unknown>)
            : null;
        const srvDelta = (row._delta && typeof row._delta === 'object')
            ? (row._delta as Record<string, unknown>)
            : null;
        const srvPctDelta = (row._pctDelta && typeof row._pctDelta === 'object')
            ? (row._pctDelta as Record<string, unknown>)
            : null;
        const srvDeltaUnit = (row._deltaUnit && typeof row._deltaUnit === 'object')
            ? (row._deltaUnit as Record<string, unknown>)
            : null;
        const driversMap = (row._varianceDrivers && typeof row._varianceDrivers === 'object')
            ? (row._varianceDrivers as Record<string, readonly VarianceDriver[]>)
            : null;

        // Columns that the server is recomputing: their value here is older than this revision.
        const syncing = new Set<string>(Array.isArray(row._syncing) ? row._syncing.map(String) : []);
        let rowHasNonZeroDelta = lifecycle === 'new' || lifecycle === 'removed';
        const rowPatchObj: Record<string, unknown> = {};
        Object.keys(row).forEach((colId) => {
            if (!this.isFigure(colId)) return;
            const val = row[colId];
            const numericVal = decodeWireNumeric(val);
            rowPatchObj[colId] = numericVal !== null ? numericVal : val;
            const bd = baselineDiffs ? baselineDiffs[colId] : undefined;
            const bVal = bd ? bd.baselineValue : (srvBaseline ? (srvBaseline[colId] ?? null) : null);
            const bDelta = bd ? bd.delta : (srvDelta ? (srvDelta[colId] ?? null) : null);
            const bDeltaNum = decodeWireNumeric(bDelta);
            if (bDeltaNum !== null && Math.abs(bDeltaNum) > 1e-9) {
                rowHasNonZeroDelta = true;
            }
            const bPctRaw = bd ? bd.pctDelta : (srvPctDelta ? srvPctDelta[colId] : null);
            const bPct = typeof bPctRaw === 'number' && Number.isFinite(bPctRaw) ? bPctRaw : null;
            const dUnit: 'abs' | 'pp' = (bd?.deltaUnit === 'pp' || (srvDeltaUnit && srvDeltaUnit[colId] === 'pp'))
                ? 'pp'
                : 'abs';
            const drivers = driversMap ? (driversMap[colId] || []) : [];

            keysToIndex.forEach((rk) => {
                const cellKey = makeLiveCellKey(rk, colId);
                const prev = this.cellMap.get(cellKey);
                const nextHistory = appendSparklinePoint(prev ? prev.sparklineHistory : [], val);
                const nextNum = decodeWireNumeric(val);
                const prevNum = prev ? decodeWireNumeric(prev.value) : null;
                const computedTickDelta = prev && nextNum !== null && prevNum !== null && nextNum !== prevNum
                    ? nextNum - prevNum
                    : (prev ? prev.tickDelta : null);
                this.setCell(cellKey, {
                    rowKey: rk,
                    colId,
                    value: val,
                    prevValue: prev ? prev.value : val,
                    tickSeq: prev ? prev.tickSeq : 0,
                    tickDir: prev ? prev.tickDir : null,
                    tickDelta: computedTickDelta,
                    tickPct: prev ? prev.tickPct : null,
                    baselineValue: bVal,
                    baselineDelta: bDelta,
                    baselinePct: bPct,
                    deltaUnit: dUnit,
                    sparklineHistory: nextHistory,
                    varianceDrivers: drivers,
                    rowLifecycle: lifecycle,
                    softStale: syncing.has(colId),
                    updatedAt: now,
                }, changes);
            });
        });
        // A value the server does not know yet is not in the row: keep showing the grid's own.
        syncing.forEach((colId) => {
            if (colId in row || !this.isFigure(colId)) return;
            keysToIndex.forEach((rk) => {
                const cellKey = makeLiveCellKey(rk, colId);
                this.setCell(cellKey, {
                    ...(this.cellMap.get(cellKey) ?? emptyCellMeta(rk, colId)), softStale: true, updatedAt: now,
                }, changes);
            });
        });

        if (rowHasNonZeroDelta || rawLifecycle === 'changed') {
            keysToIndex.forEach((rk) => changes.changed.add(rk));
        }
        keysToIndex.forEach((rk) => {
            changes.patches.set(rk, rowPatchObj);
        });
    }

    private setCell(cellKey: string, meta: CellLiveMeta, changes: FrameChanges): void {
        this.cellMap.set(cellKey, meta);
        changes.cells.add(cellKey);
        if (meta.softStale) this.syncingCells.add(cellKey);
        else this.syncingCells.delete(cellKey);
    }

    /** Rows that came into the window of the view, or left it. Their order is the grid's own. */
    private applyRowOps(ops: readonly StreamRowOp[], changes: FrameChanges, now: number): void {
        ops.forEach((op) => {
            if (op.op === 'remove') {
                const display = op.rowId ?? '';
                if (op.canonicalPath) this.uncover(op.canonicalPath);
                if (display && !this.isAmbiguous(display)) this.uncover(display);
            } else if (op.op === 'insert' && op.rowData) {
                this.own(op.rowData);
                this.ingestRow(op.rowData, changes, now);
            }
        });
        changes.covered.forEach((key) => this.currentViewportRowKeys.add(key));
        changes.changed.forEach((key) => this.changedRowKeys.add(key));
    }

    /** Ingest any Protocol V2 frame (`SNAPSHOT`, `PATCH`, `HEARTBEAT`, `INVALIDATE`, `AUTH_REVOKED`). */
    public ingestFrame(frame: ProtocolV2Frame): void {
        const now = Date.now();
        if (!frame || typeof frame !== 'object') return;

        if (frame.type === 'AUTH_REVOKED') {
            this.patchStatus({
                connectionStatus: 'auth_revoked',
                lastError: frame.message || frame.reason || 'Authorization revoked mid-stream',
                lastFrameAt: now,
            });
            return;
        }

        if (frame.type === 'ERROR') {
            this.patchStatus({
                connectionStatus: 'error',
                lastError: frame.message || frame.error || frame.reason || 'Streaming error',
                lastFrameAt: now,
            });
            return;
        }

        if (frame.type === 'INVALIDATE') {
            this.patchStatus({
                connectionStatus: 'resyncing',
                lastError: null,
                lastFrameAt: now,
            });
            if (this.callbacks.onTriggerViewportRefresh) {
                this.callbacks.onTriggerViewportRefresh();
            }
            return;
        }

        const rawFrame = frame as unknown as Record<string, unknown>;
        const sameStream = !frame.subscriptionId || frame.subscriptionId === this.status.subscriptionId;
        const rawPauseMode = typeof rawFrame.pauseMode === 'string'
            ? rawFrame.pauseMode.trim().toLowerCase()
            : undefined;
        const resolvedPaused = frame.paused !== undefined
            ? Boolean(frame.paused)
            : (rawPauseMode !== undefined
                ? rawPauseMode === 'pause_live'
                : this.status.paused);
        const resolvedFrozenId = frame.frozenSnapshotId !== undefined
            ? frame.frozenSnapshotId
            : (rawPauseMode === 'active' || rawPauseMode === 'pause_live'
                ? null
                : this.status.frozenSnapshotId);
        // The browser engine does not send these marks: there, any new revision may have changed the view.
        const revisionMark = (mark: number | undefined, known: number): number => (
            typeof mark === 'number' ? mark : (resolvedPaused || resolvedFrozenId ? known : frame.sourceRevision ?? known)
        );
        const start = startOf(frame) ?? (sameStream ? this.status.start : null);
        const nextStatusBase: Partial<SubscriptionStatusSnapshot> = {
            start,
            subscriptionId: frame.subscriptionId ?? this.status.subscriptionId,
            serverEpochId: frame.serverEpochId ?? this.status.serverEpochId,
            sourceRevision: typeof frame.sourceRevision === 'number' ? frame.sourceRevision : this.status.sourceRevision,
            changedRevision: revisionMark(frame.changedRevision, this.status.changedRevision),
            structureRevision: revisionMark(frame.structureRevision, this.status.structureRevision),
            queryEpoch: typeof frame.queryEpoch === 'number' ? frame.queryEpoch : this.status.queryEpoch,
            // Every subscription counts its frames from one.
            lastAckSeq: Math.max(sameStream ? this.status.lastAckSeq : 0, frame.seq ?? 0),
            paused: resolvedPaused,
            bufferedUpdates: typeof frame.bufferedUpdates === 'number' ? frame.bufferedUpdates : this.status.bufferedUpdates,
            frozenSnapshotId: resolvedFrozenId,
            activeBaselineId: frame.baselineId !== undefined ? frame.baselineId : this.status.activeBaselineId,
            activeBaselineLabel: frame.baselineId === START
                ? start?.label ?? null
                : (frame.baselineLabel !== undefined ? frame.baselineLabel : this.labelOf(frame.baselineId)),
            mode: frame.mode ?? (sameStream ? this.status.mode : null),
            message: frame.mode ? frame.message ?? null : this.status.message,
            noCopy: frame.mode || !sameStream ? frame.noCopy ?? null : this.status.noCopy,
            freshness: this.freshnessOf(frame, sameStream ? this.status.freshness : null),
            // A lost connection is over with any frame. What a command was refused for stays until the next command.
            lastError: this.status.connectionStatus === 'error' ? null : this.status.lastError,
            lastFrameAt: now,
        };

        const resolvedConnection: ConnectionStatus = nextStatusBase.frozenSnapshotId
            ? 'frozen'
            : (nextStatusBase.paused ? 'paused' : 'live');

        if (frame.type === 'HEARTBEAT') {
            this.patchStatus({ ...nextStatusBase, connectionStatus: resolvedConnection });
            return;
        }

        const changes: FrameChanges = {
            cells: new Set(), rows: new Set(), patches: new Map(), covered: new Set(), changed: new Set(),
        };

        if (frame.type === 'SNAPSHOT') {
            const rows = Array.isArray(frame.rows) ? frame.rows : [];
            // A display path shared by several canonical rows (NULL vs "", a member containing
            // the separator) identifies none of them: index those rows by canonical key only.
            this.displayOwners.clear();
            rows.forEach((row) => this.own(row));
            const computing = new Set(this.syncingCells);
            this.syncingCells.clear();
            rows.forEach((row) => this.ingestRow(row, changes, now));
            if (frame.grandTotal && typeof frame.grandTotal === 'object') {
                const gt = frame.grandTotal;
                this.ingestRow(gt, changes, now);
                // Ensure Grand Total is also indexed under all canonical/display aliases
                GRAND_TOTAL_KEYS.forEach((alias) => {
                    this.ingestRow({ ...gt, _path: alias, _canonicalPath: alias }, changes, now);
                    changes.changed.add(alias);
                });
            }
            this.syncingCells.forEach((key) => computing.delete(key));
            this.settleCells(computing);

            this.currentViewportRowKeys = changes.covered;
            this.changedRowKeys = changes.changed;
            const nextFrozenId = nextStatusBase.frozenSnapshotId ?? null;
            const nextQueryEpoch = nextStatusBase.queryEpoch ?? this.status.queryEpoch;
            // Only a frozen view keeps the rows of its earlier windows: they do not change there.
            const shouldResetHeldRows = !nextFrozenId || nextFrozenId !== this.status.frozenSnapshotId
                || nextQueryEpoch !== this.status.queryEpoch;
            this.recordStreamRows(changes.patches, { clear: shouldResetHeldRows, replace: true });
            this.patchGrid(changes.patches, nextStatusBase.sourceRevision);
            if (this.callbacks.onAuthoritativeSnapshot) {
                this.callbacks.onAuthoritativeSnapshot(frame);
            }

            this.patchStatus({
                ...nextStatusBase,
                connectionStatus: resolvedConnection,
                frozenRevision: nextStatusBase.frozenSnapshotId
                    ? (nextStatusBase.sourceRevision ?? this.status.sourceRevision)
                    : null,
            });
            changes.cells.forEach((k) => this.emitCell(k));
            changes.rows.forEach((rk) => this.emitRow(rk));
            return;
        }

        if (frame.type === 'PATCH') {
            const cellPatches = Array.isArray(frame.cellPatches) ? frame.cellPatches : [];
            const { patches: patchesByRowKey } = changes;
            if (Array.isArray(frame.rowOps)) this.applyRowOps(frame.rowOps, changes, now);

            const applyCellPatch = (patch: StreamCellPatch) => {
                const rawP = patch as unknown as Record<string, unknown>;
                const resolvedColId = patch.colId || (typeof rawP.columnId === 'string' ? rawP.columnId : '');
                const patchCanonical = patch.rowKey || (typeof rawP.canonicalPath === 'string' ? rawP.canonicalPath : '');
                const keysToIndex = patchCanonical === '__GRAND_TOTAL__' ? GRAND_TOTAL_KEYS : Array.from(new Set([
                    patch.displayPath || (typeof rawP.rowId === 'string' ? rawP.rowId : ''),
                    patchCanonical,
                ].filter((k) => Boolean(k) && (k === patchCanonical || !this.isAmbiguous(k)))));
                if (keysToIndex.length === 0 || !resolvedColId) return;

                keysToIndex.forEach((rk) => {
                    const rowObj = patchesByRowKey.get(rk) || {};
                    const numericPatchVal = decodeWireNumeric(patch.value);
                    rowObj[resolvedColId] = numericPatchVal !== null ? numericPatchVal : patch.value;
                    patchesByRowKey.set(rk, rowObj);

                    const cellKey = makeLiveCellKey(rk, resolvedColId);
                    const prev = this.cellMap.get(cellKey);
                    const prevVal = patch.prevValue !== undefined ? patch.prevValue : (prev ? prev.value : null);
                    const nextNum = decodeWireNumeric(patch.value);
                    const prevNum = decodeWireNumeric(prevVal);
                    const wireTickDelta = patch.delta !== undefined ? patch.delta : rawP.tickDelta;
                    const tickDelta = wireTickDelta !== undefined
                        ? wireTickDelta
                        : (nextNum !== null && prevNum !== null ? nextNum - prevNum : null);
                    const tickDeltaNum = decodeWireNumeric(tickDelta);
                    const rawDir = patch.direction ?? rawP.tickDir;
                    const tickDir: 'up' | 'down' | null = rawDir === 'up'
                        ? 'up'
                        : (rawDir === 'down'
                            ? 'down'
                            : (tickDeltaNum !== null && tickDeltaNum !== 0
                                ? (tickDeltaNum > 0 ? 'up' : 'down')
                                : null));

                    const bd = patch.baseline;
                    const bVal = bd ? bd.baselineValue : (rawP.baselineValue !== undefined ? rawP.baselineValue : (prev ? prev.baselineValue : null));
                    const bDelta = bd ? bd.delta : (rawP.baselineDelta !== undefined ? rawP.baselineDelta : (prev ? prev.baselineDelta : null));
                    const rawBPct = bd ? bd.pctDelta : rawP.baselinePct;
                    const bPct = typeof rawBPct === 'number' && Number.isFinite(rawBPct)
                        ? rawBPct
                        : (prev ? prev.baselinePct : null);
                    const dUnit: 'abs' | 'pp' = (bd?.deltaUnit === 'pp' || rawP.deltaUnit === 'pp')
                        ? 'pp'
                        : (prev ? prev.deltaUnit : 'abs');
                    const rawTickPct = patch.pctDelta !== undefined ? patch.pctDelta : rawP.tickPct;
                    const tickPct = typeof rawTickPct === 'number' && Number.isFinite(rawTickPct) ? rawTickPct : null;
                    const drivers = Array.isArray(rawP.varianceDrivers)
                        ? (rawP.varianceDrivers as VarianceDriver[])
                        : (prev ? prev.varianceDrivers : []);
                    // Only the syncing mark changed: the last tick stays the last tick.
                    const softStale = rawP.syncing === true;
                    const markOnly = prev !== undefined && softStale !== prev.softStale
                        && tickDir === null && sameWireValue(patch.value, prev.value);

                    this.setCell(cellKey, {
                        rowKey: rk,
                        colId: resolvedColId,
                        value: patch.value,
                        prevValue: markOnly ? prev.prevValue : prevVal,
                        tickSeq: (prev ? prev.tickSeq : 0) + (!markOnly && (tickDir !== null || patch.value !== prevVal) ? 1 : 0),
                        tickDir: markOnly ? prev.tickDir : tickDir,
                        tickDelta: markOnly ? prev.tickDelta : tickDelta,
                        tickPct: markOnly ? prev.tickPct : tickPct,
                        baselineValue: bVal,
                        baselineDelta: bDelta,
                        baselinePct: bPct,
                        deltaUnit: dUnit,
                        sparklineHistory: markOnly
                            ? prev.sparklineHistory
                            : appendSparklinePoint(prev ? prev.sparklineHistory : [], patch.value),
                        varianceDrivers: drivers,
                        rowLifecycle: this.rowLifecycleMap.get(rk) ?? 'normal',
                        softStale,
                        updatedAt: now,
                    }, changes);
                    const bDeltaCheck = decodeWireNumeric(bDelta);
                    if ((bDeltaCheck !== null && Math.abs(bDeltaCheck) > 1e-9) || tickDir !== null) {
                        this.changedRowKeys.add(rk);
                    }
                });
            };

            cellPatches.forEach(applyCellPatch);

            // Ingest Python server `grandTotalPatch` map (per-column tick + baseline diff for Grand Total)
            const gtPatchMap = rawFrame.grandTotalPatch && typeof rawFrame.grandTotalPatch === 'object'
                ? (rawFrame.grandTotalPatch as Record<string, Record<string, unknown>>)
                : null;
            if (gtPatchMap) {
                Object.keys(gtPatchMap).forEach((colId) => {
                    const entry = gtPatchMap[colId];
                    if (!entry || typeof entry !== 'object') return;
                    const baseObj = entry.baselineValue !== undefined || entry.baselineDelta !== undefined
                        ? {
                            baselineValue: entry.baselineValue,
                            delta: entry.baselineDelta,
                            pctDelta: typeof entry.baselinePct === 'number' ? entry.baselinePct : null,
                            deltaUnit: (entry.deltaUnit === 'pp' ? 'pp' : 'abs') as 'abs' | 'pp',
                        }
                        : null;
                    GRAND_TOTAL_KEYS.forEach((alias) => {
                        // applyCellPatch reads the drivers from the wire fields, as for any row.
                        const gtCellPatch: StreamCellPatch = {
                            rowKey: alias,
                            displayPath: alias,
                            colId,
                            value: entry.value,
                            prevValue: entry.prevValue,
                            delta: entry.tickDelta,
                            pctDelta: typeof entry.tickPct === 'number' ? entry.tickPct : null,
                            direction: (entry.tickDir === 'up' || entry.tickDir === 'down' ? entry.tickDir : null),
                            baseline: baseObj,
                            varianceDrivers: entry.varianceDrivers as readonly VarianceDriver[] | undefined,
                            syncing: entry.syncing === true,
                        };
                        applyCellPatch(gtCellPatch);
                    });
                });
            }

            // Also ingest grandTotal variance drivers / baseline diffs if attached
            if (frame.grandTotal && typeof frame.grandTotal === 'object') {
                const gt = frame.grandTotal;
                const gtValues: Record<string, unknown> = {};
                Object.keys(gt).forEach((colId) => {
                    if (!this.isFigure(colId)) return;
                    const gNum = decodeWireNumeric(gt[colId]);
                    gtValues[colId] = gNum !== null ? gNum : gt[colId];
                });
                const gtAliases = Array.from(new Set([
                    String(gt._path || ''),
                    String(gt._canonicalPath || ''),
                    String(gt._id || ''),
                    ...GRAND_TOTAL_KEYS,
                ].filter(Boolean)));
                gtAliases.forEach((alias) => {
                    const rowObj = { ...(patchesByRowKey.get(alias) || {}), ...gtValues };
                    patchesByRowKey.set(alias, rowObj);
                });
            }

            this.recordStreamRows(patchesByRowKey);
            this.patchGrid(patchesByRowKey, nextStatusBase.sourceRevision);

            this.patchStatus({
                ...nextStatusBase,
                connectionStatus: resolvedConnection,
                tickCount: this.status.tickCount + (cellPatches.length > 0 ? 1 : 0),
            });
            changes.cells.forEach((k) => this.emitCell(k));
            changes.rows.forEach((rk) => this.emitRow(rk));
        }
    }
}

/** What a view is compared with if nobody chose anything. */
export const defaultBaseline = (diffConfig: DiffConfig | null | undefined): string | null => (
    diffConfig?.compareWithStart === false ? null : START
);

/** A pointer that rests this long on a cell is there for its preview, and one that left is not soon back. */
const PREVIEW_AFTER_MS = 300;
const PREVIEW_ENDS_MS = 5000;

/** The time of a baseline, in the name that the viewer sees. */
export const atTime = (name: string, at: Date): string => (
    `${name} ${String(at.getHours()).padStart(2, '0')}:${String(at.getMinutes()).padStart(2, '0')}`
);

function startOf({ start }: ProtocolV2Frame): SubscriptionStatusSnapshot['start'] {
    return start ? { id: start.id, label: atTime('Start', new Date(start.createdAt * 1000)) } : null;
}

/** The parts of a table's state that make no other view: which groups are open, and what only the table itself uses. */
const TOLD_WITH_ROWS = new Set(['expanded', 'detailMode', 'detailConfig', 'immersiveMode']);

export interface UseViewportSubscriptionOptions {
    /** The component's id: a Dash application answers a live request for the pivot that sends it. */
    readonly pivotId?: unknown;
    readonly streamingConfig?: StreamingConfig | null;
    readonly diffConfig?: DiffConfig | null;
    readonly streamUpdates?: StreamUpdateBatch | null;
    readonly serverSide: boolean;
    readonly clientTransport?: ClientPivotTransport | null;
    readonly transitionInFlight?: boolean;
    readonly queryContext: SubscriptionQueryContext;
    readonly callbacks?: ViewportSubscriptionCallbacks;
}

/**
 * React hook owning a stable `ViewportSubscriptionStore` and binding it to
 * FastAPI SSE, Dash fast-lane, or ClientPivotTransport depending on runtime mode.
 */
export function useViewportSubscriptionStore(
    options: UseViewportSubscriptionOptions,
): ViewportSubscriptionStore {
    const {
        pivotId,
        streamingConfig,
        diffConfig,
        streamUpdates,
        serverSide,
        clientTransport,
        transitionInFlight = false,
        queryContext,
        callbacks,
    } = options;

    const streamingEnabled = Boolean(streamingConfig?.enabled || streamUpdates);
    const diffEnabled = Boolean(diffConfig?.enabled || diffConfig?.baselineId);
    const isActive = streamingEnabled || diffEnabled;
    const explainPosition: ExplainPosition = diffConfig?.explainPosition === 'left' ? 'left' : 'right';

    const storeRef = useRef<ViewportSubscriptionStore | null>(null);
    if (!storeRef.current) {
        storeRef.current = new ViewportSubscriptionStore({
            active: isActive,
            cadenceMs: streamingConfig?.cadenceMs ?? 250,
            sortLock: streamingConfig?.sortLock ?? 'in_place',
            diffDisplayMode: diffConfig?.displayMode ?? 'value',
            changedOnly: Boolean(diffConfig?.changedOnly),
            activeBaselineId: diffConfig?.baselineId ?? null,
            activeBaselineLabel: diffConfig?.baselineLabel ?? null,
            chosenBaseline: diffConfig?.baselineId ?? defaultBaseline(diffConfig),
            flashEnabled: streamingConfig?.flashEnabled !== false,
            flashDurationMs: streamingConfig?.flashDurationMs ?? 550,
            showSparklineTooltip: streamingConfig?.showSparklineTooltip !== false,
            showPnlExplain: diffConfig?.showPnlExplain !== false,
            explainPosition,
        });
    }
    const store = storeRef.current;

    store.setTransitionInFlight(Boolean(transitionInFlight));

    // What the connection to a server asks for: always the newest.
    const serverInputsRef = useRef<ServerInputs | null>(null);
    serverInputsRef.current = {
        pivotId, streamingConfig, queryContext, transitionInFlight: Boolean(transitionInFlight),
        defaultBaseline: defaultBaseline(diffConfig),
    };
    const connectionRef = useRef<ServerConnection | null>(null);

    useEffect(() => {
        store.setCallbacks(callbacks || {});
    }, [store, callbacks]);

    useEffect(() => {
        store.patchStatus({
            active: isActive,
            flashEnabled: streamingConfig?.flashEnabled !== false,
            flashDurationMs: streamingConfig?.flashDurationMs ?? 550,
            showSparklineTooltip: streamingConfig?.showSparklineTooltip !== false,
            showPnlExplain: diffConfig?.showPnlExplain !== false,
            explainPosition,
        });
    }, [
        store,
        isActive,
        streamingConfig?.flashEnabled,
        streamingConfig?.flashDurationMs,
        streamingConfig?.showSparklineTooltip,
        diffConfig?.showPnlExplain,
        explainPosition,
    ]);

    // Open the PnL Explain panel on the configured cell, again only when that cell changes,
    // so a visitor who closes the panel keeps it closed.
    const explainCell = diffConfig?.explainCell;
    const explainRow = explainCell && typeof explainCell.row === 'string' ? explainCell.row : '';
    const explainColumn = explainCell && typeof explainCell.column === 'string' ? explainCell.column : '';
    const explainRowLabel = explainCell?.rowLabel;
    const explainColumnLabel = explainCell?.columnLabel;
    useEffect(() => {
        if (!explainRow || !explainColumn) return;
        store.openExplainPanel({
            rowKey: explainRow,
            colId: explainColumn,
            rowLabel: explainRowLabel || explainRow.replace(/\|\|\|/g, ' › '),
            colLabel: explainColumnLabel || explainColumn,
        });
    }, [store, explainRow, explainColumn, explainRowLabel, explainColumnLabel]);

    // Apply declarative `streamUpdates` prop batches in client-side mode
    const clientSubscriptionOpenRef = useRef(false);
    const lastBatchRef = useRef<StreamUpdateBatch | null>(null);
    useEffect(() => {
        if (!streamUpdates || streamUpdates === lastBatchRef.current) return;
        lastBatchRef.current = streamUpdates;
        if (!serverSide && clientTransport && typeof clientTransport.applyStreamUpdates === 'function') {
            clientTransport.applyStreamUpdates({
                ...streamUpdates,
                keyFields: streamUpdates.keyFields || streamingConfig?.keyFields,
            });
            // Without an open subscription nobody else tells the grid that its data changed.
            if (!clientSubscriptionOpenRef.current) store.requestRefresh();
        }
    }, [store, streamUpdates, serverSide, clientTransport, streamingConfig?.keyFields]);

    // What makes another view: then the server is asked anew. Opened groups and the layout are told with the rows.
    const { state: tableState } = queryContext;
    const querySignature = useMemo(() => JSON.stringify([queryContext.table, queryContext.rowsAreGroups !== false, tableState
        ? Object.keys(tableState).filter((name) => !TOLD_WITH_ROWS.has(name)).sort().map((name) => [name, tableState[name]])
        : [
            queryContext.rowFields, queryContext.colFields, queryContext.valConfigs, queryContext.filters || {},
            queryContext.sorting || [], queryContext.customDimensions || [], queryContext.showRowTotals !== false,
            Boolean(queryContext.groupAllowUnbalanced), queryContext.unbalancedValues || null,
        ]]), [
        queryContext.table, queryContext.rowsAreGroups, tableState, queryContext.rowFields, queryContext.colFields,
        queryContext.valConfigs, queryContext.filters, queryContext.sorting, queryContext.customDimensions,
        queryContext.showRowTotals, queryContext.groupAllowUnbalanced, queryContext.unbalancedValues,
    ]);
    store.setLabels(queryContext.rowFields);

    const lastQuerySignatureRef = useRef<string>(querySignature);
    if (querySignature !== lastQuerySignatureRef.current) {
        lastQuerySignatureRef.current = querySignature;
        store.resetForQueryChange();
    }

    const resolvedTransport = streamingConfig?.transport && streamingConfig.transport !== 'auto'
        ? streamingConfig.transport
        : (!serverSide
            ? 'client'
            : (streamingConfig?.streamEndpoint ? 'sse' : 'dash'));

    useEffect(() => {
        if (!isActive || !queryContext.table) {
            store.patchStatus({ active: false, connectionStatus: 'idle' });
            return undefined;
        }

        // --- Mode 1: Client-Side Engine (DuckDB-Wasm / In-Memory) ---
        if (resolvedTransport === 'client' && clientTransport) {
            const engine = clientTransport.getSubscriptionEngine();
            const shape = {
                table: queryContext.table,
                rowFields: queryContext.rowFields,
                colFields: queryContext.colFields,
                valConfigs: queryContext.valConfigs,
                sorting: queryContext.sorting,
                filters: queryContext.filters,
                customDimensions: queryContext.customDimensions,
                showRowTotals: queryContext.showRowTotals,
                groupAllowUnbalanced: queryContext.groupAllowUnbalanced,
                unbalancedValues: queryContext.unbalancedValues,
                refreshOnly: queryContext.rowsAreGroups === false,
            };
            store.setDisplayKeyed(true);
            const cur = store.getStatus();
            let shownRevision: number | undefined = engine.getSourceRevision();
            // Frames wait until the chosen cadence has passed. None is left out: each says what changed since the last.
            const waiting: ProtocolV2Frame[] = [];
            let timer: ReturnType<typeof setTimeout> | null = null;
            let shownAt = 0;
            const show = () => {
                if (timer) clearTimeout(timer);
                timer = null;
                if (waiting.length > 0) shownAt = Date.now();
                waiting.splice(0).forEach((frame) => {
                    store.ingestFrame(frame);
                    if (typeof frame.seq === 'number') {
                        engine.acknowledge(subscription.subscriptionId, frame.seq);
                    }
                    // DuckDB may spell a member (a date, a NULL) otherwise than its source row, so such
                    // a row takes no patch: let the grid read its rows again.
                    if (frame.sourceRevision !== shownRevision && frame.type !== 'HEARTBEAT') {
                        shownRevision = frame.sourceRevision;
                        if (clientTransport.getTelemetry().coreServed) store.requestRefresh();
                    }
                });
            };
            const answer = (frame: ProtocolV2Frame | null | undefined) => {
                show();
                if (frame) store.ingestFrame(frame);
            };
            let compared = store.wantedBaseline();
            const { subscription, initialFrame } = engine.subscribe(shape, {
                baselineId: compared,
                sortLock: cur.sortLock,
                changedOnly: cur.changedOnly,
                listener: (frame) => {
                    waiting.push(frame);
                    const wait = shownAt + store.getStatus().cadenceMs - Date.now();
                    if (wait <= 0) show();
                    else if (!timer) timer = setTimeout(show, wait);
                },
                onRefreshNeeded: () => store.requestRefresh(),
            });
            clientSubscriptionOpenRef.current = true;
            store.ingestFrame(initialFrame);
            store.patchStatus({ baselines: engine.listBaselines() });
            const compare = () => {
                const wanted = store.wantedBaseline();
                if (wanted === compared) return;
                compared = wanted;
                answer(engine.setBaseline(subscription.subscriptionId, wanted));
            };
            const unsubscribeStatus = store.subscribeStatus(compare);
            compare();

            store.setControlHandlers({
                pause: () => answer(engine.pause(subscription.subscriptionId)),
                resume: () => answer(engine.resume(subscription.subscriptionId)),
                freeze: () => answer(engine.freeze(subscription.subscriptionId)?.frame),
                unfreeze: () => answer(engine.unfreeze(subscription.subscriptionId)),
                captureBaseline: (label) => {
                    const desc = engine.captureSnapshot(label, 'baseline');
                    store.patchStatus({ baselines: engine.listBaselines(), chosenBaseline: desc.snapshotId });
                },
                selectBaseline: (baselineId) => {
                    store.patchStatus({ chosenBaseline: baselineId });
                },
                setCadence: show,
                setSortLock: (mode) => answer(engine.updateOptions(subscription.subscriptionId, { sortLock: mode })),
                setChangedOnly: (enabled) => answer(engine.updateOptions(subscription.subscriptionId, { changedOnly: enabled })),
            });

            return () => {
                clientSubscriptionOpenRef.current = false;
                unsubscribeStatus();
                if (timer) clearTimeout(timer);
                engine.unsubscribe(subscription.subscriptionId);
            };
        }

        // --- Mode 2 & 3: Server-Side FastAPI SSE or Dash Fast-Lane ---
        store.setDisplayKeyed(false);
        if (typeof fetch !== 'function') return undefined;
        const kind: ServerKind = resolvedTransport === 'sse' ? 'sse' : 'dash';
        let closed = false;
        const connect = () => {
            store.patchStatus({
                connectionStatus: 'connecting', lastError: null, mode: null, message: null, freshness: null,
            });
            import(/* webpackChunkName: "pivot-live" */ './live/serverSubscription').then(({ connectToServer }) => {
                if (!closed) connectionRef.current = connectToServer(store, kind, () => serverInputsRef.current as ServerInputs);
            }, (error: unknown) => {
                if (closed) return;
                store.setControlHandlers({ reconnect: connect });
                store.patchStatus({ connectionStatus: 'error', lastError: String(error) });
            });
        };
        connect();
        return () => {
            closed = true;
            connectionRef.current?.close();
            connectionRef.current = null;
            store.endStream();
        };
    }, [
        isActive,
        resolvedTransport,
        clientTransport,
        querySignature,
        store,
        streamingConfig?.subscriptionEndpoint,
        streamingConfig?.streamEndpoint,
        streamingConfig?.dashEndpoint,
    ]);

    // The table may show other rows after any render; the connection finds out by itself whether it does.
    useEffect(() => { connectionRef.current?.changed(); });

    return store;
}
