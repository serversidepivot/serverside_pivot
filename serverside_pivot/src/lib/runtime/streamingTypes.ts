/**
 * Protocol V2 streaming & baseline diff contracts shared across:
 * - Server-side FastAPI SSE (`/v1/runtime/stream` + `/v1/runtime/subscription`)
 * - Server-side Dash same-origin fast-lane (`/_serverside_pivot/subscription`)
 * - Client-side in-browser engine (`ClientSubscriptionEngine` over DuckDB-Wasm / memory)
 */

export type DiffDisplayMode = 'value' | 'delta' | 'pctDelta' | 'split';

export type SortLockMode = 'in_place' | 'live_rank';

export type SubscriptionTransportKind = 'auto' | 'sse' | 'dash' | 'client';

export interface WireDecimal {
    readonly __decimal__: string;
    readonly scale?: number;
}

export function isWireDecimal(value: unknown): value is WireDecimal {
    return (
        value !== null
        && typeof value === 'object'
        && !Array.isArray(value)
        && typeof (value as { __decimal__?: unknown }).__decimal__ === 'string'
    );
}

/** Decode a Protocol V2 wire value into a JS number (for charts/bars) or keep primitive. */
export function decodeWireNumeric(value: unknown): number | null {
    if (value === null || value === undefined) return null;
    if (typeof value === 'number') return Number.isFinite(value) ? value : null;
    if (isWireDecimal(value)) {
        const parsed = Number(value.__decimal__);
        return Number.isFinite(parsed) ? parsed : null;
    }
    if (typeof value === 'string') {
        const trimmed = value.trim();
        if (!trimmed) return null;
        const parsed = Number(trimmed);
        return Number.isFinite(parsed) ? parsed : null;
    }
    return null;
}

/** Format an exact WireDecimal string with optional grouping without IEEE-754 rounding loss. */
export function formatWireDecimalString(wire: WireDecimal, decimalPlaces?: number | null): string {
    const raw = wire.__decimal__.trim();
    const neg = raw.startsWith('-');
    const unsigned = neg ? raw.slice(1) : raw;
    const dotIdx = unsigned.indexOf('.');
    const intPart = dotIdx >= 0 ? unsigned.slice(0, dotIdx) : unsigned;
    let fracPart = dotIdx >= 0 ? unsigned.slice(dotIdx + 1) : '';
    const groupedInt = intPart.replace(/\B(?=(\d{3})+(?!\d))/g, ',');
    if (typeof decimalPlaces === 'number' && Number.isFinite(decimalPlaces) && decimalPlaces >= 0) {
        const d = Math.floor(decimalPlaces);
        if (d === 0) return `${neg ? '-' : ''}${groupedInt}`;
        if (fracPart.length < d) {
            fracPart = fracPart.padEnd(d, '0');
        } else if (fracPart.length > d) {
            fracPart = fracPart.slice(0, d);
        }
    }
    return fracPart ? `${neg ? '-' : ''}${groupedInt}.${fracPart}` : `${neg ? '-' : ''}${groupedInt}`;
}

export interface StreamingConfig {
    readonly enabled?: boolean;
    readonly transport?: SubscriptionTransportKind;
    /** FastAPI subscription endpoint (default `/v1/runtime/subscription`). */
    readonly subscriptionEndpoint?: string;
    /** FastAPI SSE endpoint (default `/v1/runtime/stream`). */
    readonly streamEndpoint?: string;
    /** Dash fast-lane endpoint (default `/_serverside_pivot/subscription`). */
    readonly dashEndpoint?: string;
    /** Least time between two updates of the view, in milliseconds (default 250). */
    readonly cadenceMs?: number;
    /** Default sort lock mode (`in_place` prevents row jumping during live ticks). */
    readonly sortLock?: SortLockMode;
    /** Enable GPU directional flash animations on cell ticks (default true). */
    readonly flashEnabled?: boolean;
    /** Flash duration in milliseconds (default 550). */
    readonly flashDurationMs?: number;
    /** Show live rolling 30-point sparkline inside cell hover tooltip (default true). */
    readonly showSparklineTooltip?: boolean;
    /** Primary key fields for client-side stream mutation batches. */
    readonly keyFields?: readonly string[];
    /** Optional HTTP headers forwarded to FastAPI endpoints. */
    readonly headers?: Readonly<Record<string, string>>;
}

/** In place of the id of a baseline: what the view was when it was opened. */
export const START = 'start';

export interface DiffConfig {
    readonly enabled?: boolean;
    readonly baselineId?: string | null;
    /** False: a live pivot has no baseline until the viewer or `baselineId` gives it one. */
    readonly compareWithStart?: boolean;
    readonly baselineLabel?: string | null;
    readonly displayMode?: DiffDisplayMode;
    readonly changedOnly?: boolean;
    readonly showPnlExplain?: boolean;
    /** Opens the PnL Explain panel on this cell when the pivot loads. */
    readonly explainCell?: ExplainCellConfig | null;
    /** The side of the table the PnL Explain panel docks on (default 'right'). */
    readonly explainPosition?: ExplainPosition;
}

export type ExplainPosition = 'left' | 'right';

export interface ExplainCellConfig {
    /** The row's path, its members joined by '|||' (e.g. 'Equities|||Europe'). */
    readonly row: string;
    /** The column id (e.g. 'pnl_sum', or '2026-12_pnl_sum' under a column field). */
    readonly column: string;
    readonly rowLabel?: string;
    readonly columnLabel?: string;
}

export interface StreamUpdateBatch {
    readonly mode?: 'insert' | 'update' | 'upsert' | 'delete';
    readonly rows?: readonly Record<string, unknown>[];
    readonly keyFields?: readonly string[];
    readonly batchId?: string | number;
}

export interface VarianceDriver {
    readonly path: string;
    readonly label: string;
    readonly delta: unknown;
    readonly pctDelta?: number | null;
}

export interface BaselineCellDiff {
    readonly baselineValue: unknown;
    readonly delta: unknown;
    readonly pctDelta: number | null;
    readonly deltaUnit?: 'abs' | 'pp';
}

export interface StreamCellPatch {
    readonly rowKey: string;
    readonly displayPath?: string;
    readonly colId: string;
    readonly value: unknown;
    readonly prevValue?: unknown;
    readonly delta?: unknown;
    readonly pctDelta?: number | null;
    readonly direction?: 'up' | 'down' | 'flat' | null;
    readonly baseline?: BaselineCellDiff | null;
    /** The children that moved this cell the most since the baseline, for PnL Explain. */
    readonly varianceDrivers?: readonly VarianceDriver[];
    /** The value is older than the frame's revision: the server is recomputing it. */
    readonly syncing?: boolean;
}

export interface StreamRowPatch {
    readonly op: 'insert' | 'update' | 'remove';
    readonly rowKey: string;
    readonly displayPath?: string;
    readonly row?: Record<string, unknown>;
    readonly index?: number;
}

export interface BaselineDescriptor {
    readonly snapshotId: string;
    readonly label: string;
    readonly kind: 'baseline' | 'freeze_snapshot' | 'start';
    readonly sourceRevision: number;
    readonly schemaVersion?: string;
    readonly strategy?: string;
    readonly createdAt: number;
    readonly expiresAt?: number;
    readonly immutableVerified?: boolean;
}

/** How old a live view is, by the clock of the server. */
export interface LiveFreshness {
    /** `late`: older than the settings of its table allow. `rebuilding`: read again as a whole. `stopped`: not followed any more. */
    readonly state: 'live' | 'refreshed' | 'late' | 'rebuilding' | 'stopped';
    readonly ageMs: number;
    /** How old it may be, or null if nobody promised to read it again. */
    readonly maxStalenessMs: number | null;
}

/** A freshness, and what the two clocks of the browser said when it came: its age goes on counting from there. */
export interface ReceivedFreshness extends LiveFreshness {
    readonly at: number;
    readonly tick: number;
}

/** A row that entered, left or moved in the window of the view. */
export interface StreamRowOp {
    readonly op: 'insert' | 'remove' | 'move';
    readonly canonicalPath?: string;
    readonly rowId?: string;
    /** All figures of an inserted row. */
    readonly rowData?: Record<string, unknown>;
}

export interface ProtocolV2Frame {
    readonly type: 'SNAPSHOT' | 'PATCH' | 'HEARTBEAT' | 'INVALIDATE' | 'AUTH_REVOKED' | 'ERROR';
    readonly protocolVersion?: number;
    readonly subscriptionId?: string;
    readonly serverEpochId?: string;
    readonly queryEpoch?: number;
    readonly schemaVersion?: string;
    readonly sourceRevision?: number;
    readonly seq?: number;
    readonly baseSeq?: number;
    readonly totalRows?: number;
    /** The rows of the view, expanded groups included. */
    readonly rowCount?: number;
    /** Rows of the window that were inserted, removed or moved. */
    readonly rowOps?: readonly StreamRowOp[];
    readonly rows?: readonly Record<string, unknown>[];
    readonly grandTotal?: Record<string, unknown> | null;
    readonly cellPatches?: readonly StreamCellPatch[];
    readonly rowPatches?: readonly StreamRowPatch[];
    /** The last revision that changed anything in the view. */
    readonly changedRevision?: number;
    /** The last revision that added or removed a row or a column of the view. */
    readonly structureRevision?: number;
    readonly bufferedUpdates?: number;
    readonly paused?: boolean;
    readonly frozenSnapshotId?: string | null;
    readonly baselineId?: string | null;
    readonly baselineLabel?: string | null;
    /** The start of the view, which it can be compared with. The time is in seconds, by the clock of the server. */
    readonly start?: { readonly id: string; readonly createdAt: number; readonly sourceRevision?: number };
    readonly sortLock?: SortLockMode;
    /** How the server keeps the view up to date (`visible_reload`: the table's own rows are read again). */
    readonly mode?: string;
    readonly freshness?: LiveFreshness;
    /** False: the rows on the screen are not the ones that the table has now, so read them again. */
    readonly rowsCurrent?: boolean;
    /** For the viewer: why the view stopped, or why something was refused. */
    readonly message?: string;
    /** For the viewer: why the server cannot freeze the table or capture a baseline of it. */
    readonly noCopy?: string;
    readonly reason?: string;
    readonly error?: string;
    readonly timestamp?: number;
}

export type RowLifecycleKind = 'normal' | 'new' | 'removed';

export interface CellLiveMeta {
    readonly rowKey: string;
    readonly colId: string;
    readonly value: unknown;
    readonly prevValue: unknown;
    readonly tickSeq: number;
    readonly tickDir: 'up' | 'down' | null;
    readonly tickDelta: unknown;
    readonly tickPct: number | null;
    readonly baselineValue: unknown;
    readonly baselineDelta: unknown;
    readonly baselinePct: number | null;
    readonly deltaUnit: 'abs' | 'pp';
    readonly sparklineHistory: readonly number[];
    readonly varianceDrivers: readonly VarianceDriver[];
    readonly rowLifecycle: RowLifecycleKind;
    /** The value is older than the revision of its row: a newer one is being computed. */
    readonly softStale: boolean;
    readonly updatedAt: number;
}

export type ConnectionStatus =
    | 'idle'
    | 'connecting'
    | 'live'
    | 'paused'
    | 'frozen'
    | 'resyncing'
    | 'auth_revoked'
    /** The server does not keep this view up to date: the table shows its normal answers. */
    | 'refused'
    | 'error';

export interface PinnedExplainCell {
    readonly rowKey: string;
    readonly colId: string;
    readonly rowLabel: string;
    readonly colLabel: string;
}

export interface SubscriptionStatusSnapshot {
    readonly active: boolean;
    readonly connectionStatus: ConnectionStatus;
    readonly mode: string | null;
    readonly message: string | null;
    readonly noCopy: string | null;
    readonly freshness: ReceivedFreshness | null;
    readonly subscriptionId: string | null;
    readonly serverEpochId: string | null;
    readonly sourceRevision: number;
    /** The last revision that changed the view, and the last that added or removed one of its rows or columns. */
    readonly changedRevision: number;
    readonly structureRevision: number;
    readonly lastAckSeq: number;
    readonly queryEpoch: number;
    readonly paused: boolean;
    readonly bufferedUpdates: number;
    readonly frozenSnapshotId: string | null;
    readonly frozenRevision: number | null;
    readonly cadenceMs: number;
    readonly sortLock: SortLockMode;
    readonly diffDisplayMode: DiffDisplayMode;
    readonly changedOnly: boolean;
    /** What the figures are compared with now. */
    readonly activeBaselineId: string | null;
    readonly activeBaselineLabel: string | null;
    /** What the viewer wants to compare them with: `START`, the id of a baseline, or null for nothing. */
    readonly chosenBaseline: string | null;
    /** The start of the view, once it is kept. */
    readonly start: { readonly id: string; readonly label: string } | null;
    /** The preview of PnL Explain is open. */
    readonly previewing: boolean;
    readonly baselines: readonly BaselineDescriptor[];
    readonly lastError: string | null;
    readonly lastFrameAt: number | null;
    readonly tickCount: number;
    readonly flashEnabled: boolean;
    readonly flashDurationMs: number;
    readonly showSparklineTooltip: boolean;
    readonly showPnlExplain: boolean;
    readonly pinnedExplainCell: PinnedExplainCell | null;
    readonly explainPosition: ExplainPosition;
}
