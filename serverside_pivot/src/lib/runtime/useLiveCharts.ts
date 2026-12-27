import { useEffect, useMemo, useRef, useState } from 'react';
import type { ViewportSubscriptionStore } from './useViewportSubscriptionStore';

/**
 * Charts beside a live table.
 *
 * A chart shows, for each row, the very figures that the table shows: they come from the same stream, so both
 * are at one revision, and a pause or a freeze holds both. Its rows are read from the server again only when
 * the stream cannot supply them: a row was added or removed, or the chart has rows outside the table's window.
 */

/** Least time between two redraws of the charts. The table itself may tick faster. */
export const CHART_REDRAW_MS = 500;
/** Least time between two reads of a chart's rows, and how long to rest after one, relative to its duration. */
export const CHART_READ_MS = 2000;
const CHART_READ_REST = 3;
const CHART_RETRY_MS = 10000;

/** In place of the signature of a chart's answered request: ask once more, and keep the data until then. */
export const READ_AGAIN = '';

type Row = Record<string, unknown>;
export interface ChartPaneData {
    readonly rows?: readonly Row[];
    readonly requestSignature?: string;
    readonly totalRows?: number | null;
    readonly [key: string]: unknown;
}
type PaneDataById = Readonly<Record<string, ChartPaneData>>;

export interface LiveChartClock {
    readonly live: boolean;
    readonly held: boolean;
    /** Changes when the charts are to be redrawn. */
    readonly version: number;
}

/** Follow the stream at the pace of the charts, and at once when a pause or a freeze begins or ends. */
export function useLiveChartClock(store: ViewportSubscriptionStore | null, enabled: boolean): LiveChartClock {
    const read = () => {
        const status = store?.getStatus();
        return {
            live: Boolean(enabled && status?.active && status.subscriptionId),
            held: Boolean(store?.isHeld()),
            data: `${status?.subscriptionId}:${status?.lastAckSeq}:${status?.changedRevision}`,
        };
    };
    const [clock, setClock] = useState(() => ({ ...read(), version: 0 }));
    useEffect(() => {
        if (!store || !enabled) return undefined;
        let shown = read();
        let drawnAt = Date.now();
        let timer: ReturnType<typeof setTimeout> | null = null;
        const draw = () => {
            if (timer) clearTimeout(timer);
            timer = null;
            drawnAt = Date.now();
            shown = read();
            setClock((previous) => ({ ...shown, version: previous.version + 1 }));
        };
        const follow = () => {
            const next = read();
            if (next.live !== shown.live || next.held !== shown.held) draw();
            else if (next.data !== shown.data && !timer) {
                timer = setTimeout(draw, Math.max(0, drawnAt + CHART_REDRAW_MS - Date.now()));
            }
        };
        draw();
        const unsubscribe = store.subscribeStatus(follow);
        return () => {
            unsubscribe();
            if (timer) clearTimeout(timer);
        };
    }, [store, enabled]);
    return clock;
}

const rowId = (row: unknown): unknown => {
    const item = row as { id?: unknown; _path?: unknown; _id?: unknown } | null;
    return item && (item._path ?? item.id ?? item._id);
};

/** The same rows until the next redraw, if only their figures changed. Another set of rows counts at once. */
export function useSteadyRows<T>(rows: readonly T[], clock: LiveChartClock): readonly T[] {
    const kept = useRef({ rows, version: clock.version });
    const same = clock.live && kept.current.version === clock.version && Array.isArray(rows)
        && Array.isArray(kept.current.rows) && rows.length === kept.current.rows.length
        && rows.every((row, index) => rowId(row) === rowId(kept.current.rows[index]));
    if (!same) kept.current = { rows, version: clock.version };
    return kept.current.rows;
}

const sameRow = (left: Row, right: Row | undefined): boolean => {
    if (left === right) return true;
    if (!right) return false;
    const keys = Object.keys(left);
    return keys.length === Object.keys(right).length && keys.every((key) => Object.is(left[key], right[key]));
};

/** The data of every chart, with the figures that the table shows. Data that did not change keeps its identity. */
export function useLiveChartPaneData(
    store: ViewportSubscriptionStore | null,
    clock: LiveChartClock,
    paneData: PaneDataById,
    lockedPaneIds: ReadonlySet<string>,
): PaneDataById {
    const shown = useRef<{ data: PaneDataById; read: PaneDataById }>({ data: paneData, read: paneData });
    return useMemo(() => {
        const previous = shown.current;
        const read: Record<string, ChartPaneData> = {};
        const data: Record<string, ChartPaneData> = {};
        Object.keys(paneData).forEach((id) => {
            const before = previous.read[id];
            // Rows that were asked for before the hold may be newer than the held table.
            const pane = clock.held && before && before.requestSignature === paneData[id]?.requestSignature
                ? before
                : paneData[id];
            read[id] = pane;
            data[id] = pane;
            if (!store || !clock.live || lockedPaneIds.has(id) || !Array.isArray(pane?.rows)) return;
            const old = previous.data[id];
            const rows = pane.rows.map((row: Row, index: number) => {
                const live = store.overlayShownRow(row);
                const last = old?.rows?.[index];
                return last && sameRow(live, last) ? last : live;
            });
            const unchanged = before === pane && old?.rows?.length === rows.length
                && rows.every((row: Row, index: number) => row === old.rows?.[index]);
            data[id] = unchanged ? old : { ...pane, rows };
        });
        shown.current = { data, read };
        return data;
    }, [store, clock, paneData, lockedPaneIds]);
}

interface PaneRead {
    data: ChartPaneData | undefined;
    changed: number;
    structure: number;
    startedAt: number;
    nextAt: number;
    /** The marks of the read in flight. */
    asked: { changed: number; structure: number } | null;
}

/**
 * Read a chart's rows again when the stream cannot bring them up to date.
 *
 * Marking a chart's answered request as `READ_AGAIN` makes the request queue send it once more. Its data stays
 * on screen until the answer comes, and one read is in flight at a time.
 */
export function useLiveChartReads(
    store: ViewportSubscriptionStore | null,
    clock: LiveChartClock,
    paneData: PaneDataById,
    candidates: readonly { paneId: string; signature: string }[],
    lockedPaneIds: ReadonlySet<string>,
    completedSignatures: { current: Record<string, string> },
): void {
    const reads = useRef<Record<string, PaneRead>>({});
    const [, wake] = useState(0);
    useEffect(() => {
        if (!store || !clock.live) return undefined;
        const { changedRevision, structureRevision } = store.getStatus();
        const now = Date.now();
        let soonest = Infinity;
        candidates.forEach(({ paneId, signature }) => {
            const data = paneData[paneId];
            if (lockedPaneIds.has(paneId)) {
                delete reads.current[paneId];
                return;
            }
            if (!data || data.requestSignature !== signature) {
                // Its first read is under way: what changes from now on may be missing from the answer.
                if (!reads.current[paneId] || reads.current[paneId].data) {
                    reads.current[paneId] = {
                        data: undefined, changed: 0, structure: 0, startedAt: now, nextAt: 0,
                        asked: { changed: changedRevision, structure: structureRevision },
                    };
                }
                return;
            }
            const read = reads.current[paneId] ??= {
                data, changed: 0, structure: 0, startedAt: 0, nextAt: 0, asked: null,
            };
            if (read.data !== data) {
                if (read.asked) Object.assign(read, read.asked);
                read.data = data;
                read.asked = null;
                read.nextAt = Math.max(read.startedAt + CHART_READ_MS, now + CHART_READ_REST * (now - read.startedAt));
            } else if (read.asked && completedSignatures.current[paneId] === signature) {
                read.asked = null; // it failed: the chart keeps its rows
                read.nextAt = now + CHART_RETRY_MS;
            }
            if (read.asked || clock.held || changedRevision <= read.changed) return;
            const rows = data.rows || [];
            const streamed = structureRevision <= read.structure && rows.every((row) => store.isRowStreamed(row))
                // Of more rows than the chart holds, other ones may now be the first.
                && !(typeof data.totalRows === 'number' && data.totalRows > rows.length);
            if (streamed) {
                read.changed = changedRevision;
                return;
            }
            if (now < read.nextAt) {
                soonest = Math.min(soonest, read.nextAt);
                return;
            }
            read.asked = { changed: changedRevision, structure: structureRevision };
            read.startedAt = now;
            completedSignatures.current[paneId] = READ_AGAIN;
        });
        if (soonest === Infinity) return undefined;
        const timer = setTimeout(() => wake((count) => count + 1), soonest - now);
        return () => clearTimeout(timer);
    });
}
