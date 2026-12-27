import { useEffect, useRef } from 'react';
import type { ViewportSubscriptionStore } from './useViewportSubscriptionStore';

/** Least time between two reads that the stream causes. */
export const LIVE_ROWS_READ_MS = 2000;

/**
 * Read the visible rows again when a live change adds, removes or moves one.
 *
 * The stream patches the cells of rows that the table has. A new group would otherwise count in the totals and
 * stay invisible until the next scroll. During a pause or a freeze the table keeps its rows.
 */
export function useLiveTableRows(store: ViewportSubscriptionStore | null, enabled: boolean, refresh: () => void): void {
    const latest = useRef(refresh);
    latest.current = refresh;
    useEffect(() => {
        if (!store || !enabled) return undefined;
        let shown = store.getStatus().rowsRevision;
        let readAt = 0;
        let timer: ReturnType<typeof setTimeout> | null = null;
        const read = () => {
            timer = null;
            if (store.isHeld()) return;
            shown = store.getStatus().rowsRevision;
            readAt = Date.now();
            latest.current();
        };
        const follow = () => {
            if (timer || store.isHeld() || store.getStatus().rowsRevision === shown) return;
            timer = setTimeout(read, Math.max(0, readAt + LIVE_ROWS_READ_MS - Date.now()));
        };
        const unsubscribe = store.subscribeStatus(follow);
        return () => {
            unsubscribe();
            if (timer) clearTimeout(timer);
        };
    }, [store, enabled]);
}
