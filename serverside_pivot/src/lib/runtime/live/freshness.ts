/** What the live bar says about the age of the figures. */
import type { ReceivedFreshness, SubscriptionStatusSnapshot } from '../streamingTypes';

/** The server sends a message at least every five seconds: a view is not "Live" any more after two that did not come. */
export const LIVE_FOR_MS = 12_000;

export type LiveLabelKind =
    | 'live' | 'aged' | 'late' | 'rebuilding' | 'stopped' | 'offline' | 'off' | 'revoked' | 'frozen' | 'paused' | 'waiting';

export interface LiveLabel {
    readonly kind: LiveLabelKind;
    readonly text: string;
    /** What stands beside the text, smaller. */
    readonly detail: string | null;
}

/** The two clocks of a browser. Either of them may stand still: one while the computer sleeps, one when it is set. */
export interface Clocks {
    readonly at: number;
    readonly tick: number;
}

export const clocks = (): Clocks => {
    const at = Date.now();
    return { at, tick: typeof performance === 'undefined' ? at : performance.now() };
};

/** The age of the figures now, in milliseconds. */
export function ageOf(freshness: ReceivedFreshness, now: Clocks = clocks()): number {
    return freshness.ageMs + Math.max(0, now.at - freshness.at, now.tick - freshness.tick);
}

export function duration(ms: number): string {
    const seconds = Math.max(1, Math.round(ms / 1000));
    if (seconds < 60) return `${seconds} s`;
    const minutes = Math.floor(seconds / 60);
    if (minutes < 60) return `${minutes} min`;
    const hours = Math.floor(minutes / 60);
    return hours < 48 ? `${hours} h` : `${Math.floor(hours / 24)} days`;
}

/** The label of a view. Where nothing is known of its age, none is claimed. */
export function liveLabel(status: SubscriptionStatusSnapshot, now: Clocks = clocks()): LiveLabel {
    const { connectionStatus, freshness } = status;
    const label = (kind: LiveLabelKind, text: string, detail: string | null = null): LiveLabel => ({ kind, text, detail });
    const updated = freshness && `updated ${duration(ageOf(freshness, now))} ago`;
    if (connectionStatus === 'auth_revoked') return label('revoked', 'Access revoked');
    if (connectionStatus === 'refused') return label('off', 'Live off');
    if (connectionStatus === 'error') return label('offline', 'Offline', updated);
    if (status.frozenSnapshotId) return label('frozen', 'Frozen');
    if (status.paused) return label('paused', 'Paused', status.bufferedUpdates > 0 ? `+${status.bufferedUpdates}` : null);
    if (connectionStatus !== 'live') return label('waiting', connectionStatus === 'resyncing' ? 'Resyncing' : 'Connecting', updated);
    if (!freshness) return status.mode ? label('rebuilding', 'Rebuilding') : label('live', 'Live');
    if (freshness.state === 'stopped') return label('stopped', 'Stopped', updated);
    const age = ageOf(freshness, now);
    const limit = freshness.maxStalenessMs;
    if (limit !== null && age > limit) return label('late', `Late by ${duration(age - limit)}`);
    if (freshness.state === 'rebuilding') return label('rebuilding', 'Rebuilding', updated);
    if (freshness.state === 'live' && age <= LIVE_FOR_MS) return label('live', 'Live');
    return label('aged', `Updated ${duration(age)} ago`);
}
