/**
 * Institutional Live Stream & Baseline Diff Control Strip.
 *
 * Renders directly above the pivot grid ONLY when streaming or baseline diff is active.
 * Subscribes exclusively to `ViewportSubscriptionStore.subscribeStatus`, isolating
 * toolbar updates from grid cells.
 *
 * Layout: [status] [stream: pause · freeze · cadence · order] [compare: baseline · selector · mode · changed only]
 * and below it, only when there is something to say: why a view is stopped, or why a command was refused.
 * Each group is one segmented container of ghost controls styled from the pivot theme tokens, so the
 * strip matches the rest of the workspace in every theme. Controls carry text labels while the strip
 * has room and collapse to icon-only (labels move to tooltips / aria-labels) in narrow panes.
 */

import React from 'react';
import ThemedSelect from './ThemedSelect';
import { withAlpha } from '../utils/styles';
import {
    atTime,
    useExternalStoreSnapshot,
    type ViewportSubscriptionStore,
} from '../runtime/useViewportSubscriptionStore';
import { duration, liveLabel, type LiveLabelKind } from '../runtime/live/freshness';
import { START, type DiffDisplayMode, type SubscriptionStatusSnapshot } from '../runtime/streamingTypes';

export interface LiveStreamDiffBarProps {
    readonly store?: ViewportSubscriptionStore | null;
    readonly theme?: Record<string, unknown> | null;
}

const CADENCE_OPTIONS = [100, 250, 500, 1000] as const;
const DISPLAY_MODES: ReadonlyArray<{ readonly id: DiffDisplayMode; readonly label: string; readonly title: string }> = [
    { id: 'value', label: 'Val', title: 'Show live value' },
    { id: 'delta', label: 'Δ', title: 'Show absolute variance vs baseline/tick' },
    { id: 'pctDelta', label: '%Δ', title: 'Show percentage / pp variance' },
    { id: 'split', label: 'Split', title: 'Show live value + signed variance badge' },
];
/** Height of a control inside a group; the group adds 2px padding + 1px border on each side. */
const CONTROL_HEIGHT = 24;

/* ------------------------------------------------------------------ icons */
const svgProps = {
    width: 14,
    height: 14,
    viewBox: '0 0 24 24',
    fill: 'none',
    stroke: 'currentColor',
    strokeWidth: 2,
    strokeLinecap: 'round' as const,
    strokeLinejoin: 'round' as const,
    'aria-hidden': true,
};
const IconPause = () => <svg {...svgProps}><path d="M9 5v14M15 5v14" strokeWidth={2.6} /></svg>;
const IconPlay = () => <svg {...svgProps}><path d="M8 5.5v13l10.5-6.5z" fill="currentColor" strokeWidth={1.5} /></svg>;
const IconSnowflake = () => (
    <svg {...svgProps}>
        <path d="M12 2v20M3.3 7l17.4 10M3.3 17l17.4-10" />
        <path d="M9.5 3.5 12 6l2.5-2.5M9.5 20.5 12 18l2.5 2.5M3 10.4l3.4-.9-.9-3.4M21 13.6l-3.4.9.9 3.4M5.5 17.9l.9-3.4-3.4-.9M18.5 6.1l-.9 3.4 3.4.9" />
    </svg>
);
const IconLock = () => <svg {...svgProps}><rect x="5" y="11" width="14" height="10" rx="2" /><path d="M8 11V7a4 4 0 0 1 8 0v4" /></svg>;
const IconRank = () => <svg {...svgProps}><path d="M7 4v16M3 8l4-4 4 4M17 20V4M13 16l4 4 4-4" /></svg>;
const IconCamera = () => <svg {...svgProps}><path d="M4 8h3l2-3h6l2 3h3a1 1 0 0 1 1 1v10a1 1 0 0 1-1 1H4a1 1 0 0 1-1-1V9a1 1 0 0 1 1-1z" /><circle cx="12" cy="13.5" r="3.5" /></svg>;
const IconFilterDelta = () => <svg {...svgProps}><path d="M4 5h16l-6 7.5V19l-4-2v-4.5z" /></svg>;
const IconRefresh = () => <svg {...svgProps}><path d="M20 11a8 8 0 1 0-2.3 5.7M20 4v7h-7" /></svg>;
const IconClock = () => <svg {...svgProps}><circle cx="12" cy="12" r="9" /><path d="M12 7v5l3 2" /></svg>;

/* ------------------------------------------------------- width tracking */
/**
 * Labels are shown while they fit. When the labelled strip overflows, it switches to
 * icon-only and remembers the labelled width, switching back once the strip is wide enough.
 * `contentKey` names the label-affecting state (paused, frozen, baseline picker, ...): when it
 * changes the labelled width is unknown again, so the labelled layout is re-tried. Both passes
 * run in a layout effect, so the trial never paints.
 */
function useFitsLabels(contentKey: string): [(node: HTMLDivElement | null) => void, boolean] {
    const [node, setNode] = React.useState<HTMLDivElement | null>(null);
    const [compact, setCompact] = React.useState(false);
    const labelledWidthRef = React.useRef(0);
    const compactRef = React.useRef(false);
    compactRef.current = compact;
    const measuredKeyRef = React.useRef(contentKey);

    const measure = React.useCallback(() => {
        if (!node) return;
        if (!compactRef.current) {
            labelledWidthRef.current = node.scrollWidth;
            if (node.scrollWidth > node.clientWidth + 1) setCompact(true);
        } else if (labelledWidthRef.current > 0 && node.clientWidth >= labelledWidthRef.current) {
            setCompact(false);
        }
    }, [node]);

    React.useLayoutEffect(() => {
        if (measuredKeyRef.current === contentKey) return;
        measuredKeyRef.current = contentKey;
        if (compactRef.current) setCompact(false);
    }, [contentKey]);

    // Re-check fit only when layout-affecting content or compact mode changes;
    // ResizeObserver handles container width changes without forcing reflow on live ticks.
    React.useLayoutEffect(measure, [measure, contentKey, compact]);

    React.useEffect(() => {
        if (!node || typeof ResizeObserver === 'undefined') return undefined;
        const observer = new ResizeObserver(measure);
        observer.observe(node);
        return () => observer.disconnect();
    }, [node, measure]);
    return [setNode, compact];
}

const tokenOf = (theme: Record<string, unknown> | null | undefined, key: string, fallback: string): string => {
    const value = theme ? theme[key] : undefined;
    return typeof value === 'string' && value ? value : fallback;
};

type Tone = { readonly dot: string; readonly fg: string };

/** The tones of the strip: green for live, amber for what is older than it should be, red for what does not work. */
const tonesOf = (theme: Record<string, unknown> | null | undefined): Record<LiveLabelKind, Tone> => {
    const isDark = Boolean(theme && theme.isDark);
    const primary = tokenOf(theme, 'primary', '#4F46E5');
    const good = { dot: '#10B981', fg: isDark ? '#34D399' : '#047857' };
    const calm = { dot: '#0EA5E9', fg: isDark ? '#38BDF8' : '#0369A1' };
    const held = { dot: '#F59E0B', fg: isDark ? '#FCD34D' : '#B45309' };
    const error = { dot: '#EF4444', fg: isDark ? '#FCA5A5' : '#B91C1C' };
    const sync = { dot: primary, fg: isDark ? tokenOf(theme, 'sortedHeaderText', primary) : primary };
    return {
        live: good, aged: calm, late: held, rebuilding: sync, waiting: sync, paused: held, offline: held,
        frozen: { dot: '#06B6D4', fg: isDark ? '#67E8F9' : '#0E7490' },
        stopped: error, revoked: error, off: { dot: '#94A3B8', fg: isDark ? '#CBD5E1' : '#475569' },
    };
};

/** How often the age is counted on. */
const AGE_TICK_MS = 1000;

/**
 * How old the figures are, in words. It counts on by itself: nothing else in the strip is drawn again for it, and a
 * screen reader is told of the kind of label, not of each second.
 */
const StatusPill: React.FC<{
    readonly status: SubscriptionStatusSnapshot;
    readonly theme?: Record<string, unknown> | null;
    readonly title: string;
}> = ({ status, theme, title }) => {
    const [, countOn] = React.useState(0);
    const current = liveLabel(status);
    const { kind } = current;
    const counts = Boolean(status.freshness) && kind !== 'frozen' && kind !== 'paused';
    React.useEffect(() => {
        if (!counts) return undefined;
        const timer = setInterval(() => countOn((n) => n + 1), AGE_TICK_MS);
        return () => clearInterval(timer);
    }, [counts]);
    const isDark = Boolean(theme && theme.isDark);
    const tone = tonesOf(theme)[kind];
    const border = tokenOf(theme, 'border', isDark ? 'rgba(255,255,255,0.10)' : '#e0e0e0');
    const textSec = tokenOf(theme, 'textSec', isDark ? '#CBD5E1' : '#757575');
    const surface = isDark
        ? tokenOf(theme, 'surfaceInset', tokenOf(theme, 'background', '#11161E'))
        : tokenOf(theme, 'background', '#ffffff');
    return (
        <span
            data-live-status-pill="true"
            data-live-label={kind}
            role="status"
            aria-live="off"
            title={title}
            style={{
                display: 'inline-flex',
                alignItems: 'center',
                gap: '7px',
                height: `${CONTROL_HEIGHT + 6}px`,
                padding: '0 11px 0 10px',
                borderRadius: '999px',
                border: `1px solid ${withAlpha(tone.dot, isDark ? 0.38 : 0.32, border)}`,
                background: withAlpha(tone.dot, isDark ? 0.12 : 0.08, surface) as string,
                color: tone.fg,
                fontSize: '12px',
                fontWeight: 600,
                whiteSpace: 'nowrap',
                flexShrink: 0,
                fontVariantNumeric: 'tabular-nums',
                boxSizing: 'border-box',
            }}
        >
            <span
                className={kind === 'live' ? 'sp-live-dot-pulse' : undefined}
                style={{ width: '7px', height: '7px', borderRadius: '50%', background: tone.dot, flexShrink: 0 }}
            />
            <span>{current.text}</span>
            {current.detail && <span style={{ color: textSec, fontWeight: 500 }}>{current.detail}</span>}
        </span>
    );
};

export const LiveStreamDiffBar: React.FC<LiveStreamDiffBarProps> = React.memo(({ store, theme }) => {
    const status = useExternalStoreSnapshot(
        store ? store.subscribeStatus : () => () => undefined,
        store ? store.getStatus : () => null,
    );
    // Freeze snapshots are private to the subscription; only real baselines are comparison targets.
    const baselines = status ? status.baselines.filter((b) => b.kind !== 'freeze_snapshot') : [];
    // The kind of label only: an age that counts on does not measure the strip again.
    const labelKind = status ? liveLabel(status).kind : '';
    const heldDetail = status ? String(status.paused ? status.bufferedUpdates : '').length : 0;
    const [barRef, compact] = useFitsLabels(status
        ? [status.paused, Boolean(status.frozenSnapshotId), status.connectionStatus, labelKind, baselines.length, status.chosenBaseline, Boolean(status.start), status.sortLock, Boolean(status.lastError), heldDetail].join('|')
        : '');

    if (!store || !status || !status.active) return null;

    /* ---- theme tokens (same ones the rest of the workspace uses) ---- */
    const isDark = Boolean(theme && theme.isDark);
    const primary = tokenOf(theme, 'primary', '#4F46E5');
    const border = tokenOf(theme, 'border', isDark ? 'rgba(255,255,255,0.10)' : '#e0e0e0');
    const text = tokenOf(theme, 'text', isDark ? '#F8FAFC' : '#212121');
    const textSec = tokenOf(theme, 'textSec', isDark ? '#CBD5E1' : '#757575');
    const barBg = tokenOf(theme, 'headerSubtleBg', tokenOf(theme, 'headerBg', isDark ? '#171A21' : '#f0f0f0'));
    const groupBg = isDark
        ? tokenOf(theme, 'surfaceInset', tokenOf(theme, 'background', '#11161E'))
        : tokenOf(theme, 'background', '#ffffff');
    const selectedBg = tokenOf(theme, 'select', withAlpha(primary, 0.14, 'rgba(79,70,229,0.12)') as string);
    const selectedFg = isDark ? tokenOf(theme, 'sortedHeaderText', primary) : primary;

    /* ---- semantic status ---- */
    const isConnected = Boolean(status.subscriptionId)
        && ['live', 'paused', 'frozen'].includes(status.connectionStatus);
    const isFrozen = Boolean(status.frozenSnapshotId);
    const isRefused = status.connectionStatus === 'refused';
    // The server holds no figures of such a view: there is nothing to keep, and nothing to compare with.
    const notHeld = status.mode === 'visible_reload'
        ? 'Not for this pivot: its rows are read again after each change (a tree, a report with levels, or a large pivot)'
        : (isRefused ? 'Live is off for this pivot' : null);
    // The last figures of a stopped view can still be compared, but none will come: there is nothing to hold or to order.
    const stopped = status.freshness?.state === 'stopped' ? status.message || 'Live has stopped for this pivot' : null;
    const notHeldNow = notHeld || stopped;
    // Freeze and Baseline keep a copy of the table. A baseline that server code captured can be chosen without one.
    const noCopy = notHeldNow || status.noCopy;
    const isOffline = status.connectionStatus === 'error' || status.connectionStatus === 'auth_revoked';
    // Why the figures do not go on, or why a command was refused: the viewer has to be able to read it. A connection
    // that comes back by itself does not move the table.
    const message = isOffline ? null : status.lastError || status.message;
    let statusTitle = [
        status.lastError || (status.mode === 'exact_incremental' ? 'Each change is applied as it comes' : 'The database is read again when it changes'),
        status.sourceRevision > 0 ? `revision ${status.sourceRevision}` : null,
        status.freshness && status.freshness.maxStalenessMs !== null ? `at most ${duration(status.freshness.maxStalenessMs)} old` : null,
    ].filter(Boolean).join(' · ');
    if (isFrozen) {
        statusTitle = `Showing an immutable snapshot at revision ${status.frozenRevision ?? status.sourceRevision}. Live updates are held until you unfreeze.`;
    } else if (status.paused) {
        statusTitle = `Live updates paused${status.bufferedUpdates > 0 ? ` · ${status.bufferedUpdates} updates queued` : ''}. Resume to apply them.`;
    }

    const messageTone = tonesOf(theme)[isRefused ? 'offline' : 'stopped'];

    /* ---- styles ---- */
    const groupStyle: React.CSSProperties = {
        display: 'inline-flex',
        alignItems: 'center',
        gap: '2px',
        padding: '2px',
        borderRadius: '8px',
        border: `1px solid ${border}`,
        background: groupBg,
        flexShrink: 0,
        boxSizing: 'border-box',
    };
    const controlStyle = (pressed: boolean, disabled = false): React.CSSProperties => ({
        display: 'inline-flex',
        alignItems: 'center',
        justifyContent: 'center',
        gap: '6px',
        height: `${CONTROL_HEIGHT}px`,
        minWidth: `${CONTROL_HEIGHT}px`,
        padding: compact ? '0 5px' : '0 8px',
        borderRadius: '6px',
        border: 'none',
        background: pressed ? selectedBg : 'transparent',
        color: pressed ? selectedFg : textSec,
        fontSize: '12px',
        fontWeight: pressed ? 600 : 500,
        lineHeight: 1,
        cursor: disabled ? 'not-allowed' : 'pointer',
        opacity: disabled ? 0.4 : 1,
        whiteSpace: 'nowrap',
        flexShrink: 0,
        fontVariantNumeric: 'tabular-nums',
        boxSizing: 'border-box',
    });
    const selectTriggerStyle = (highlighted: boolean, maxWidth?: string): React.CSSProperties => ({
        height: `${CONTROL_HEIGHT}px`,
        minHeight: `${CONTROL_HEIGHT}px`,
        padding: '0 6px 0 8px',
        border: 'none',
        borderRadius: '6px',
        background: highlighted ? selectedBg : 'transparent',
        color: highlighted ? selectedFg : textSec,
        fontSize: '12px',
        fontWeight: highlighted ? 600 : 500,
        flexShrink: 0,
        ...(maxWidth ? { maxWidth } : {}),
    });
    const separator = <span aria-hidden="true" style={{ width: '1px', height: '14px', margin: '0 2px', background: border, flexShrink: 0 }} />;
    const label = (value: string) => (compact ? null : <span>{value}</span>);

    const pauseLabel = status.paused ? 'Resume Live' : 'Pause Live';
    const freezeLabel = isFrozen ? 'Unfreeze Snapshot' : 'Freeze Snapshot';
    const sortLockLabel = status.sortLock === 'in_place' ? 'In-Place Sort Lock' : 'Live Rank';

    return (
        <>
        <div
            ref={barRef}
            role="toolbar"
            aria-label="Live stream controls"
            data-live-stream-diff-bar="true"
            data-connection-status={status.connectionStatus}
            data-live-mode={status.mode || undefined}
            data-compact={compact ? 'true' : 'false'}
            style={{
                display: 'flex',
                alignItems: 'center',
                flexWrap: 'nowrap',
                overflowX: 'auto',
                gap: '8px',
                padding: '6px 10px',
                borderBottom: `1px solid ${border}`,
                background: barBg,
                color: text,
                fontSize: '12px',
                lineHeight: 1.2,
                userSelect: 'none',
                scrollbarWidth: 'none',
            }}
        >
            <StatusPill status={status} theme={theme} title={statusTitle} />

            {(isRefused || status.connectionStatus === 'error') && (
                <button
                    type="button"
                    className="sp-btn sp-btn-subtle"
                    data-live-reconnect-btn="true"
                    aria-label="Reconnect"
                    onClick={store.reconnect}
                    title={status.lastError || 'Reconnect live subscription'}
                    style={{ ...controlStyle(false), border: `1px solid ${border}`, background: groupBg, color: text, height: `${CONTROL_HEIGHT + 6}px`, padding: '0 10px' }}
                >
                    <IconRefresh />{label('Reconnect')}
                </button>
            )}

            {/* Stream group: Pause Live (visual hold) vs Freeze Snapshot (retained immutable snapshot) */}
            <div role="group" aria-label="Stream" style={groupStyle}>
                <button
                    type="button"
                    className="sp-btn sp-btn-ghost"
                    data-live-pause-btn="true"
                    aria-label={pauseLabel}
                    disabled={!isConnected || isFrozen || (Boolean(stopped) && !status.paused)}
                    aria-pressed={status.paused}
                    onClick={status.paused ? store.resumeLive : store.pauseLive}
                    title={isFrozen
                        ? 'Unfreeze the snapshot to pause live updates'
                        : (!isConnected
                            ? 'Stream disconnected'
                            : (status.paused ? 'Resume live updates and apply queued ticks' : stopped || 'Pause live updates (incoming ticks are queued)'))}
                    style={controlStyle(status.paused, !isConnected || isFrozen || (Boolean(stopped) && !status.paused))}
                >
                    {status.paused ? <IconPlay /> : <IconPause />}
                    {label(status.paused ? 'Resume' : 'Pause')}
                </button>

                <button
                    type="button"
                    className="sp-btn sp-btn-ghost"
                    data-live-freeze-btn="true"
                    aria-label={freezeLabel}
                    disabled={!isConnected || (Boolean(noCopy) && !isFrozen)}
                    aria-pressed={isFrozen}
                    onClick={isFrozen ? store.unfreezeSnapshot : store.freezeSnapshot}
                    title={!isConnected
                        ? 'Stream disconnected'
                        : (isFrozen
                            ? 'Release the snapshot and return to the live stream'
                            : noCopy || 'Freeze the grid on an immutable snapshot for consistent scrolling & export')}
                    style={controlStyle(isFrozen, !isConnected || (Boolean(noCopy) && !isFrozen))}
                >
                    <IconSnowflake />
                    {label(isFrozen ? 'Unfreeze' : 'Freeze')}
                </button>

                {separator}

                {!compact && (
                    <span aria-hidden="true" style={{ display: 'inline-flex', color: textSec, opacity: 0.7, paddingLeft: '4px' }}>
                        <IconClock />
                    </span>
                )}
                <ThemedSelect
                    aria-label="Stream cadence"
                    title="Stream cadence: how often live ticks are applied"
                    size="sm"
                    value={String(status.cadenceMs)}
                    onChange={(e: { target: { value: string } }) => store.setCadenceMs(Number(e.target.value) || 250)}
                    options={CADENCE_OPTIONS.map((ms) => ({ value: String(ms), label: ms >= 1000 ? `${ms / 1000}s` : `${ms}ms` }))}
                    style={selectTriggerStyle(false)}
                />

                {separator}

                <button
                    type="button"
                    className="sp-btn sp-btn-ghost"
                    data-live-sort-lock="true"
                    aria-label={sortLockLabel}
                    aria-pressed={status.sortLock === 'in_place'}
                    disabled={Boolean(notHeldNow)}
                    onClick={() => store.setSortLock(status.sortLock === 'in_place' ? 'live_rank' : 'in_place')}
                    title={notHeldNow || (status.sortLock === 'in_place'
                        ? 'Order locked: rows stay in place while numbers tick (click for live rank)'
                        : 'Live rank: rows re-sort as values change (click to lock the order)')}
                    style={controlStyle(status.sortLock === 'in_place', Boolean(notHeldNow))}
                >
                    {status.sortLock === 'in_place' ? <IconLock /> : <IconRank />}
                    {label(status.sortLock === 'in_place' ? 'Order locked' : 'Live rank')}
                </button>
            </div>

            {/* Compare group: capture baseline (T0), baseline selector, diff mode, changed-only */}
            <div role="group" aria-label="Compare" style={groupStyle}>
                <button
                    type="button"
                    className="sp-btn sp-btn-ghost"
                    data-pin-baseline-btn="true"
                    aria-label="Capture baseline"
                    onClick={() => {
                        store.captureBaseline(atTime('T₀', new Date()));
                    }}
                    disabled={Boolean(noCopy)}
                    title={noCopy || 'Capture an immutable baseline (T₀) to compare live changes against'}
                    style={controlStyle(false, Boolean(noCopy))}
                >
                    <IconCamera />
                    {label('Baseline')}
                </button>

                {(baselines.length > 0 || status.start) && (
                    <ThemedSelect
                        aria-label="Select comparison baseline"
                        data-baseline-select="true"
                        title={notHeld || 'What the changes are measured from. Start: when this pivot was opened'}
                        disabled={Boolean(notHeld) && !status.activeBaselineId}
                        size="sm"
                        value={status.chosenBaseline === START && !status.start ? '' : status.chosenBaseline || ''}
                        onChange={(e: { target: { value: string } }) => store.selectBaseline(e.target.value || null)}
                        options={[
                            { value: '', label: 'No baseline' },
                            ...(status.start ? [{ value: START, label: status.start.label }] : []),
                            ...baselines.map((b) => ({ value: b.snapshotId, label: `${b.label} (R${b.sourceRevision})` })),
                        ]}
                        style={selectTriggerStyle(Boolean(status.activeBaselineId), compact ? '120px' : '180px')}
                    />
                )}

                {separator}

                <div
                    role="group"
                    aria-label="Diff display mode"
                    data-diff-display-mode={status.diffDisplayMode}
                    style={{ display: 'inline-flex', alignItems: 'center', gap: '2px', flexShrink: 0 }}
                >
                    {DISPLAY_MODES.map((m) => {
                        const active = status.diffDisplayMode === m.id;
                        return (
                            <button
                                key={m.id}
                                type="button"
                                className="sp-btn sp-btn-ghost"
                                title={(m.id !== 'value' && notHeld) || m.title}
                                aria-pressed={active}
                                disabled={m.id !== 'value' && Boolean(notHeld)}
                                onClick={() => store.setDiffDisplayMode(m.id)}
                                style={{ ...controlStyle(active, m.id !== 'value' && Boolean(notHeld)), minWidth: '30px', padding: '0 7px' }}
                            >
                                {m.label}
                            </button>
                        );
                    })}
                </div>

                {separator}

                <button
                    type="button"
                    className="sp-btn sp-btn-ghost"
                    data-changed-only-btn="true"
                    aria-label="Changed Only"
                    aria-pressed={status.changedOnly}
                    onClick={() => store.setChangedOnly(!status.changedOnly)}
                    disabled={Boolean(notHeld) && !status.changedOnly}
                    title={notHeld || 'Show only rows that differ from the active baseline'}
                    style={controlStyle(status.changedOnly, Boolean(notHeld) && !status.changedOnly)}
                >
                    <IconFilterDelta />
                    {label('Changed only')}
                </button>
            </div>
        </div>
        {message && (
            <div
                role="alert"
                data-live-message="true"
                style={{
                    padding: '6px 12px',
                    borderBottom: `1px solid ${border}`,
                    background: withAlpha(messageTone.dot, isDark ? 0.12 : 0.07, barBg) as string,
                    color: messageTone.fg,
                    fontSize: '12px',
                    lineHeight: 1.4,
                    overflowWrap: 'anywhere',
                }}
            >
                {message}
            </div>
        )}
        </>
    );
});
