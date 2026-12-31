// The connection of a table to its live view on a server (runtime/live): what it tells of the rows on the screen, in
// which order it takes the frames, when it has the grid read its rows again, and what it says of the age of the figures.
// The model of such a client is the class Grid in live_support.py; test_live_screen_rows.py has the side of the server.
const assert = require('node:assert/strict');
const {test, mock} = require('node:test');
const path = require('node:path');
const frontend = path.join(__dirname, '..', 'serverside_pivot');
const {buildSync} = require(path.join(frontend, 'node_modules', 'esbuild'));

const entry = ['useViewportSubscriptionStore.ts', 'live/serverSubscription.ts', 'live/frames.ts', 'live/freshness.ts']
    .map(file => `export * from ${JSON.stringify(path.join(frontend, 'src/lib/runtime', file).replaceAll('\\', '/'))};`).join('');
const bundle = buildSync({
    stdin: {contents: entry, resolveDir: frontend}, bundle: true, write: false, format: 'cjs', platform: 'node', external: ['react'],
});
const mod = {exports: {}};
new Function('module', 'exports', 'require', bundle.outputFiles[0].text)(mod, mod.exports, name => name === 'react' ? {} : require(name));
const {ViewportSubscriptionStore, connectToServer, FrameOrder, MISSING_FRAME_MS, liveLabel, READ_ROWS_MS, LATE_ROW_MS, SILENT_MS} = mod.exports;

const open = [];
const timed = (name, body) => test(name, async () => {
    mock.timers.enable({apis: ['setTimeout', 'Date'], now: 1e12});
    try { await body(); } finally {
        open.splice(0).forEach(live => live.close());
        mock.timers.reset();
    }
});
/** Let every answer that is there be read. */
const settle = async () => { for (let i = 0; i < 3; i += 1) await new Promise(resolve => setImmediate(resolve)); };
/** Let time pass in steps, as a browser does: an answer can start the next timer. */
const pass = async (ms, step = 50) => { for (let left = ms; left > 0; left -= step) { mock.timers.tick(Math.min(step, left)); await settle(); } };

const key = name => JSON.stringify([JSON.stringify({type: 'str', value: name, version: 1})]);
const row = (name, value) => ({_path: name, _canonicalPath: key(name), region: name, sales_sum: value});
const EXACT = {mode: 'exact_incremental', freshness: {state: 'live', ageMs: 0, maxStalenessMs: null}};
const RELOAD = {mode: 'visible_reload', freshness: {state: 'refreshed', ageMs: 0, maxStalenessMs: 60000}};

/** A table with a live view. The server answers with what `answers` has for a command, else with an empty body. */
function scene({kind = 'dash', screen, answers = {}, connected = true, defaultBaseline = null, ...context} = {}) {
    const calls = [];
    const reads = [];
    const store = new ViewportSubscriptionStore({active: true, cadenceMs: 1000, chosenBaseline: defaultBaseline});
    const inputs = {
        pivotId: 'p', streamingConfig: {enabled: true, streamEndpoint: '/stream'}, transitionInFlight: false, defaultBaseline,
        queryContext: {
            table: 'trades', rowFields: ['region'], colFields: [], valConfigs: [{field: 'sales', agg: 'sum'}], rowsAreGroups: true,
            state: {rowFields: ['region'], reportDef: null, sortOptions: {nulls: 'last'}}, layoutMode: 'outline', expanded: {}, ...context,
            screen: screen === undefined ? {startRow: 0, rowKeys: [key('A'), key('B')], complete: true, versions: [1], rowCount: 3} : screen,
        },
    };
    let seq = 0;
    // A heartbeat has the number of the last frame before it.
    const frame = (type, values = {}) => ({
        type, ...(type === 'HEARTBEAT' ? {seq} : {seq: ++seq, baseSeq: seq - 1}), subscriptionId: 's', sourceRevision: seq, changedRevision: 1, ...EXACT, ...values,
    });
    const table = {
        subscribe: () => frame('SNAPSHOT', {rows: [row('A', 1), row('B', 2)], rowsCurrent: true}),
        poll: () => frame('HEARTBEAT'),
        ...(typeof answers === 'function' ? answers(frame) : answers),
    };
    global.fetch = async (url, options) => {
        const body = JSON.parse(options.body);
        calls.push({url, at: Date.now(), ...body});
        const answer = await (table[body.action] ? table[body.action](body, calls) : {});
        if (answer instanceof Error) throw answer;
        if (answer?.status) return {ok: false, status: answer.status, json: async () => answer.body ?? {}};
        if (answer?.getReader) return {ok: true, status: 200, body: answer};
        return {ok: true, status: 200, json: async () => answer};
    };
    let readable = true;
    store.setCallbacks({onReadRows: () => { if (readable) reads.push(Date.now()); return readable; }});
    const here = {
        store, calls, reads, frame, table,
        sent: action => calls.filter(call => call.action === action),
        label: () => { const {kind: known, text, detail} = liveLabel(store.getStatus()); return [known, text, detail]; },
        show: change => { Object.assign(inputs.queryContext, change.screen ? {...change, screen: {...inputs.queryContext.screen, ...change.screen}} : change); here.live.changed(); },
        moving: value => { inputs.transitionInFlight = value; store.setTransitionInFlight(value); here.live.changed(); },
        readable: value => { readable = value; },
    };
    if (connected) open.push(here.live = connectToServer(store, kind, () => inputs));
    return here;
}

/* ------------------------------------------------------------- the label */

test('the label says how old the figures are, and claims nothing that is not known', () => {
    const now = {at: 100000, tick: 100000};
    const status = (values = {}, freshness = {}) => ({
        connectionStatus: 'live', mode: 'consistent_refresh', paused: false, frozenSnapshotId: null, bufferedUpdates: 0,
        freshness: freshness && {state: 'refreshed', ageMs: 0, maxStalenessMs: 60000, at: 100000, tick: 100000, ...freshness}, ...values,
    });
    const says = (values, freshness) => { const {kind, text, detail} = liveLabel(status(values, freshness), now); return [kind, text, detail]; };
    assert.deepEqual(says({}, {state: 'live', maxStalenessMs: null}), ['live', 'Live', null]);
    assert.deepEqual(says({}, {state: 'live', maxStalenessMs: null, tick: 80000}), ['aged', 'Updated 20 s ago', null], 'nothing came for a while');
    assert.deepEqual(says({}, {ageMs: 4000}), ['aged', 'Updated 4 s ago', null]);
    assert.deepEqual(says({}, {ageMs: 1000, at: 97000, tick: 99000}), ['aged', 'Updated 4 s ago', null], 'the clock that went on counts');
    assert.deepEqual(says({}, {ageMs: 1000, at: 200000}), ['aged', 'Updated 1 s ago', null], 'a clock that was set back takes nothing off');
    assert.deepEqual(says({}, {ageMs: 180000}), ['late', 'Late by 2 min', null], 'counted from the limit on');
    assert.deepEqual(says({}, {ageMs: 5000, state: 'rebuilding'}), ['rebuilding', 'Rebuilding', 'updated 5 s ago']);
    assert.deepEqual(says({}, null), ['rebuilding', 'Rebuilding', null]);
    assert.deepEqual(says({}, {ageMs: 7200000, state: 'stopped'}), ['stopped', 'Stopped', 'updated 2 h ago']);
    assert.deepEqual(says({connectionStatus: 'error'}, {ageMs: 9000}), ['offline', 'Offline', 'updated 9 s ago']);
    assert.deepEqual(says({connectionStatus: 'refused'}, null), ['off', 'Live off', null]);
    assert.deepEqual(says({connectionStatus: 'paused', paused: true, bufferedUpdates: 3}), ['paused', 'Paused', '+3']);
    assert.deepEqual(says({connectionStatus: 'frozen', frozenSnapshotId: 'f'}), ['frozen', 'Frozen', null]);
    assert.deepEqual(says({mode: null}, null), ['live', 'Live', null], 'the engine in the browser has no age: it has the rows itself');
});

/* ------------------------------------------------------ frames in order */

timed('frames are applied in the order in which they were made', async () => {
    const applied = [];
    let missing = 0;
    const order = new FrameOrder(frame => applied.push(`${frame.type[0]}${frame.seq}`), () => { missing += 1; });
    order.reset('s');
    const take = (type, seq, baseSeq, subscriptionId = 's') => order.take({type, seq, baseSeq, subscriptionId});
    take('SNAPSHOT', 1);
    take('PATCH', 3, 2);
    take('HEARTBEAT', 3);
    assert.deepEqual(applied, ['S1'], 'they wait for the frame between');
    take('PATCH', 2, 1);
    assert.deepEqual(applied, ['S1', 'P2', 'P3', 'H3']);
    take('PATCH', 2, 1);
    take('SNAPSHOT', 2);
    take('HEARTBEAT', 1);
    take('SNAPSHOT', 9, undefined, 'an earlier one');
    assert.deepEqual(applied, ['S1', 'P2', 'P3', 'H3'], 'late frames, and those of another subscription, say nothing of what is shown');
    mock.timers.tick(MISSING_FRAME_MS * 2);
    assert.equal(missing, 0);
    take('PATCH', 6, 5);
    take('HEARTBEAT', 6);
    mock.timers.tick(MISSING_FRAME_MS);
    assert.equal(missing, 1, 'a frame that does not come is asked for');
    take('SNAPSHOT', 7);
    assert.deepEqual(applied.slice(4), ['S7']);
    assert.equal(order.applied, 7);
    order.reset('t');
    take('SNAPSHOT', 1, undefined, 't');
    assert.equal(order.applied, 1, 'every subscription counts from one');
});

/* ---------------------------------------------- the rows on the screen */

timed('a subscription tells the whole state of the table, its layout and the rows on the screen', async () => {
    const {live, calls, sent} = scene();
    await settle();
    const [{state, payload, table, pivotId}] = sent('subscribe');
    assert.deepEqual([table, pivotId], ['trades', 'p']);
    assert.deepEqual(state, {rowFields: ['region'], reportDef: null, sortOptions: {nulls: 'last'}});
    assert.equal(payload.layoutMode, 'outline');
    assert.deepEqual([payload.startRow, payload.rowKeys, payload.rowCount, payload.rowsTogether], [0, [key('A'), key('B')], 3, true]);
    assert.equal('rowsRevision' in payload, false, 'nothing is known of the live view yet');
    live.close();
    assert.equal(calls.at(-1).action, 'unsubscribe');
});

timed('the live view is asked once the rows are there', async () => {
    const here = scene({screen: null});
    await settle();
    assert.equal(here.calls.length, 0);
    here.show({screen: {startRow: 0, rowKeys: [key('A')], complete: false, versions: [1]}});
    assert.equal(here.calls.length, 0);
    here.moving(true);
    here.show({screen: {complete: true}});
    assert.equal(here.calls.length, 0, 'the table is being sorted, filtered or opened');
    here.moving(false);
    assert.equal(here.sent('subscribe').length, 1);
});

timed('rows are told with what was known of the live view when the oldest of them was asked for', async () => {
    const here = scene();
    await settle();
    here.store.noteRead(2);
    here.table.poll = () => here.frame('PATCH', {changedRevision: 7, cellPatches: [], rowsCurrent: true});
    await pass(1000);
    here.store.noteRead(3);
    here.table.modify_viewport = () => here.frame('SNAPSHOT', {changedRevision: 7, rows: [row('B', 2), row('C', 3)], rowsCurrent: true});
    here.show({screen: {startRow: 48, rowKeys: [key('B'), key('C')], versions: [2, 3]}});
    await settle();
    const told = here.sent('modify_viewport').at(-1);
    assert.deepEqual([told.payload.startRow, told.payload.rowsRevision, told.payload.rowsTogether], [48, 1, false]);
    assert.equal(told.payload.layoutMode, 'outline');
    here.show({screen: {rowKeys: [key('C')], versions: [3]}});
    await settle();
    assert.deepEqual([here.sent('modify_viewport').at(-1).payload.rowsRevision, here.sent('modify_viewport').at(-1).payload.rowsTogether], [7, true]);
    here.show({screen: {rowKeys: [key('A')], versions: [1, 3]}});
    await settle();
    assert.equal('rowsRevision' in here.sent('modify_viewport').at(-1).payload, false, 'one of them was asked for before the live view');
    assert.ok(here.sent('modify_viewport').every(call => call.state.sortOptions.nulls === 'last'));
});

timed('while one screen is told, only the newest of the next ones waits', async () => {
    const here = scene();
    await settle();
    let answer;
    here.table.modify_viewport = () => new Promise(resolve => { answer = resolve; });
    for (const name of ['C', 'D', 'E']) here.show({screen: {rowKeys: [key(name)]}});
    await settle();
    assert.deepEqual(here.sent('modify_viewport').map(call => call.payload.rowKeys), [[key('C')]]);
    answer(here.frame('SNAPSHOT', {rows: [], rowsCurrent: false}));
    await settle();
    assert.deepEqual(here.sent('modify_viewport').map(call => call.payload.rowKeys), [[key('C')], [key('E')]]);
    assert.equal(here.reads.length, 0, 'the answer was about rows that are not on the screen any more');
    answer(here.frame('SNAPSHOT', {rows: [row('E', 1)], rowsCurrent: true}));
    await settle();
    here.show({screen: {versions: [9]}});
    await settle();
    assert.equal(here.sent('modify_viewport').length, 2, 'the same rows, and the server found them right');
});

timed('a table whose rows are not groups tells no keys', async () => {
    const here = scene({rowsAreGroups: false});
    await settle();
    assert.deepEqual(here.sent('subscribe')[0].payload.rowKeys, []);
    await pass(5000);
    assert.equal(here.store.isRowLate(key('A')), false);
});

/* ------------------------------------------------ reading the rows again */

timed('the grid reads its rows again when the server says so, and not faster than they come', async () => {
    const here = scene();
    let version = 1;
    let current = false;
    /** The answer of the table, `ms` after it was asked. */
    const answered = async (ms, step = 50) => {
        version += 1;
        here.store.noteRead(version);
        await pass(ms, step);
        here.show({screen: {versions: [version]}});
        await settle();
    };
    here.table.poll = () => here.frame('PATCH', {cellPatches: [], rowsCurrent: current});
    here.table.modify_viewport = () => here.frame('SNAPSHOT', {rows: [row('A', 1), row('B', 2)], rowsCurrent: current});
    await settle();
    const start = Date.now();
    await pass(1000);
    assert.equal(here.reads.length, 1, 'at once');
    await answered(100);
    assert.equal(here.sent('modify_viewport').length, 1, 'the same rows are told again after they were read');
    await pass(1700);
    assert.equal(here.reads.length, 1);
    await pass(400);
    assert.deepEqual(here.reads.map(at => at - here.reads[0] >= READ_ROWS_MS), [false, true]);
    await answered(3000);
    await pass(2800);
    assert.equal(here.reads.length, 2, 'a slow table is read at most half of the time');
    await pass(400);
    assert.equal(here.reads.length, 3);
    current = true;
    await answered(100);
    await pass(20000);
    assert.equal(here.reads.length, 3, 'it ends by itself');
    assert.ok(Date.now() - start < 60000);
});

timed('a held view keeps its rows', async () => {
    const here = scene();
    await settle();
    const held = {paused: true, pauseMode: 'pause_live', changedRevision: undefined, freshness: undefined, mode: undefined};
    here.table.pause = () => here.frame('HEARTBEAT', held);
    here.table.poll = () => here.frame('HEARTBEAT', {...held, rowsCurrent: false});
    here.store.pauseLive();
    await settle();
    await pass(5000);
    assert.equal(here.reads.length, 0);
    here.show({screen: {rowKeys: [key('B')], startRow: 1}});
    await settle();
    assert.equal(here.sent('modify_viewport').length, 0, 'its rows are there: asking for others would end the pause');
});

timed('a grid that cannot read now is asked again', async () => {
    const here = scene();
    here.readable(false);
    here.table.poll = () => here.frame('PATCH', {cellPatches: [], rowsCurrent: false});
    await settle();
    await pass(1500);
    assert.equal(here.reads.length, 0);
    here.readable(true);
    await pass(300);
    assert.equal(here.reads.length, 1);
});

/* ------------------------------------- figures at once, and what is dimmed */

timed('the figures of the table are shown at once, and marked only when live has not covered them for a second', async () => {
    const here = scene();
    await settle();
    const {store} = here;
    assert.equal(store.overlayGridRow(row('A', 100)).sales_sum, 1, 'live gives the figures of a row that it covers');
    const scrolled = row('C', 3);
    assert.equal(store.overlayGridRow(scrolled), scrolled, 'the table gives those of the others');
    let answer;
    here.table.modify_viewport = () => new Promise(resolve => { answer = resolve; });
    here.show({screen: {rowKeys: [key('B'), key('C')]}});
    await pass(LATE_ROW_MS - 100);
    assert.equal(store.isRowLate(key('C')), false);
    let drawn = 0;
    store.subscribeRow(key('C'), () => { drawn += 1; });
    await pass(200);
    assert.deepEqual([store.isRowLate(key('B')), store.isRowLate(key('C')), drawn], [false, true, 1]);
    answer(here.frame('SNAPSHOT', {rows: [row('B', 2), row('C', 4)], rowsCurrent: true}));
    await settle();
    assert.deepEqual([store.isRowLate(key('C')), drawn >= 2], [false, true]);
    assert.equal(store.overlayGridRow(scrolled).sales_sum, 4);
});

timed('nothing is dimmed while live is paused, lost, or gives no figures', async () => {
    for (const change of [
        here => { here.table.poll = () => here.frame('HEARTBEAT', {paused: true, pauseMode: 'pause_live'}); },
        here => { here.table.poll = () => new Error('Failed to fetch'); },
        here => { here.table.poll = () => here.frame('SNAPSHOT', {...RELOAD, rows: [], rowsCurrent: true}); },
    ]) {
        const here = scene();
        await settle();
        here.table.modify_viewport = () => new Promise(() => undefined);
        change(here);
        await pass(1000);
        here.show({screen: {rowKeys: [key('C')]}});
        await pass(5000);
        assert.equal(here.store.isRowLate(key('C')), false);
        here.live.close();
    }
});

timed('rows that come into the view and leave it are covered, or not any more', async () => {
    const {store, frame} = scene({connected: false});
    store.setLabels(['region']);
    store.ingestFrame(frame('SNAPSHOT', {rows: [row('A', 1), row('B', 2)]}));
    store.ingestFrame(frame('PATCH', {rowOps: [
        {op: 'remove', canonicalPath: key('A'), rowId: 'A', fromIndex: 0}, {op: 'insert', canonicalPath: key('C'), rowId: 'C', toIndex: 1, rowData: row('C', 3)},
    ], cellPatches: []}));
    assert.deepEqual(['A', 'B', 'C'].map(name => store.covers(key(name))), [false, true, true]);
    assert.equal(store.overlayGridRow(row('A', 50)).sales_sum, 50);
    assert.equal(store.overlayGridRow(row('C', 50)).sales_sum, 3);
    const labelled = store.overlayGridRow({...row('B', 50), region: 'as the table writes it'});
    assert.deepEqual([labelled.region, labelled.sales_sum], ['as the table writes it', 2], 'live gives figures, the table gives labels');
});

/* ----------------------------------------------------- age and reload mode */

timed('rows that the grid has to read again are not younger for it', async () => {
    const here = scene({answers: frame => ({
        subscribe: () => frame('SNAPSHOT', {...RELOAD, rows: [], rowCount: null, rowsCurrent: false}),
        modify_viewport: () => frame('SNAPSHOT', {...RELOAD, rows: [], rowCount: null, rowsCurrent: true}),
    })});
    let current = true;
    here.table.poll = () => here.frame('HEARTBEAT', {...RELOAD, changedRevision: current ? 1 : 2, rowsCurrent: current});
    await settle();
    assert.deepEqual(here.label(), ['rebuilding', 'Rebuilding', null], 'nobody knows how old the first rows are');
    assert.equal(here.reads.length, 1);
    here.store.noteRead(2);
    here.show({screen: {versions: [2]}});
    await settle();
    await pass(20000);
    assert.deepEqual(here.label(), ['aged', 'Updated 1 s ago', null], 'nothing changed since they were read');
    current = false;
    await pass(9000);
    assert.equal(here.reads.length, 2);
    assert.match(here.label()[1], /^Updated ([89]|10) s ago$/, 'a change that is not on the screen yet');
    here.show({screen: {rowKeys: [key('A')]}});
    assert.match(here.label()[1], /^Updated ([89]|10) s ago$/);
});

timed('rows of a table that changes all the time are as old as the oldest answer on the screen', async () => {
    let changes = 1;
    const news = () => ({...RELOAD, freshness: {...RELOAD.freshness, ageMs: 500}, rows: [], rowCount: null, changedRevision: ++changes, rowsCurrent: false});
    const here = scene({answers: frame => ({
        subscribe: () => frame('SNAPSHOT', news()), modify_viewport: () => frame('SNAPSHOT', news()), poll: () => frame('SNAPSHOT', news()),
    })});
    here.store.noteRead(1);
    await pass(3000);
    assert.deepEqual(here.label(), ['rebuilding', 'Rebuilding', null], 'rows from before the live view');
    here.store.noteRead(2);
    await pass(3000);
    assert.equal(here.label()[1], 'Rebuilding', 'its answer is not there yet');
    here.show({screen: {versions: [2]}});
    assert.deepEqual(here.label(), ['aged', 'Updated 4 s ago', null], 'from what the server had told when the rows were asked for');
    await pass(3000);
    assert.deepEqual(here.label(), ['aged', 'Updated 7 s ago', null], 'news that is not on the screen makes it no younger');
    here.store.noteRead(3);
    await pass(1000);
    here.show({screen: {versions: [3]}});
    assert.equal(here.label()[1], 'Updated 2 s ago');
    here.show({screen: {versions: [2, 3]}});
    assert.equal(here.label()[1], 'Updated 8 s ago', 'some of the rows are older');
    await pass(60000);
    assert.equal(here.label()[0], 'late');
    here.show({screen: {versions: [1]}});
    assert.equal(here.label()[1], 'Late by 10 s', 'rows from before the live view are not younger than their request');
});

timed('a stopped view keeps its last state, with its message and its age', async () => {
    const here = scene();
    await settle();
    const stopped = {mode: 'unavailable', message: 'The database does not answer', freshness: {state: 'stopped', ageMs: 120000, maxStalenessMs: 60000}};
    here.table.poll = () => here.frame('HEARTBEAT', stopped);
    await pass(1000);
    assert.deepEqual(here.label(), ['stopped', 'Stopped', 'updated 2 min ago']);
    assert.equal(here.store.getStatus().message, 'The database does not answer');
    assert.equal(here.store.overlayGridRow(row('A', 100)).sales_sum, 1);
});

timed('each frame says whether the server can copy the table', async () => {
    const here = scene();
    await settle();
    const told = () => here.store.getStatus().noCopy;
    assert.equal(told(), null);
    here.table.poll = () => here.frame('HEARTBEAT', {mode: 'consistent_refresh', noCopy: 'Freeze and Baseline need a DuckDB table'});
    await pass(1000);
    assert.equal(told(), 'Freeze and Baseline need a DuckDB table');
    here.store.ingestFrame({type: 'HEARTBEAT', subscriptionId: here.store.getStatus().subscriptionId});
    assert.equal(told(), 'Freeze and Baseline need a DuckDB table', 'a frame that does not say how the view is kept');
    here.table.poll = () => here.frame('HEARTBEAT', {mode: 'consistent_refresh'});
    await pass(1000);
    assert.equal(told(), null);
});

/* ------------------------------------- lost connection, refusals, rights */

timed('a poll that fails is repeated with the same subscription, less and less often', async () => {
    const here = scene();
    await settle();
    let failing = true;
    const poll = here.table.poll;
    here.table.poll = () => (failing ? new Error('Failed to fetch') : poll());
    await pass(1000);
    const [kind, , detail] = here.label();
    assert.deepEqual([kind, detail], ['offline', 'updated 1 s ago']);
    await pass(30000);
    const waits = here.sent('poll').map((call, index, all) => (index ? call.at - all[index - 1].at : 0)).slice(1);
    assert.deepEqual(waits.map(ms => Math.round(ms / 1000)), [1, 2, 4, 8, 15]);
    assert.equal(here.store.overlayGridRow(row('A', 100)).sales_sum, 1, 'what is shown stays');
    failing = false;
    await pass(15000);
    assert.equal(here.store.getStatus().connectionStatus, 'live');
    assert.equal(here.sent('subscribe').length, 1);
    assert.equal(here.store.getStatus().lastError, null);
});

/** An event stream that is written by hand. */
function stream() {
    const waiting = [];
    const parts = [];
    const next = () => { while (waiting.length && parts.length) waiting.shift()(parts.shift()); };
    return {
        getReader: () => ({read: () => new Promise(resolve => { waiting.push(resolve); next(); }), cancel: async () => undefined}),
        send(frame) { parts.push({done: false, value: Buffer.from(`data: ${JSON.stringify(frame)}\n\n`)}); next(); },
        beat() { parts.push({done: false, value: Buffer.from(': keep-alive\n\n')}); next(); },
        end() { parts.push({done: true}); next(); },
    };
}

timed('a stream that ends, or says nothing any more, is opened again', async () => {
    const streams = [];
    const here = scene({kind: 'sse', answers: {subscribe: () => { streams.push(stream()); return streams.at(-1); }}});
    await settle();
    const first = subscriptionId => streams.at(-1).send({...here.frame('SNAPSHOT', {rows: [row('A', 1)], rowsCurrent: true}), seq: 1, subscriptionId});
    first('s1');
    await settle();
    streams[0].send({...here.frame('PATCH', {cellPatches: []}), seq: 2, baseSeq: 1, subscriptionId: 's1'});
    await settle();
    assert.deepEqual([here.store.getStatus().connectionStatus, here.store.getStatus().lastAckSeq], ['live', 2]);
    streams[0].end();
    await settle();
    assert.equal(here.label()[0], 'offline');
    assert.deepEqual(here.sent('unsubscribe').map(call => call.payload.subscriptionId), ['s1']);
    await pass(1000);
    assert.equal(streams.length, 2);
    first('s2');
    streams[0].send({...here.frame('PATCH', {cellPatches: []}), subscriptionId: 's1'});
    await settle();
    assert.deepEqual([here.store.getStatus().subscriptionId, here.store.getStatus().lastAckSeq], ['s2', 1], 'it counts from one again');
    await pass(10000);
    streams[1].beat();
    await pass(10000);
    assert.equal(streams.length, 2, 'a stream that is alive is left alone');
    await pass(SILENT_MS);
    assert.equal(streams.length, 3);
    here.live.close();
});

timed('a view that the server does not keep is asked once, and the table goes on with its own answers', async () => {
    const here = scene({answers: {subscribe: () => ({status: 422, body: {error: 'UNSUPPORTED', message: 'This view has no key'}})}});
    await settle();
    await pass(60000);
    assert.equal(here.sent('subscribe').length, 1);
    assert.deepEqual(here.label(), ['off', 'Live off', null]);
    assert.equal(here.store.getStatus().lastError, 'This view has no key');
    here.show({screen: {rowKeys: [key('C')]}});
    await pass(5000);
    assert.equal(here.store.isRowLate(key('C')), false);
    here.store.reconnect();
    await settle();
    assert.equal(here.sent('subscribe').length, 2);
    here.store.selectBaseline(null);
    await settle();
    assert.equal(here.sent('subscribe').length, 3, 'with another option it is another question');
});

timed('a refused command says why and leaves the view as it was', async () => {
    const here = scene();
    await settle();
    here.table.modify_viewport = () => ({status: 422, body: {message: 'Rows cannot be ranked by a text'}});
    here.store.setSortLock('live_rank');
    await settle();
    await pass(10000);
    assert.equal(here.sent('modify_viewport').length, 1, 'the answer would be the same');
    assert.equal(here.store.getStatus().sortLock, 'in_place');
    assert.equal(here.store.getStatus().lastError, 'Sort lock failed: Rows cannot be ranked by a text');
    assert.equal(here.label()[0], 'live');
    here.table.pause = () => here.frame('HEARTBEAT', {paused: true, pauseMode: 'pause_live'});
    here.store.pauseLive();
    await settle();
    assert.equal(here.store.getStatus().lastError, null, 'it stays until the next action');
});

timed('without the right to the rows nothing goes on', async () => {
    const here = scene();
    await settle();
    here.table.poll = () => ({status: 403, body: {message: 'No access'}});
    await pass(1000);
    const asked = here.calls.length;
    assert.equal(here.label()[0], 'revoked');
    assert.equal(here.store.overlayGridRow(row('A', 100)).sales_sum, 100);
    await pass(60000);
    assert.equal(here.calls.length, asked);
});

timed('a subscription that the server has forgotten is made again without a word', async () => {
    const here = scene();
    await settle();
    let count = 1;
    here.table.subscribe = () => ({...here.frame('SNAPSHOT', {rows: [row('A', 5)], rowsCurrent: true}), seq: 1, subscriptionId: `s${count += 1}`});
    here.table.poll = body => (body.payload.subscriptionId === 's' ? {type: 'INVALIDATE', subscriptionId: 's'} : {...here.frame('HEARTBEAT'), seq: 1, subscriptionId: body.payload.subscriptionId});
    await pass(1100);
    assert.equal(here.sent('subscribe').length, 2);
    assert.deepEqual([here.store.getStatus().subscriptionId, here.store.getStatus().connectionStatus, here.store.getStatus().lastError], ['s2', 'live', null]);
    here.table.poll = () => ({type: 'INVALIDATE'});
    await pass(30000);
    assert.ok(here.sent('subscribe').length < 10, 'a server that forgets each of them is not asked all the time');
});

timed('no mark is left when the live view ends', async () => {
    const here = scene({answers: frame => ({
        subscribe: () => frame('SNAPSHOT', {rows: [{...row('A', 1), _syncing: ['sales_sum']}], rowsCurrent: true}),
    })});
    await settle();
    await pass(2000);
    assert.deepEqual([here.store.getCellMeta(key('A'), 'sales_sum').softStale, here.store.isRowLate(key('B'))], [true, true]);
    here.live.close();
    here.store.endStream();
    assert.deepEqual([here.store.getCellMeta(key('A'), 'sales_sum').softStale, here.store.isRowLate(key('B'))], [false, false]);
});

/* ------------------------------------------------ the start of the view */

const START = {id: 'start_1', createdAt: new Date(2027, 0, 4, 9, 5).getTime() / 1000};
const withStart = frame => ({
    subscribe: () => frame('SNAPSHOT', {rows: [row('A', 1)], rowsCurrent: true, start: START, baselineId: null}),
    poll: () => frame('HEARTBEAT', {start: START}),
    modify_viewport: ({payload}) => frame('SNAPSHOT', {rows: [row('A', 1)], rowsCurrent: true, start: START, baselineId: payload.baselineId}),
    capture_baseline: () => ({snapshot: {snapshotId: 'snap_1', label: 'T₀ 10:00'}}),
    list_baselines: () => ({snapshots: [{snapshotId: 'snap_1', label: 'T₀ 10:00', kind: 'baseline'}]}),
});
const compared = ({sent}) => sent('modify_viewport').map(({payload}) => payload.baselineId);

timed('a view is compared with its start as long as somebody looks at the differences', async () => {
    const here = scene({answers: withStart, defaultBaseline: 'start'});
    const {store, sent} = here;
    await settle();
    assert.deepEqual([sent('subscribe')[0].payload.startBaseline, sent('subscribe')[0].payload.baselineId], [true, null]);
    assert.deepEqual([store.getStatus().start.label, store.getStatus().activeBaselineId], ['Start 09:05', null]);
    await pass(3000);
    assert.deepEqual(compared(here), [], 'nobody looks');
    for (const [begin, end] of [
        [() => store.setDiffDisplayMode('delta'), () => store.setDiffDisplayMode('value')],
        [() => store.openExplainPanel({rowKey: key('A'), colId: 'sales_sum', rowLabel: 'A', colLabel: 'Sales'}), () => store.closeExplainPanel()],
        [() => store.setChangedOnly(true), () => store.setChangedOnly(false)],
    ]) {
        const before = compared(here).length;
        begin();
        await settle();
        assert.deepEqual([store.getStatus().activeBaselineId, store.getStatus().activeBaselineLabel], ['start', 'Start 09:05']);
        end();
        await settle();
        assert.equal(store.getStatus().activeBaselineId, null);
        assert.deepEqual(compared(here).slice(before), ['start', null], 'one command for each');
    }
});

timed('a preview is a look once the pointer rests, and not each time that it moves on', async () => {
    const here = scene({answers: withStart, defaultBaseline: 'start'});
    const {store} = here;
    await settle();
    for (let cell = 0; cell < 5; cell += 1) { store.preview(true); await pass(100); store.preview(false); await pass(50); }
    assert.deepEqual(compared(here), []);
    store.preview(true);
    await pass(400);
    assert.deepEqual(compared(here), ['start']);
    store.preview(false);
    await pass(1000);
    store.preview(true);
    await pass(9000);
    assert.deepEqual(compared(here), ['start'], 'it goes on from cell to cell');
    store.preview(false);
    await pass(6000);
    assert.deepEqual(compared(here), ['start', null]);
});

timed('the viewer can choose another baseline, or none', async () => {
    const here = scene({answers: withStart, defaultBaseline: 'start'});
    const {store} = here;
    await settle();
    store.selectBaseline(null);
    store.setDiffDisplayMode('delta');
    await settle();
    assert.deepEqual([compared(here), store.getStatus().activeBaselineId], [[], null]);
    store.captureBaseline('T₀ 10:00');
    await settle();
    await settle();
    assert.deepEqual([store.getStatus().activeBaselineId, store.getStatus().activeBaselineLabel], ['snap_1', 'T₀ 10:00']);
    store.setDiffDisplayMode('value');
    await settle();
    assert.equal(store.getStatus().activeBaselineId, 'snap_1', 'one that was chosen stays');
    store.selectBaseline('start');
    store.setDiffDisplayMode('split');
    await settle();
    assert.equal(store.getStatus().activeBaselineId, 'start');
});

timed('a pause goes on when somebody looks at a figure', async () => {
    const here = scene({answers: frame => ({
        ...withStart(frame), pause: () => frame('HEARTBEAT', {paused: true, pauseMode: 'pause_live'}),
        poll: () => frame('HEARTBEAT', {}), resume: () => frame('SNAPSHOT', {rows: [row('A', 1)], paused: false, pauseMode: 'active', rowsCurrent: true}),
    }), defaultBaseline: 'start'});
    const {store} = here;
    await settle();
    store.pauseLive();
    await settle();
    store.openExplainPanel({rowKey: key('A'), colId: 'sales_sum', rowLabel: 'A', colLabel: 'Sales'});
    await pass(500);
    assert.deepEqual([store.getStatus().paused, compared(here)], [true, []], 'the server would end the pause');
    store.resumeLive();
    await settle();
    await settle();
    assert.equal(store.getStatus().activeBaselineId, 'start');
});

timed('a new connection asks for the start that it had, and a baseline that expired gives way to it', async () => {
    let gone = false;
    const here = scene({answers: frame => ({
        ...withStart(frame), poll: () => (gone ? {status: 410, body: {message: 'expired'}} : frame('HEARTBEAT', {start: START})),
    }), defaultBaseline: 'start'});
    const {store, sent} = here;
    await settle();
    store.captureBaseline('T₀ 10:00');
    await settle();
    await settle();
    gone = true;
    await pass(1500);
    gone = false;
    await pass(500);
    assert.deepEqual(sent('subscribe').at(-1).payload.startBaseline, 'start_1');
    assert.deepEqual([store.getStatus().chosenBaseline, sent('subscribe').at(-1).payload.baselineId], ['start', null]);
});

timed('a comparison that the server refuses is not asked for again until the viewer chooses it', async () => {
    let refusing = true;
    const here = scene({answers: frame => {
        const known = withStart(frame);
        return {...known, modify_viewport: body => (refusing && body.payload.baselineId ? {status: 409, body: {message: 'not now'}} : known.modify_viewport(body))};
    }, defaultBaseline: 'start'});
    const {store} = here;
    await settle();
    store.setDiffDisplayMode('delta');
    await pass(5000);
    assert.deepEqual(compared(here).filter(Boolean), ['start']);
    assert.equal(store.getStatus().chosenBaseline, null);
    assert.match(store.getStatus().lastError, /not now/);
    refusing = false;
    store.selectBaseline('start');
    await settle();
    assert.equal(store.getStatus().activeBaselineId, 'start');
});

timed('a page that wants no start, or a server that keeps none, compares with nothing', async () => {
    const without = scene();
    await settle();
    without.store.setDiffDisplayMode('delta');
    await settle();
    assert.equal('startBaseline' in without.sent('subscribe')[0].payload, false);
    const earlier = scene({defaultBaseline: 'start'});
    await settle();
    earlier.store.setDiffDisplayMode('delta');
    await settle();
    assert.deepEqual([compared(without), compared(earlier)], [[], []]);
});
