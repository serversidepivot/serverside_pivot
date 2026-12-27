// Charts beside a live table show the table's own figures, hold and resume with it, and read their rows from
// the server again only when the stream cannot supply them: never two reads at a time, never at every tick.
const assert = require('node:assert/strict');
const {test, mock} = require('node:test');
const path = require('node:path');
const frontend = path.join(__dirname, '..', 'serverside_pivot');
const {createRequire} = require('node:module');
const {buildSync} = createRequire(path.join(frontend, 'package.json'))('esbuild');

/** Just enough React to render one hook again and again. */
let slots, at, effects, render;
const same = (left, right) => left && right && left.length === right.length && left.every((item, index) => Object.is(item, right[index]));
const react = {
    useRef: value => slots[at++] ??= {current: value},
    useState: initial => {
        const slot = slots[at++] ??= {value: typeof initial === 'function' ? initial() : initial};
        return [slot.value, next => { slot.value = typeof next === 'function' ? next(slot.value) : next; render(); }];
    },
    useMemo: (run, inputs) => {
        const slot = slots[at++] ??= {};
        if (!same(slot.inputs, inputs)) Object.assign(slot, {inputs, value: run()});
        return slot.value;
    },
    useCallback: (value, inputs) => react.useMemo(() => value, inputs),
    useEffect: (run, inputs) => {
        const slot = slots[at++] ??= {};
        if (!inputs || !same(slot.inputs, inputs)) effects.push(() => { slot.cleanup?.(); slot.inputs = inputs; slot.cleanup = run(); });
    },
    useLayoutEffect: (run, inputs) => react.useEffect(run, inputs),
};
function mount(body) {
    slots = [];
    let result;
    let busy = false;
    let again = false;
    render = () => {
        if (busy) { again = true; return; }
        busy = true;
        do {
            again = false;
            at = 0;
            effects = [];
            result = body();
            effects.forEach(run => run());
        } while (again);
        busy = false;
    };
    render();
    return {get result() { return result; }, render, unmount: () => slots.forEach(slot => slot.cleanup?.())};
}

const entry = ['../components/Charts/useIsNewDrawing.js', 'useLiveCharts.ts', 'useLiveTableRows.ts', 'useViewportSubscriptionStore.ts', 'useRuntimeChartRequestDispatch.js', 'useRuntimeResponsePostCommit.js', 'useRuntimeChartModels.js']
    .map(file => `export * from ${JSON.stringify(path.join(frontend, 'src/lib/runtime', file).replaceAll('\\', '/'))};`).join('');
const bundle = buildSync({
    stdin: {contents: entry, resolveDir: frontend}, bundle: true, write: false, format: 'cjs', platform: 'node', external: ['react'], loader: {'.js': 'jsx'},
});
const mod = {exports: {}};
new Function('module', 'exports', 'require', bundle.outputFiles[0].text)(mod, mod.exports, name => name === 'react' ? react : require(name));
const live = mod.exports;

const row = (desk, pnl) => ({_path: desk, _canonicalPath: `["${desk}"]`, pnl});
const DESKS = ['Bonds', 'Metals'];

/** A table that streams `DESKS` and one chart over `chartRows`, wired as in the application. */
function scene(chartRows, {locked = false, totalRows = chartRows.length} = {}) {
    const store = new live.ViewportSubscriptionStore();
    let seq = 0;
    const send = (type, revision, values = {}) => store.ingestFrame({
        type, seq: type === 'HEARTBEAT' ? seq : ++seq, subscriptionId: 's', sourceRevision: revision,
        changedRevision: revision, structureRevision: 1, ...values,
    });
    store.patchStatus({active: true});
    send('SNAPSHOT', 1, {rows: DESKS.map(desk => row(desk, 1))});
    const requests = [];
    const active = {current: null};
    const completed = {current: {}};
    const paneData = {current: {}};
    const state = {chartData: null, stateEpoch: 1};
    const candidates = [{paneId: 'pane', signature: 'desks', request: {}}];
    const lockedIds = new Set(locked ? ['pane'] : []);
    const refs = {current: 0};
    const view = mount(() => {
        const clock = live.useLiveChartClock(store, true);
        const shown = live.useLiveChartPaneData(store, clock, paneData.current, lockedIds);
        live.useLiveChartReads(store, clock, paneData.current, candidates, lockedIds, completed);
        live.useRuntimeResponsePostCommit({
            activeChartRequestRef: active, completedChartRequestSignaturesRef: completed, chartData: state.chartData,
            pendingDataProfilerCommitRef: {current: null},
            setChartPaneDataById: next => { paneData.current = next(paneData.current); render(); },
        });
        live.useRuntimeChartRequestDispatch({getState: () => ({
            activeChartRequestRef: active, chartRequestCandidates: candidates, completedChartRequestSignaturesRef: completed,
            chartRequestSeqRef: refs, requestVersionRef: {current: 0}, clientInstanceRef: refs, sessionIdRef: refs,
            emitRuntimeRequest: (kind, request) => requests.push(request), setPropsRef: {current: () => undefined},
            serverSide: true, totalCenterCols: 1, stateEpoch: 1,
        })});
        return shown.pane;
    });
    return {
        store, send, requests, active, completed, view, chartRows,
        tick: (revision, pnl, desk = 'Bonds', marks = {}) => send('PATCH', revision, {...marks,
            cellPatches: [{rowId: desk, canonicalPath: `["${desk}"]`, colId: 'pnl', value: pnl, prevValue: 0}]}),
        answer: rows => { state.chartData = {paneId: 'pane', requestSignature: 'desks', totalRows, rows}; view.render(); },
        shown: () => view.result?.rows.map(item => item.pnl),
    };
}

function timed(name, body) {
    test(name, () => {
        mock.timers.enable({apis: ['setTimeout', 'Date'], now: 1_000_000});
        try { body(); } finally { mock.timers.reset(); }
    });
}

timed('a chart whose rows the table streams follows it without any request', () => {
    const chart = scene([]);
    assert.equal(chart.requests.length, 1);
    chart.answer(DESKS.map(desk => row(desk, 1)));
    let redraws = 0;
    let last = chart.view.result;
    for (let revision = 2; revision < 42; revision += 1) { // ten ticks per second
        chart.tick(revision, revision);
        mock.timers.tick(100);
        if (chart.view.result !== last) redraws += 1;
        last = chart.view.result;
    }
    mock.timers.tick(live.CHART_REDRAW_MS);
    assert.deepEqual(chart.shown(), [41, 1], 'the last tick is shown');
    assert.ok(redraws >= 6 && redraws <= 8, `four seconds make ${redraws} redraws`);
    assert.equal(chart.requests.length, 1);
    const data = chart.view.result;
    chart.send('HEARTBEAT', 42, {changedRevision: 41});
    mock.timers.tick(5000);
    assert.equal(chart.view.result, data, 'a change that does not concern the view redraws nothing');
});

timed('a pause or a freeze holds the chart at the figures of the table, and resuming catches up', () => {
    for (const hold of [{paused: true, pauseMode: 'pause_live'}, {frozenSnapshotId: 'f', pauseMode: 'freeze_snapshot'}]) {
        const chart = scene([]);
        chart.answer([...DESKS.map(desk => row(desk, 1)), row('Rates', 1)]); // not all of them are streamed
        mock.timers.tick(5000);
        const before = chart.requests.length;
        chart.answer([...DESKS.map(desk => row(desk, 1)), row('Rates', 1)]);
        mock.timers.tick(5000);
        chart.tick(2, 7);
        if (hold.frozenSnapshotId) chart.send('SNAPSHOT', 2, {...hold, changedRevision: undefined, structureRevision: undefined, rows: [row('Bonds', 7), row('Metals', 1)]});
        else chart.send('HEARTBEAT', 2, {...hold, changedRevision: undefined, structureRevision: undefined});
        assert.deepEqual(chart.shown(), [7, 1, 1], 'the chart does not wait for its next redraw to match the held table');
        const held = chart.view.result;
        chart.answer([row('Bonds', 9), row('Metals', 9), row('Rates', 9)]); // asked for before the hold
        mock.timers.tick(20000);
        assert.deepEqual(chart.shown(), [7, 1, 1]);
        assert.equal(chart.view.result, held);
        assert.ok(chart.requests.length <= before + 1, 'nothing is read during the hold');
        chart.send('SNAPSHOT', 9, {paused: false, frozenSnapshotId: null, pauseMode: 'active', rows: [row('Bonds', 9), row('Metals', 9)]});
        assert.deepEqual(chart.shown().slice(0, 2), [9, 9], 'resuming shows the table of now at once');
        chart.view.unmount();
    }
});

timed('rows that the table does not stream are read again, one read at a time and rarely', () => {
    const chart = scene([]);
    const answer = pnl => chart.answer([...DESKS.map(desk => row(desk, 1)), row('Rates', pnl)]);
    answer(1);
    const first = chart.requests.length;
    let waiting = 0;
    let revision = 1;
    for (let step = 0; step < 100; step += 1) { // ten seconds, ten ticks per second, an answer takes 600 ms
        chart.tick(++revision, revision);
        mock.timers.tick(100);
        if (chart.active.current && ++waiting === 6) {
            waiting = 0;
            const bars = chart.view.result;
            assert.ok(bars.rows.length === 3, 'the chart keeps its bars while it reads');
            answer(revision);
        }
    }
    const reads = chart.requests.length - first;
    assert.ok(reads >= 3 && reads <= 5, `ten seconds make ${reads} reads`);
    assert.ok(chart.shown()[2] > 50, 'they bring the other rows up to date');
    const ids = chart.requests.map(request => request.requestId);
    assert.equal(new Set(ids).size, ids.length, 'an answer with a known id would be dropped as a duplicate');
});

timed('a new row is read, a failed read keeps the bars and is not repeated at once', () => {
    const chart = scene([]);
    chart.answer(DESKS.map(desk => row(desk, 1)));
    assert.equal(chart.requests.length, 1);
    chart.send('PATCH', 2, {structureRevision: 2, cellPatches: []});
    mock.timers.tick(live.CHART_READ_MS);
    assert.equal(chart.requests.length, 2, 'a desk was added');
    // What the response lifecycle does with a refusal.
    assert.equal(chart.active.current.again, true);
    chart.completed.current.pane = chart.active.current.signature;
    chart.active.current = null;
    for (let revision = 3; revision < 60; revision += 1) {
        chart.tick(revision, revision, 'Bonds', {structureRevision: 2});
        mock.timers.tick(100);
    }
    assert.equal(chart.requests.length, 2);
    assert.deepEqual(chart.view.result.rows.length, 2);
    mock.timers.tick(10000);
    assert.equal(chart.requests.length, 3, 'it is tried again later');
});

timed('a locked chart stays as it was locked', () => {
    const chart = scene([], {locked: true});
    chart.answer(DESKS.map(desk => row(desk, 1)));
    chart.tick(2, 50);
    mock.timers.tick(20000);
    assert.deepEqual(chart.shown(), [1, 1]);
    assert.equal(chart.requests.length, 1);
});

test('ECharts draws a chart from nothing only when more than its figures changed', () => {
    const chart = (values, extra = {}) => ({
        xAxis: {type: 'category', data: ['A', 'B']}, yAxis: {type: 'value', max: Math.max(...values)},
        series: [{type: 'bar', name: 'P&L', data: values, label: {formatter: ({dataIndex}) => values[dataIndex]}}], ...extra,
    });
    let option = chart([1, 2]);
    const view = mount(() => live.useIsNewDrawing(option));
    const draw = next => { option = next; view.render(); return view.result; };
    assert.equal(view.result, true);
    assert.equal(draw(chart([3, 4])), false);
    assert.equal(draw(chart([5, 6, 7])), false);
    assert.equal(draw(chart([5, 6], {backgroundColor: '#000'})), true);
    assert.equal(draw(chart([5, 6], {backgroundColor: '#000', series: []})), true);
});

timed('the table reads its rows again when the stream adds one, and not for cells or during a hold', () => {
    const {store, send, tick} = scene([]);
    let reads = 0;
    mount(() => live.useLiveTableRows(store, true, () => { reads += 1; }));
    const after = (ms = 5000) => { mock.timers.tick(ms); return reads; };
    tick(2, 5);
    assert.equal(after(), 0, 'cells are patched in place');
    const insert = {rowOps: [{op: 'insert'}], cellPatches: []};
    for (let revision = 3; revision < 43; revision += 1) { send('PATCH', revision, insert); mock.timers.tick(100); }
    assert.ok(reads >= 2 && reads <= 3, `four seconds of new rows make ${reads} reads`);
    const before = after();
    send('HEARTBEAT', 43, {paused: true, pauseMode: 'pause_live'});
    send('SNAPSHOT', 44, {paused: true, pauseMode: 'pause_live', rowCount: 9, structureRevision: 44, rows: []});
    assert.equal(after(), before, 'a held table keeps its rows');
    send('SNAPSHOT', 45, {paused: false, pauseMode: 'active', rowCount: 10, structureRevision: 45, rows: []});
    assert.equal(after(), before + 1);
    send('SNAPSHOT', 46, {rowCount: 14, structureRevision: 45, rows: []});
    assert.equal(after(), before + 1, 'the user expanded a group');
});

test('the rows of earlier redraws are released', async () => {
    require('node:v8').setFlagsFromString('--expose-gc');
    const collect = require('node:vm').runInNewContext('gc');
    const none = [];
    const panes = [{id: 'p', source: 'pivot', chartType: 'bar'}];
    const table = {getLeftLeafColumns: () => none, getCenterLeafColumns: () => none, getRightLeafColumns: () => none, getVisibleLeafColumns: () => none};
    let paneData;
    const earlier = [];
    const next = revision => {
        const rows = [row('Bonds', revision)];
        earlier.push(new WeakRef(rows));
        paneData = {p: {rows, requestSignature: 'r'}};
    };
    next(0);
    const view = mount(() => live.useRuntimeChartModels({
        table, chartCanvasPanes: panes, chartPaneDataById: paneData, chartPanelMeasureIds: 'all', chartPanelLayers: none, colFields: none,
        rowFields: none, columns: none, effectiveTopRows: none, effectiveCenterRows: none, effectiveBottomRows: none, loadedRows: none,
        selectedCells: {}, serverSide: true, setPropsRef: {}, getDisplayRows: () => none,
    }));
    for (let revision = 1; revision < 20; revision += 1) { next(revision); view.render(); }
    await new Promise(resolve => setImmediate(resolve));
    collect();
    const kept = earlier.filter(rows => rows.deref()).length;
    assert.ok(kept <= 3, `${kept} of 20 redraws are still in memory`);
});
