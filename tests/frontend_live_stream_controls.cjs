// The live view asks the server for what it shows (every measure setting), says when a value is still being
// recomputed instead of blanking it, and tells an open event stream the cadence chosen in its menu.
const assert = require('node:assert/strict');
const {test, mock} = require('node:test');
const path = require('node:path');
const frontend = path.join(__dirname, '..', 'serverside_pivot');
const {buildSync} = require(path.join(frontend, 'node_modules', 'esbuild'));

// Just enough React to run one hook: refs persist, and effects run once after the first render.
const refs = [];
let cursor = 0;
const effects = [];
const react = {
    useRef: value => refs[cursor++] ??= {current: value},
    useEffect: run => { effects.push(run); },
    useCallback: value => value,
    useMemo: run => run(),
    useState: value => [value, () => undefined],
};
const bundle = buildSync({
    entryPoints: [path.join(frontend, 'src/lib/runtime/useViewportSubscriptionStore.ts')],
    bundle: true, write: false, format: 'cjs', platform: 'node', external: ['react'],
});
const mod = {exports: {}};
new Function('module', 'exports', 'require', bundle.outputFiles[0].text)(mod, mod.exports, name => name === 'react' ? react : require(name));
const {ViewportSubscriptionStore, useViewportSubscriptionStore} = mod.exports;

const row = values => ({_path: 'Bonds', _canonicalPath: '["Bonds"]', ...values});
const patch = values => ({rowId: 'Bonds', canonicalPath: '["Bonds"]', colId: 'pnl_median', ...values});
const frame = (type, seq, values) => ({type, seq, subscriptionId: 's', sourceRevision: seq, ...values});

test('a value that is being recomputed stays on screen and is marked, without a flash', () => {
    const store = new ViewportSubscriptionStore();
    const patched = [];
    store.setCallbacks({onPatchRows: rows => patched.push(rows.get('["Bonds"]'))});
    const median = () => store.getCellMeta('["Bonds"]', 'pnl_median');
    let drawn = 0;
    store.subscribeCell('["Bonds"]', 'pnl_median', () => { drawn += 1; });

    store.ingestFrame(frame('SNAPSHOT', 1, {rows: [row({pnl_sum: 10, _syncing: ['pnl_median']})]}));
    assert.deepEqual(patched, [{pnl_sum: 10}], 'the grid keeps the median that it loaded itself');
    assert.equal(median().softStale, true);
    assert.equal(drawn, 1);
    assert.equal(store.getCellMeta('["Bonds"]', 'pnl_sum').softStale, false);

    store.ingestFrame(frame('PATCH', 2, {cellPatches: [patch({value: 5, prevValue: null, syncing: false})]}));
    assert.deepEqual([median().value, median().softStale, median().tickDir], [5, false, null]);

    store.ingestFrame(frame('PATCH', 3, {cellPatches: [patch({value: 8, prevValue: 5, tickDelta: 3, tickDir: 'up', syncing: false})]}));
    const tick = median();
    store.ingestFrame(frame('PATCH', 4, {cellPatches: [patch({value: 8, prevValue: 8, tickDelta: 0, tickDir: null, syncing: true})]}));
    assert.deepEqual({...median(), updatedAt: 0}, {...tick, softStale: true, updatedAt: 0}, 'only the mark changes');
    store.ingestFrame(frame('PATCH', 5, {cellPatches: [patch({value: 6, prevValue: 8, tickDelta: -2, tickDir: 'down', syncing: false})]}));
    assert.deepEqual([median().value, median().softStale, median().tickDir, median().tickSeq], [6, false, 'down', tick.tickSeq + 1]);

    store.ingestFrame(frame('PATCH', 6, {cellPatches: [], grandTotalPatch: {pnl_median: {value: 7, prevValue: 7, syncing: true}}}));
    assert.equal(store.getCellMeta('__GRAND_TOTAL__', 'pnl_median').softStale, true, 'the grand total has the mark too');
});

test('the engine in the browser applies its frames at the chosen cadence, and leaves none out', () => {
    mock.timers.enable({apis: ['setTimeout', 'Date'], now: 1e12});
    refs.length = effects.length = cursor = 0;
    let listener;
    const acknowledged = [];
    const snapshot = {type: 'SNAPSHOT', seq: 1, subscriptionId: 's', sourceRevision: 1, rows: [row({pnl_sum: 0})]};
    const engine = {
        getSourceRevision: () => 1, listBaselines: () => [], unsubscribe: () => undefined, pause: () => null,
        acknowledge: (id, seq) => acknowledged.push(seq),
        subscribe: (shape, options) => { listener = options.listener; return {subscription: {subscriptionId: 's'}, initialFrame: snapshot}; },
    };
    const store = useViewportSubscriptionStore({
        serverSide: false, clientTransport: {getSubscriptionEngine: () => engine, getTelemetry: () => ({coreServed: false})},
        streamingConfig: {enabled: true, cadenceMs: 1000}, queryContext: {table: 'trades', rowFields: ['desk'], colFields: [], valConfigs: []},
    });
    const cleanups = effects.map(run => run());
    const total = () => store.getCellMeta('Bonds', 'pnl_sum').value;
    const tick = seq => listener(frame('PATCH', seq, {cellPatches: [patch({colId: 'pnl_sum', value: seq, prevValue: seq - 1})]}));
    tick(2);
    assert.equal(total(), 2, 'the first one at once');
    tick(3);
    tick(4);
    mock.timers.tick(900);
    assert.equal(total(), 2);
    mock.timers.tick(100);
    assert.deepEqual([total(), acknowledged], [4, [2, 3, 4]]);
    tick(5);
    store.setCadenceMs(100);
    assert.equal(total(), 5, 'a new cadence does not keep back what waits');
    tick(6);
    store.pauseLive();
    assert.equal(total(), 6, 'what was there before the pause is shown');
    cleanups.forEach(cleanup => typeof cleanup === 'function' && cleanup());
    mock.timers.reset();
    refs.length = effects.length = cursor = 0;
});

test('the stream is opened with every measure setting, and hears about a new cadence', async () => {
    const requests = [];
    let send;
    global.fetch = async (url, options) => {
        const body = JSON.parse(options.body);
        requests.push([url, body]);
        if (url !== '/live') return {ok: true, status: 200, json: async () => ({})};
        return {ok: true, status: 200, body: {getReader: () => ({read: () => new Promise(resolve => {
            send = message => resolve({done: false, value: Buffer.from(`data: ${JSON.stringify(message)}\n\n`)});
        })})}};
    };
    const settled = () => new Promise(resolve => setTimeout(resolve, 5));
    const pivotId = {type: 'pivot', index: 2};
    const store = useViewportSubscriptionStore({
        pivotId,
        serverSide: true,
        streamingConfig: {enabled: true, transport: 'sse', streamEndpoint: '/live', cadenceMs: 250},
        queryContext: {
            table: 'trades', rowFields: ['desk'], colFields: ['quarter'], showRowTotals: true, valConfigs: [
                {field: 'pnl', agg: 'first', orderBy: 'day'}, {field: 'pnl', agg: 'percentile', percentile: 0.9},
                {field: 'f1', agg: 'formula', formula: '[Q1_pnl_first] * 2', formulaScope: 'columns', formulaRef: 'twice', label: 'Twice'},
            ],
        },
    });
    const cleanups = effects.map(run => run());
    await settled();
    const [, opened] = requests.find(([url]) => url === '/live');
    assert.equal(opened.payload.cadenceMs, 250);
    assert.equal(opened.state.showRowTotals, true);
    const [first, percentile, formula] = opened.state.valConfigs;
    assert.equal(first.orderBy, 'day');
    assert.equal(percentile.percentile, 0.9);
    assert.deepEqual([formula.formulaScope, formula.formulaRef, formula.label], ['columns', 'twice', 'Twice']);

    const cadences = () => requests.filter(([, body]) => body.action === 'set_cadence').map(([, body]) => body.payload);
    store.setCadenceMs(1000);
    assert.deepEqual(cadences(), [], 'the stream has no id yet');
    send(frame('SNAPSHOT', 1, {rows: []}));
    await settled();
    assert.deepEqual(cadences(), [{subscriptionId: 's', cadenceMs: 1000}], 'a choice made while connecting is not lost');
    store.setCadenceMs(100);
    assert.deepEqual(cadences().at(-1), {subscriptionId: 's', cadenceMs: 100});
    store.setCadenceMs(100);
    assert.equal(cadences().length, 2);
    cleanups.forEach(cleanup => typeof cleanup === 'function' && cleanup());
    const commands = requests.filter(([url]) => url !== '/live').map(([, body]) => body);
    assert.equal(commands.at(-1).action, 'unsubscribe');
    commands.forEach(command => assert.deepEqual(command.pivotId, pivotId, command.action));
});
