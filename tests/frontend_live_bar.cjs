// What the strip above a live table says and offers, in each state of the live view.
const assert = require('node:assert/strict');
const {test} = require('node:test');
const path = require('node:path');
const {createRequire} = require('node:module');
const frontend = path.join(__dirname, '..', 'serverside_pivot');
const local = createRequire(path.join(frontend, 'package.json'));
const {buildSync} = local('esbuild');
const React = local('react');
const {renderToStaticMarkup} = local('react-dom/server');

const entry = ['components/LiveStreamDiffBar.tsx', 'components/LiveExplainSidePanel.tsx', 'runtime/useViewportSubscriptionStore.ts']
    .map(file => `export * from ${JSON.stringify(path.join(frontend, 'src/lib', file).replaceAll('\\', '/'))};`).join('');
const bundle = buildSync({
    stdin: {contents: entry, resolveDir: frontend}, bundle: true, write: false, format: 'cjs', platform: 'node',
    external: ['react', 'react-dom'], loader: {'.js': 'jsx', '.css': 'empty'},
});
const mod = {exports: {}};
new Function('module', 'exports', 'require', bundle.outputFiles[0].text)(
    // The strip measures itself once it is on a page.
    mod, mod.exports, name => (name === 'react' ? {...React, default: React, useLayoutEffect: () => undefined} : local(name)));
const {LiveExplainSidePanel, LiveStreamDiffBar, ViewportSubscriptionStore} = mod.exports;

const fresh = values => ({state: 'refreshed', ageMs: 4000, maxStalenessMs: 60000, at: Date.now(), tick: performance.now(), ...values});
function strip(status) {
    const store = new ViewportSubscriptionStore({
        active: true, connectionStatus: 'live', subscriptionId: 's', mode: 'consistent_refresh', freshness: fresh(), ...status,
    });
    const markup = renderToStaticMarkup(React.createElement(LiveStreamDiffBar, {store, theme: null}));
    const find = expression => (expression.exec(markup) || [])[1];
    const button = name => find(new RegExp(`(<button[^>]*data-live-${name}-btn[^>]*>)`));
    return {
        markup,
        pill: markup.slice(markup.indexOf('data-live-status-pill')).split('</span></span>')[0].replace(/^[^>]*>/, '').replace(/<[^>]*>/g, ' ').replace(/ +/g, ' ').trim(),
        kind: find(/data-live-label="([^"]*)"/),
        message: find(/data-live-message="true"[^>]*>([^<]*)</),
        offers: ['pause', 'freeze', 'reconnect'].filter(name => button(name) && !/disabled=""/.test(button(name))),
        compares: ['data-live-sort-lock', 'data-pin-baseline-btn', 'title="Show absolute variance', 'data-changed-only-btn'].filter(mark => {
            const tag = (markup.match(/<button[^>]*>/g) || []).find(each => each.includes(mark));
            return tag && !/disabled=""/.test(tag);
        }).length,
    };
}
const says = status => { const {kind, message, offers} = strip(status); return [kind, message, offers]; };

test('the strip says how old the figures are', () => {
    assert.match(strip().pill, /^Updated 4 s ago/);
    assert.match(strip({freshness: fresh({ageMs: 180000})}).pill, /^Late by 2 min/);
    assert.match(strip({mode: 'exact_incremental', freshness: fresh({state: 'live', maxStalenessMs: null})}).pill, /^Live/);
    assert.match(strip({freshness: null}).pill, /^Rebuilding/);
    assert.doesNotMatch(strip().markup, /Polling|tier/, 'not how the server does it');
});

test('a stopped view and a refusal say why, where it can be read', () => {
    assert.deepEqual(says({freshness: fresh({state: 'stopped'}), message: 'The database does not answer'}),
        ['stopped', 'The database does not answer', []]);
    assert.deepEqual(says({connectionStatus: 'refused', subscriptionId: null, freshness: null, lastError: 'This view has no key'}),
        ['off', 'This view has no key', ['reconnect']]);
    assert.deepEqual(says({lastError: 'Freeze failed: too many rows'}), ['aged', 'Freeze failed: too many rows', ['pause', 'freeze']]);
    assert.equal(strip({connectionStatus: 'refused', mode: null, activeBaselineId: 'b'}).compares, 0);
});

test('a lost connection shows the age and does not move the table', () => {
    assert.deepEqual(says({connectionStatus: 'error', lastError: 'Failed to fetch'}), ['offline', undefined, ['reconnect']]);
    assert.match(strip({connectionStatus: 'error', lastError: 'Failed to fetch'}).pill, /^Offline updated 4 s ago/);
});

test('a held view can be released', () => {
    assert.deepEqual(says({connectionStatus: 'paused', paused: true}), ['paused', undefined, ['pause', 'freeze']]);
    assert.deepEqual(says({connectionStatus: 'frozen', frozenSnapshotId: 'f'}), ['frozen', undefined, ['freeze']]);
    assert.deepEqual(says({connectionStatus: 'connecting', freshness: null}), ['waiting', undefined, []]);
});

test('a stopped view offers only what works on its last figures, and says why', () => {
    const stopped = {freshness: fresh({state: 'stopped'}), message: 'The publication is gone'};
    const {offers, compares, markup} = strip(stopped);
    assert.deepEqual([offers, compares], [[], 2], 'the change and the changed rows, not a new baseline or another order');
    assert.equal(markup.match(/title="The publication is gone"/g).length, 4);
    assert.deepEqual(strip({...stopped, connectionStatus: 'paused', paused: true}).offers, ['pause'], 'a paused one can go on');
    assert.deepEqual(strip({...stopped, connectionStatus: 'frozen', frozenSnapshotId: 'f'}).offers, ['freeze'], 'a frozen one can be released');
    assert.match(strip({...stopped, message: null}).markup, /title="Live has stopped for this pivot"/);
});

test('a table that the server cannot copy offers neither Freeze nor a new baseline, and says why', () => {
    const elsewhere = {noCopy: 'Freeze and Baseline need a DuckDB table'};
    const {offers, compares, markup} = strip(elsewhere);
    assert.deepEqual([offers, compares], [['pause'], 3], 'a baseline that server code captured can be compared with');
    assert.equal(markup.match(/title="Freeze and Baseline need a DuckDB table"/g).length, 2);
    assert.deepEqual(strip({...elsewhere, connectionStatus: 'frozen', frozenSnapshotId: 'f'}).offers, ['freeze'], 'it can be released');

    const pin = status => {
        const pinnedExplainCell = {rowKey: 'A', colId: 'sales_sum', rowLabel: 'A', colLabel: 'Sales'};
        const store = new ViewportSubscriptionStore({active: true, connectionStatus: 'live', subscriptionId: 's', pinnedExplainCell, ...status});
        const panel = renderToStaticMarkup(React.createElement(LiveExplainSidePanel, {store, theme: null, position: 'right'}));
        return panel.match(/<button[^>]*>(?=[^<]*Pin T)/)[0];
    };
    assert.doesNotMatch(pin({}), /disabled=/);
    assert.match(pin(elsewhere), /disabled="" title="Freeze and Baseline need a DuckDB table"/);
});

test('a view that is read again as a whole offers neither Freeze nor Compare nor a locked order, and says why', () => {
    assert.deepEqual([strip().compares, strip().offers], [4, ['pause', 'freeze']]);
    const reloaded = strip({mode: 'visible_reload'});
    assert.deepEqual([reloaded.compares, reloaded.offers], [0, ['pause']]);
    assert.match(reloaded.markup, /title="Not for this pivot: its rows are read again after each change/);
    assert.deepEqual(strip({mode: 'visible_reload', connectionStatus: 'frozen', frozenSnapshotId: 'f'}).offers, ['freeze'], 'it can be released');
});

test('changes are measured from the start until the viewer chooses otherwise', () => {
    const chosen = status => (/data-baseline-select[\s\S]*?<\/(?:button|select)>/.exec(strip(status).markup) || [''])[0].replace(/<[^>]*>/g, ' ');
    const start = {id: 's', label: 'Start 09:05'};
    assert.match(chosen({start, chosenBaseline: 'start'}), /Start 09:05/);
    assert.match(chosen({start, chosenBaseline: null}), /No baseline/);
    assert.match(chosen({start, chosenBaseline: 'start', noCopy: 'Freeze and Baseline need a DuckDB table'}), /Start 09:05/, 'on every database');
    assert.equal(chosen({chosenBaseline: 'start'}), '', 'nothing to choose from');
});
