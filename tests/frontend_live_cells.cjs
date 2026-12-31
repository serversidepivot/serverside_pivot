// Cells of a ticking table: a rebuilt column definition must not replace a cell's elements (a click whose button
// is replaced between press and release is lost), and the tick arrow stays clear of the figure.
// The same is checked in a real browser when a release is certified; here are the rules it relies on.
const assert = require('node:assert/strict');
const {test} = require('node:test');
const path = require('node:path');
const {createRequire} = require('node:module');
const frontend = path.join(__dirname, '..', 'serverside_pivot');
const local = createRequire(path.join(frontend, 'package.json'));
const {buildSync} = local('esbuild');
const React = local('react');
const {renderToStaticMarkup} = local('react-dom/server');

function load(file, react) {
    const bundle = buildSync({
        entryPoints: [path.join(frontend, 'src/lib', file)], bundle: true, write: false, format: 'cjs', platform: 'node',
        external: ['react', 'react-dom', '@tanstack/react-table'], loader: {'.js': 'jsx', '.css': 'empty'},
    });
    const mod = {exports: {}};
    new Function('module', 'exports', 'require', bundle.outputFiles[0].text)(
        mod, mod.exports, name => name === 'react' ? react : local(name));
    return mod.exports;
}

const withoutHooks = {...React, default: React, useCallback: value => value, useMemo: run => run()};

/** Every element that a component boundary of the cell renders, found without mounting it. */
function drawnBy(element, found = []) {
    if (Array.isArray(element)) element.forEach(child => drawnBy(child, found));
    if (!React.isValidElement(element)) return found;
    if (typeof element.props.render === 'function') found.push(element.props.render());
    drawnBy(element.props.children, found);
    return found;
}

test('a rebuilt cell template keeps the elements of the cell, with and without a cell click handler', () => {
    const {useCellRenderers} = load('hooks/render/useCellRenderers.tsx', withoutHooks);
    const nothing = () => undefined;
    for (const onApiCellClick of [undefined, nothing]) {
        const {renderCell} = Object.fromEntries(Object.entries(useCellRenderers({
            serverSide: true, selectedCells: {}, theme: {}, getStickyStyle: () => ({}), isDarkTheme: () => false,
            handleCellMouseDown: nothing, handleCellMouseEnter: nothing, onApiCellClick, handleContextMenu: nothing,
            handleFillMouseDown: nothing, visibleLeafColIndexMap: new Map([['hierarchy', 0]]), getConditionalStyle: () => ({}),
            tableRef: {current: null}, cellFormatRules: {}, resolveEditedCellMarker: () => null,
            resolveCellDisplayValue: (row, column, given) => given, table: {},
        }, {
            baseCellStyle: {}, themeBgs: {}, EMPTY_STYLE: {}, DATA_BAR_SPAN_STYLE: {}, SKELETON_CELL_STYLE: {},
        })));
        const draw = () => {
            const cell = {
                id: 'Bonds_hierarchy', getValue: () => 'Bonds', getContext: () => ({label: 'Bonds'}),
                row: {id: 'Bonds', index: 0, original: {_path: 'Bonds', depth: 0}},
                // What useColumnDefs does at every tick: the same template as a new function.
                column: {id: 'hierarchy', getSize: () => 100, columnDef: {
                    cell: ({label}) => React.createElement('button', {type: 'button'}, label),
                }},
            };
            const [content] = drawnBy(renderCell(cell, 0));
            return content;
        };
        assert.equal(draw().type, 'button', 'React must see the button itself: a component made per tick is replaced');
        assert.equal(draw().type, draw().type);
    }
});

const {LiveCellDisplay, glyphSide} = load('components/LiveCellDisplay.tsx', React);

function cellStore(meta, diffDisplayMode = 'value', late = false) {
    return {
        isRowLate: () => late, getCellMeta: () => meta, getRowLifecycle: () => 'normal', subscribeCell: () => () => undefined, subscribeRow: () => () => undefined,
        getStatus: () => ({diffDisplayMode, activeBaselineId: null, showSparklineTooltip: true, showPnlExplain: true}),
    };
}
const meta = {
    value: 1234, prevValue: 1200, tickSeq: 1, tickDir: 'up', tickDelta: 34, tickPct: 0.028, baselineValue: null,
    baselineDelta: null, baselinePct: null, deltaUnit: 'abs', sparklineHistory: [1200, 1234], varianceDrivers: [], softStale: false,
};
const html = (given, mode, {late, ...props} = {}) => renderToStaticMarkup(React.createElement(LiveCellDisplay, {
    store: cellStore(given, mode, late), ...props, rowKey: 'Bonds', colId: 'pnl_sum', fallbackContent: React.createElement('b', null, '1,234'),
}));
const tags = markup => markup.replace(/<span[^>]*(aria-hidden)[^>]*><\/span>/g, '').match(/<\/?[a-z]+/g).join('');

test('the tick arrow lies outside its figure in every display mode', () => {
    for (const mode of ['value', 'delta', 'pctDelta', 'split']) {
        const glyph = html(meta, mode).match(/<span[^>]*data-live-tick-glyph[^>]*>/)[0];
        assert.match(glyph, /position:absolute/, 'it takes no room, so that a tick does not move the figure');
        assert.match(glyph, /right:100%/, `${mode}: it ends where the figure begins`);
    }
});

test('the arrow is shown where the cell has room, else not at all', () => {
    const cell = {left: 0, right: 100};
    assert.equal(glyphSide(cell, {left: 40, right: 90}, 8), 'left');
    assert.equal(glyphSide(cell, {left: 8, right: 60}, 8), 'right', 'a figure aligned left has its room after it');
    assert.equal(glyphSide(cell, {left: -20, right: 60}, 8), null, 'a figure that is cut off comes first');
    assert.equal(glyphSide(cell, {left: 8, right: 92}, 8), null, 'a figure as wide as its cell');
    assert.equal(glyphSide(cell, {left: -30, right: 92}, 8), null, 'a figure cut by its cell');
    assert.equal(glyphSide({left: 0, right: 200}, {left: 14, right: 184}, 16), null, 'the same rule when zoomed');
});

test('the first tick neither moves nor replaces the content of a cell', () => {
    assert.equal(tags(html(null)), tags(html(meta)), 'the same elements before and after');
    assert.doesNotMatch(html(meta), /padding:1px [1-9]/, 'no space that the cell did not have before');
});

test('a value that is still being recomputed is announced', () => {
    const syncing = html({...meta, softStale: true});
    assert.match(syncing, /data-freshness="syncing"/);
    assert.match(syncing, /title="Syncing latest revision…"/);
    assert.match(html(meta), /data-freshness="live"/);
});

test('a row that the live view did not cover in time is dimmed, and no other', () => {
    for (const isHierarchy of [false, true]) {
        for (const given of [null, meta]) {
            const late = html(given, 'value', {isHierarchy, late: true});
            assert.match(late, /data-freshness="syncing"/);
            assert.match(late, /opacity:0\.(6|85)/);
            assert.match(late, /title="Syncing latest revision…"/);
            assert.match(late, /1,234/, 'its figure can be read');
            const covered = html(given, 'value', {isHierarchy});
            assert.doesNotMatch(covered, /syncing|Syncing|opacity:0\.(6|85)/);
        }
    }
    assert.equal(tags(html(null, 'value', {late: true})), tags(html(null)), 'the mark does not replace the content');
});
