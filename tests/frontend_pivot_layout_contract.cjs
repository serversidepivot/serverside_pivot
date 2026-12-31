const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const root = path.resolve(__dirname, '..', 'serverside_pivot');
const babel = require(path.join(root, 'node_modules', '@babel/core'));

function load(relativePath) {
  const file = path.join(root, relativePath);
  const transformed = babel.transformSync(fs.readFileSync(file, 'utf8'), {
    filename: file,
    presets: [require(path.join(root, "node_modules", "@babel/preset-typescript")), [require(path.join(root, 'node_modules', '@babel/preset-env')), {
      targets: {node: 'current'}, modules: 'commonjs',
    }]],
  }).code;
  const module = {exports: {}};
  const localRequire = name => {
    if (name.startsWith('./normalization/') || relativePath.includes('/normalization/') && name.startsWith('./')) {
      return load('src/lib/hooks/normalization/' + path.basename(name) + '.ts');
    }
    if (name.startsWith('../../')) name = name.slice(3);
    if (name === '../utils/helpers') return {formatDisplayLabel: value => value, formatAggLabel: value => value};
    if (name === '../runtime/rowIdentity') return require('./support/rowIdentity.cjs');
    if (name === 'react') return {useCallback: callback => callback};
    if (name === './usePivotNormalization') return load('src/lib/hooks/usePivotNormalization.ts');
    return require(name);
  };
  new Function('module', 'exports', 'require', transformed)(module, module.exports, localRequire);
  return module.exports;
}

const {reconcilePivotLayoutOrder, pivotLayoutRequestFields} = load('src/lib/utils/columnOrder.js');
const {mergeSparseColSchema, deliveredSchemaWindow} = load('src/lib/hooks/usePivotNormalization.ts');
const schema = {layoutRevision: 'a'.repeat(64), total_center_cols: 3, columns: [
  {index: 0, id: 'A_sales', layoutId: 'p:A'},
  {index: 1, id: 'B_sales', layoutId: 'p:B'},
  {index: 2, id: 'C_sales', layoutId: 'p:C'},
]};

assert.deepEqual(reconcilePivotLayoutOrder(['p:missing', 'p:A', 'p:B'],
  ['B_sales', 'A_sales'], schema), ['p:missing', 'p:B', 'p:A']);
const changed = pivotLayoutRequestFields(['p:B', 'p:A'], 'a'.repeat(64), '',
  ['C_sales'], schema);
assert.deepEqual(changed.layoutManifest, ['p:B', 'p:A']);
assert.deepEqual(changed.pinnedColumnIds, ['p:C']);
const acknowledged = pivotLayoutRequestFields(['p:B', 'p:A'], 'a'.repeat(64),
  'p:B\u001fp:A', ['offscreen'], schema, false, {offscreen: 'p:offscreen'});
assert.equal(acknowledged.layoutManifest, undefined);
assert.deepEqual(acknowledged.pinnedColumnIds, ['p:offscreen']);

const oldSchema = {layoutRevision: 'a'.repeat(64), total_center_cols: 3,
  columns: [{index: 0, id: 'old'}, {index: 1, id: 'B_sales'}]};
const nextSchema = mergeSparseColSchema(oldSchema, {layoutRevision: 'b'.repeat(64),
  total_center_cols: 3, columns: [{index: 0, id: 'C_sales'}]});
assert.equal(nextSchema.columns[0].id, 'C_sales');
assert.equal(nextSchema.columns[1], null);

// The server appends pinned columns after the requested window ([57..74, 0]):
// the delivered window is the leading run, never 57..57 (an endless refetch).
const indexed = (...indexes) => indexes.map(index => ({index, id: `c${index}`}));
const windowOf = indexes => deliveredSchemaWindow(indexed(...indexes));
assert.deepEqual(windowOf([...Array.from({length: 18}, (_, i) => 57 + i), 0]), {start: 57, end: 74});
assert.deepEqual(windowOf([46, 47, 48, 3, 0]), {start: 46, end: 48});
assert.deepEqual(windowOf([1, 2, 3, 0]), {start: 0, end: 3});
assert.deepEqual(windowOf([5, 6, 7]), {start: 5, end: 7});
assert.deepEqual(deliveredSchemaWindow([]), {start: null, end: null});
assert.deepEqual(deliveredSchemaWindow(undefined), {start: null, end: null});

const {useRuntimeDataCommit} = load('src/lib/hooks/useRuntimeDataCommit.ts');
const savedManifest = ['p:A', 'p:B'];
const currentManifest = {current: savedManifest};
const latestSent = {current: savedManifest};
const {runtimePayloadCommitIsCurrent} = useRuntimeDataCommit({
  clientInstanceRef: {current: 'current-client'}, stateEpochRef: {current: 5},
  requestVersionRef: {current: 9}, latestDataVersionRef: {current: 11},
  layoutRevisionRef: {current: 'a'.repeat(64)}, layoutAcknowledgedManifestRef: {current: ''},
  pivotLayoutOrderRef: currentManifest, latestLayoutSentManifestRef: latestSent,
});
const newestResponse = {kind: 'data', clientInstance: 'current-client', stateEpoch: 5, windowSeq: 9};
const newestPayload = {dataVersion: 11, layoutRevision: 'b'.repeat(64),
  colSchema: {layoutRevision: 'b'.repeat(64)}};
assert.equal(runtimePayloadCommitIsCurrent(newestResponse, newestPayload), true);
assert.equal(runtimePayloadCommitIsCurrent(newestResponse,
  {...newestPayload, colSchema: {layoutRevision: 'a'.repeat(64)}}), false);
assert.equal(runtimePayloadCommitIsCurrent({...newestResponse, windowSeq: 8}, newestPayload), false);
assert.equal(runtimePayloadCommitIsCurrent({...newestResponse, stateEpoch: 4}, newestPayload), false);
currentManifest.current = ['p:B', 'p:A'];
assert.equal(runtimePayloadCommitIsCurrent(newestResponse, newestPayload), false);

// The page as it sends the order of its columns, with the source of the function that does it.
const stageSource = fs.readFileSync(path.join(root, 'src/lib/runtime/useViewportRuntimeStage.tsx'), 'utf8');
const senderStart = stageSource.indexOf('(forceManifest = false, recordRequest = false) =>');
const senderCode = stageSource.slice(senderStart, stageSource.indexOf('\n  }, [', senderStart) + 4);
const firstRevision = 'a'.repeat(64), secondRevision = 'b'.repeat(64);

function confirmedPage(order) {
  const stage = {
    pivotLayoutOrder: order, pivotLayoutOrderRef: {current: order}, latestLayoutSentManifestRef: {current: order},
    layoutRevisionRef: {current: firstRevision}, layoutAcknowledgedManifestRef: {current: order.join('\u001f')},
    layoutScopeCacheKeyRef: {current: 'view'}, serverSideCacheKey: 'view', cachedColSchema: schema,
    columnPinning: {}, pivotPinnedLayoutIds: {},
  };
  const sender = new Function('stage', 'pivotLayoutRequestFields', `return ${senderCode}`)(stage, pivotLayoutRequestFields);
  const requestVersionRef = {current: 1};
  const {runtimePayloadCommitIsCurrent: isCurrent, commitRuntimeDataPayload: commit} = useRuntimeDataCommit({
    clientInstanceRef: {current: 'client'}, stateEpochRef: {current: 1}, requestVersionRef, latestDataVersionRef: {current: 0},
    pendingDataProfilerCommitRef: {current: null}, finalizeTransactionHistoryResponse: () => {}, hydrateVisibleEditOverlay: () => {},
    reconcileOptimisticCellValuesWithPayload: () => {}, setFormulaErrors: () => {}, setTransportDataState: () => {},
    layoutRevisionRef: stage.layoutRevisionRef, layoutAcknowledgedManifestRef: stage.layoutAcknowledgedManifestRef,
    pivotLayoutOrderRef: stage.pivotLayoutOrderRef, latestLayoutSentManifestRef: stage.latestLayoutSentManifestRef,
  });
  return {
    stage,
    move(next) { stage.pivotLayoutOrder = stage.pivotLayoutOrderRef.current = next; },
    // A change of the layout, the totals or a report sends the order again; a scroll does not.
    send(changesStructure) { requestVersionRef.current += 1; return {seq: requestVersionRef.current, ...sender(changesStructure, true)}; },
    shows(request, revision) {
      const response = {kind: 'data', clientInstance: 'client', stateEpoch: 1, windowSeq: request.seq};
      const payload = {dataVersion: request.seq, layoutRevision: revision, colSchema: {layoutRevision: revision}};
      if (!isCurrent(response, payload)) return false;
      commit(response, payload);
      return true;
    },
  };
}

for (const order of [[], ['p:A', 'p:B', 'p:C']]) {
  const page = confirmedPage(order);
  for (let change = 0; change < 3; change += 1) { // one after the other
    const request = page.send(true);
    assert.deepEqual(request.layoutManifest, order);
    assert.equal(page.shows(request, firstRevision), true, 'an order that did not change keeps its revision');
  }
  const [left, answered] = [page.send(true), page.send(true)]; // two at once
  assert.equal(page.shows(left, firstRevision), false);
  assert.equal(page.shows(answered, firstRevision), true);

  // The columns are moved: only the revision of the new order shows them.
  const late = page.send(true), moved = ['p:B', 'p:A', 'p:C'];
  page.move(moved);
  assert.equal(page.shows(late, firstRevision), false, 'the new order is not sent yet');
  const afterMove = page.send(false);
  assert.deepEqual(afterMove.layoutManifest, moved);
  assert.equal(page.shows(late, firstRevision), false, 'an answer to the order before');
  assert.equal(page.shows(afterMove, firstRevision), false, 'a revision of the order before');
  const atOnce = page.send(true); // another change before the new order is confirmed
  assert.deepEqual(atOnce.layoutManifest, moved);
  assert.equal(page.shows(atOnce, firstRevision), false, 'a revision of the order before');
  assert.equal(page.shows(atOnce, secondRevision), true);
  assert.equal(page.shows(page.send(true), secondRevision), true, 'the new order is confirmed now');
  assert.equal(page.send(false).layoutManifest, undefined, 'and is not sent again with a scroll');

  // Another table, filter or field makes another view: what was confirmed for this one does not count.
  page.stage.serverSideCacheKey = 'another view';
  const another = page.send(true);
  assert.deepEqual([another.layoutManifest, another.layoutRevision], [moved, undefined]);
  assert.equal(page.stage.layoutAcknowledgedManifestRef.current, '__layout_pending__');
  assert.equal(page.shows(another, firstRevision), true);
}

console.log('Pivot layout client contract passed');
