// A row of a report can have its own levels. Its settings are refused only for what is wrong whatever rows come.
const assert = require('assert');
const path = require('path');
const root = path.join(__dirname, '..', 'serverside_pivot');
const { buildSync } = require(path.join(root, 'node_modules', 'esbuild'));
const frontendRequire = require('module').createRequire(path.join(root, 'package.json'));
const out = buildSync({
    entryPoints: [path.join(root, 'src/lib/components/Sidebar/ReportEditor.js')], bundle: true, write: false, format: 'cjs',
    platform: 'node', loader: { '.js': 'jsx', '.css': 'empty' }, external: ['react', 'react-dom'],
});
const mod = { exports: {} };
new Function('module', 'exports', 'require', out.outputFiles[0].text)(mod, mod.exports, frontendRequire);
const { validateReportDefinition } = mod.exports;

const own = (desk, topN) => ({
    label: desk, condition: { op: 'AND', clauses: [{ field: 'desk', operator: 'eq', value: desk }] },
    child: { _id: `own-${desk}`, field: 'trader', topN },
});
const report = (branches, child = {}) => ({
    _id: 'desk', field: 'desk', topN: 3, branches, defaultChild: { _id: 'trader', field: 'trader', topN: 5, ...child },
});
const settings = {
    allFields: ['desk', 'trader', 'region'], valConfigs: [{ field: 'pnl', agg: 'sum' }],
    data: [{ _path: 'FX', desk: 'FX' }, { _path: 'Rates', desk: 'Rates' }],
};
const check = (definition) => validateReportDefinition(definition, settings);

// Two rows with their own number of traders, and the default for the others: the level has one header in all of them.
assert.deepStrictEqual(check(report([own('FX', 2), own('Rates', 10)])).errors, []);

// A row that left the table, because its figures went down, keeps its settings and does not block the others.
const gone = check(report([own('Credit', 2), own('FX', 2)]));
assert.deepStrictEqual(gone.errors, []);
assert.ok(gone.warnings.some((text) => text.includes('Credit') && text.includes('loaded rows')));

// Two levels of the same row need two headers.
for (const same of [report([], { label: ' desk ' }), report([{ ...own('FX', 2), child: { _id: 'x', field: 'region', label: 'Desk' } }])]) {
    assert.match(check(same).errors.join(' '), /Duplicate header "desk"/i);
}
console.log('frontend_report_validation: ok');
