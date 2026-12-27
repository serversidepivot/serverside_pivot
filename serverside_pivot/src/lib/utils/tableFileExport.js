import { saveAs } from 'file-saver';
import {
    SKIP_COL_IDS,
    defaultHeaderLabel,
    defaultCellValue,
    resolveRows,
    resolveColumns,
    buildMergedHeaderRows,
    escapeCsv,
    getColumnSize,
} from './exportUtils';

// Excel and CSV files of the rows in the browser. Loaded when a user starts such an export.

// XLSX is only needed after a user starts a client-side workbook export. Keep
// it out of the interactive grid bundle: SheetJS is by far the largest export
// dependency and a static import makes every pivot viewer pay that cost.
//
// Normal pivot exports create workbooks from arrays and only need SheetJS's
// writer APIs. Its mini build supplies exactly those APIs. HTML-table import
// remains available through the full build, but pays for the parser only when
// that legacy compatibility path is explicitly called.
/** @type {any} */
let xlsxWriterModulePromise = null;
/** @type {any} */
let xlsxHtmlModulePromise = null;

/** @returns {any} */
function loadXlsxWriter() {
    if (!xlsxWriterModulePromise) {
        xlsxWriterModulePromise = import(/* webpackChunkName: "pivot-xlsx" */ 'xlsx/dist/xlsx.mini.min.js');
    }
    return xlsxWriterModulePromise.then(/** @param {any} [module] @returns {any} */ (module) => module.default || module);
}

/** @returns {any} */
function loadXlsxHtmlParser() {
    if (!xlsxHtmlModulePromise) {
        xlsxHtmlModulePromise = import(/* webpackChunkName: "pivot-xlsx-html" */ 'xlsx');
    }
    return xlsxHtmlModulePromise.then(/** @param {any} [module] @returns {any} */ (module) => module.default || module);
}

// ── SpreadsheetML 2003 (Excel XML) helpers ──────────────────────────────────

/** @param {any} [v] @returns {any} */
function _xmlEsc(v) {
    return String(v == null ? '' : v)
        .replace(/&/g, '&amp;')
        .replace(/</g, '&lt;')
        .replace(/>/g, '&gt;')
        .replace(/"/g, '&quot;')
        .replace(/'/g, '&apos;');
}

/** @param {any} [css] @param {any} [fallback] @returns {any} */
function _normColor(css, fallback) {
    if (!css || typeof css !== 'string') return fallback || null;
    /** @type {any} */
    const s = css.trim();
    if (/^#[0-9a-f]{6}$/i.test(s)) return s.toUpperCase();
    if (/^#[0-9a-f]{3}$/i.test(s)) return ('#' + s.slice(1).split('').map(/** @param {any} [c] @returns {any} */ c => c + c).join('')).toUpperCase();
    if (/^#[0-9a-f]{8}$/i.test(s)) return s.slice(0, 7).toUpperCase();
    /** @type {any} */
    const m = s.match(/^rgba?\s*\(\s*(\d+)\s*,\s*(\d+)\s*,\s*(\d+)/i);
    if (m) return ('#' + [m[1], m[2], m[3]].map(n => (+n).toString(16).padStart(2, '0')).join('')).toUpperCase();
    return fallback || null;
}

/** @param {any} [color] @returns {any} */
function _smlBordersXml(color) {
    return ['Bottom', 'Left', 'Right', 'Top'].map(p =>
        `<Border ss:Position="${p}" ss:LineStyle="Continuous" ss:Weight="1" ss:Color="${color}"/>`
    ).join('');
}

/** @param {any} [id] @param {any} [p1] @returns {any} */
function _smlStyle(id, { bg, fg, bold, hAlign, wrap, numFmt, borderColor } = {}) {
    let s = `<Style ss:ID="${id}">`;
    s += `<Alignment ss:Horizontal="${hAlign || 'General'}" ss:Vertical="Center"${wrap ? ' ss:WrapText="1"' : ''}/>`;
    if (borderColor) s += `<Borders>${_smlBordersXml(borderColor)}</Borders>`;
    s += `<Font ss:FontName="Calibri" ss:Size="11"${bold ? ' ss:Bold="1"' : ''}${fg ? ` ss:Color="${fg}"` : ''}/>`;
    if (bg) s += `<Interior ss:Color="${bg}" ss:Pattern="Solid"/>`;
    if (numFmt) s += `<NumberFormat ss:Format="${_xmlEsc(numFmt)}"/>`;
    return s + '</Style>';
}

/** @param {any} [tc] @returns {any} */
function _buildSmlStyles(tc) {
    /** @type {any} */
    const border = _normColor((tc || {}).border, '#CCCCCC');
    /** @type {any} */
    const hdrBg  = _normColor((tc || {}).headerBg || (tc || {}).headerSubtleBg, '#1E3A5F');
    /** @type {any} */
    const hdrFg  = _normColor((tc || {}).headerText, '#FFFFFF');
    /** @type {any} */
    const totBg  = _normColor((tc || {}).totalBg || (tc || {}).totalBgStrong, '#E8EEF8');
    /** @type {any} */
    const totFg  = _normColor((tc || {}).totalText || (tc || {}).text, '#1A2B3C');
    /** @type {any} */
    const dataBg = _normColor((tc || {}).surfaceBg || (tc || {}).background, '#FFFFFF');
    /** @type {any} */
    const dataFg = _normColor((tc || {}).textSec || (tc || {}).text, '#333333');
    /** @type {any} */
    const hierBg = _normColor((tc || {}).hierarchyBg || (tc || {}).surfaceInset, '#F5F7FA');
    const numFmt = '#,##0.##';
    return [
        '<Style ss:ID="Default"><Alignment ss:Vertical="Center"/><Font ss:FontName="Calibri" ss:Size="11"/></Style>',
        _smlStyle('sHdr',  { bg: hdrBg,  fg: hdrFg,  bold: true, hAlign: 'Center', wrap: true, borderColor: border }),
        _smlStyle('sHdrT', { bg: totBg,  fg: totFg,  bold: true, hAlign: 'Center', wrap: true, borderColor: border }),
        _smlStyle('sDtxt', { bg: dataBg, fg: dataFg, hAlign: 'Left',  borderColor: border }),
        _smlStyle('sDnum', { bg: dataBg, fg: dataFg, hAlign: 'Right', borderColor: border, numFmt }),
        _smlStyle('sDhir', { bg: hierBg, fg: dataFg, hAlign: 'Left',  borderColor: border }),
        _smlStyle('sTtxt', { bg: totBg,  fg: totFg,  bold: true, hAlign: 'Left',  borderColor: border }),
        _smlStyle('sTnum', { bg: totBg,  fg: totFg,  bold: true, hAlign: 'Right', borderColor: border, numFmt }),
    ].join('');
}

/** @param {any} [headerGroups] @param {any} [getHeaderLabel] @param {any} [isHeaderTotalCol] @returns {any} */
function _buildSmlHeaderRows(headerGroups, getHeaderLabel, isHeaderTotalCol) {
    if (!headerGroups || !headerGroups.length) return '';
    return headerGroups.map(/** @param {any} [hg] @returns {any} */ (hg) => {
        let cells = '';
        let colCursor = 1;       // leaf column position (1-based)
        let xmlAutoIdx = 1;      // where SpreadsheetML will auto-place next cell
        hg.headers.forEach(/** @param {any} [h] @returns {any} */ (h) => {
            if (!h.column || SKIP_COL_IDS.has(h.column.id)) return;
            /** @type {any} */
            const span = h.colSpan || 1;
            if (h.isPlaceholder) { colCursor += span; return; }
            /** @type {any} */
            const rowSpan = h.rowSpan || 1;
            /** @type {any} */
            const label = typeof getHeaderLabel === 'function'
                ? getHeaderLabel(h.column, colCursor - 1)
                : defaultHeaderLabel(h.column);
            /** @type {any} */
            const isTotH = typeof isHeaderTotalCol === 'function' ? isHeaderTotalCol(h.column) : false;
            /** @type {any} */
            const sid = isTotH ? 'sHdrT' : 'sHdr';
            let attrs = `ss:StyleID="${sid}"`;
            if (colCursor !== xmlAutoIdx) attrs = `ss:Index="${colCursor}" ` + attrs;
            if (span > 1) attrs += ` ss:MergeAcross="${span - 1}"`;
            if (rowSpan > 1) attrs += ` ss:MergeDown="${rowSpan - 1}"`;
            cells += `<Cell ${attrs}><Data ss:Type="String">${_xmlEsc(label)}</Data></Cell>`;
            colCursor += span;
            xmlAutoIdx = colCursor;
        });
        return `<Row>${cells}</Row>`;
    }).join('');
}

/** @param {any} [rows] @param {any} [exportColumns] @param {any} [getCellValue] @param {any} [getCellRawValue] @param {any} [isHierarchyCol] @param {any} [isTotalRow] @param {any} [isTotalCol] @returns {any} */
function _buildSmlDataRows(rows, exportColumns, getCellValue, getCellRawValue, isHierarchyCol, isTotalRow, isTotalCol) {
    let xml = '';
    rows.forEach(/** @param {any} [rowLike] @param {any} [rowIndex] @returns {any} */ (rowLike, rowIndex) => {
        /** @type {any} */
        const isTotal = typeof isTotalRow === 'function' && isTotalRow(rowLike);
        let cells = '';
        exportColumns.forEach(/** @param {any} [col] @returns {any} */ (col) => {
            /** @type {any} */
            const isHier = typeof isHierarchyCol === 'function' && isHierarchyCol(col);
            /** @type {any} */
            const isTotC = !isHier && typeof isTotalCol === 'function' && isTotalCol(col);
            /** @type {any} */
            const displayVal = typeof getCellValue === 'function'
                ? getCellValue(rowLike, col, rowIndex)
                : defaultCellValue(rowLike, col, rowIndex);
            /** @type {any} */
            const rawVal = typeof getCellRawValue === 'function'
                ? getCellRawValue(rowLike, col, rowIndex)
                : null;
            /** @type {any} */
            const isNum = !isHier && typeof rawVal === 'number' && Number.isFinite(rawVal);
            /** @type {any} */
            let sid;
            if (isHier)                   sid = 'sDhir';
            else if (isTotal || isTotC)   sid = isNum ? 'sTnum' : 'sTtxt';
            else                          sid = isNum ? 'sDnum' : 'sDtxt';
            if (isNum) {
                cells += `<Cell ss:StyleID="${sid}"><Data ss:Type="Number">${rawVal}</Data></Cell>`;
            } else {
                cells += `<Cell ss:StyleID="${sid}"><Data ss:Type="String">${_xmlEsc(String(displayVal == null ? '' : displayVal))}</Data></Cell>`;
            }
        });
        xml += `<Row>${cells}</Row>`;
    });
    return xml;
}

/**
 * Export the pivot table as SpreadsheetML 2003 XML (.xls).
 * Produces a real Excel file with merged headers, typed cells, and cell styles —
 * no format-mismatch warning, numbers sort/sum correctly in Excel.
  @param {any} [p0] @returns {any} */
export function buildSpreadsheetMlExport({
    table = null,
    rows = null,
    columns = null,
    getHeaderLabel = null,
    isHeaderTotalCol = null,
    getCellValue = null,
    getCellRawValue = null,
    isHierarchyCol = null,
    isTotalRow = null,
    isTotalCol = null,
    themeColors = {},
    filename = 'pivot.xls',
    sheetName = 'Pivot',
} = {}) {
    /** @type {any} */
    const exportCols = resolveColumns(table, { columns: Array.isArray(columns) ? columns : undefined });
    /** @type {any} */
    const exportRows = Array.isArray(rows) ? rows : resolveRows(table, null);
    /** @type {any} */
    const headerGroups = table && typeof table.getHeaderGroups === 'function' ? table.getHeaderGroups() : [];

    /** @type {any} */
    const styles = _buildSmlStyles(themeColors);

    /** @type {any} */
    const colDefs = exportCols.map(/** @param {any} [col] @returns {any} */ (col) => {
        /** @type {any} */
        const sz = getColumnSize(col);
        return sz && sz > 0 ? `<Column ss:Width="${Math.round(sz * 0.75)}"/>` : '<Column ss:AutoFitWidth="1" ss:Width="60"/>';
    }).join('');

    /** @type {any} */
    const headerRowsXml = _buildSmlHeaderRows(headerGroups, getHeaderLabel, isHeaderTotalCol);
    /** @type {any} */
    const dataRowsXml   = _buildSmlDataRows(exportRows, exportCols, getCellValue, getCellRawValue, isHierarchyCol, isTotalRow, isTotalCol);

    const hdrCount = headerGroups.length;
    /** @type {any} */
    const freezeXml = hdrCount > 0
        ? `<WorksheetOptions xmlns="urn:schemas-microsoft-com:office:excel"><FreezePanes/><FrozenNoSplit/><SplitHorizontal>${hdrCount}</SplitHorizontal><TopRowBottomPane>${hdrCount}</TopRowBottomPane></WorksheetOptions>`
        : '';

    const xml = `<?xml version="1.0"?>\n<?mso-application progid="Excel.Sheet"?>\n<Workbook xmlns="urn:schemas-microsoft-com:office:spreadsheet" xmlns:ss="urn:schemas-microsoft-com:office:spreadsheet" xmlns:x="urn:schemas-microsoft-com:office:excel"><Styles>${styles}</Styles><Worksheet ss:Name="${_xmlEsc(sheetName)}"><Table ss:DefaultRowHeight="18">${colDefs}${headerRowsXml}${dataRowsXml}</Table>${freezeXml}</Worksheet></Workbook>`;

    /** @type {any} */
    const blob = new Blob([xml], { type: 'application/vnd.ms-excel;charset=utf-8' });
    /** @type {any} */
    const safeName = String(filename || 'pivot.xls');
    saveAs(blob, /\.(xls|xlsx)$/i.test(safeName) ? safeName : safeName + '.xls');

    return { rows: exportRows.length, columns: exportCols.length };
}

/**
 * Export the pivot table as a real Office Open XML workbook (.xlsx).
  @param {any} [p0] @returns {Promise<any>} */
export async function buildXlsxExport({
    table = null,
    rows = null,
    columns = null,
    getHeaderLabel = null,
    getHeaderStack = null,
    getCellValue = null,
    getCellRawValue = null,
    filename = 'pivot.xlsx',
    sheetName = 'Pivot',
    xlsxLargeNumbers = undefined,
} = {}) {
    const [XLSX, {normalizeXlsxLargeNumbers, xlsxCellValue}] = await Promise.all([
        loadXlsxWriter(),
        import(/* webpackChunkName: "pivot-xlsx" */ './xlsxValues'),
    ]);
    const largeNumbers = normalizeXlsxLargeNumbers(xlsxLargeNumbers);
    /** @type {any} */
    const exportCols = resolveColumns(table, { columns: Array.isArray(columns) ? columns : undefined });
    /** @type {any} */
    const exportRows = Array.isArray(rows) ? rows : resolveRows(table, null);
    /** @type {any} */
    const colWidths = exportCols.map(/** @param {any} [column] @param {any} [columnIndex] @returns {any} */ (column, columnIndex) => {
        /** @type {any} */
        const label = typeof getHeaderLabel === 'function'
            ? getHeaderLabel(column, columnIndex)
            : defaultHeaderLabel(column);
        return Math.max(String(label || '').length, 8);
    });
    /** @type {any} */
    const headerRow = exportCols.map(/** @param {any} [column] @param {any} [columnIndex] @returns {any} */ (column, columnIndex) => (
        typeof getHeaderLabel === 'function'
            ? getHeaderLabel(column, columnIndex)
            : defaultHeaderLabel(column)
    ));
    /** @type {any} */
    const mergedHeaders = buildMergedHeaderRows(exportCols, { getHeaderStack, getHeaderLabel });
    /** @type {any} */
    const headerRows = mergedHeaders.rows.length > 0
        ? mergedHeaders.rows.map(/** @param {any} p0 @returns {any} */ ({ cells }) => {
            /** @type {any} */
            const row = Array(exportCols.length).fill('');
            cells.forEach(/** @param {any} [cell] @returns {any} */ cell => { row[cell.startIndex] = cell.label; });
            return row;
        })
        : [headerRow];
    /** @type {any} */
    const dataRows = exportRows.map(/** @param {any} [rowLike] @param {any} [rowIndex] @returns {any} */ (rowLike, rowIndex) => (
        exportCols.map(/** @param {any} [column] @param {any} [columnIndex] @returns {any} */ (column, columnIndex) => {
            /** @type {any} */
            const rawValue = typeof getCellRawValue === 'function'
                ? getCellRawValue(rowLike, column, rowIndex)
                : undefined;
            /** @type {any} */
            const value = rawValue !== undefined
                ? rawValue
                : (typeof getCellValue === 'function'
                    ? getCellValue(rowLike, column, rowIndex)
                    : defaultCellValue(rowLike, column, rowIndex));
            const cell = xlsxCellValue(value, largeNumbers) ?? '';
            const width = String(cell).length;
            if (width > colWidths[columnIndex]) colWidths[columnIndex] = width;
            return cell;
        })
    ));
    /** @type {any} */
    const worksheet = XLSX.utils.aoa_to_sheet([...headerRows, ...dataRows]);
    /** @type {any[]} */
    const merges = [];
    mergedHeaders.rows.forEach(/** @param {any} p0 @param {any} [rowIndex] @returns {any} */ ({ cells }, rowIndex) => {
        cells.forEach(/** @param {any} [cell] @returns {any} */ (cell) => {
            if (cell.colSpan > 1 || cell.rowSpan > 1) {
                merges.push({
                    s: { r: rowIndex, c: cell.startIndex },
                    e: { r: rowIndex + cell.rowSpan - 1, c: cell.endIndex },
                });
            }
        });
    });
    if (merges.length > 0) worksheet['!merges'] = merges;
    worksheet['!cols'] = colWidths.map(/** @param {any} [width] @returns {any} */ width => ({ wch: Math.min(Math.max(width + 2, 8), 60) }));
    /** @type {any} */
    const workbook = XLSX.utils.book_new();
    XLSX.utils.book_append_sheet(workbook, worksheet, sheetName);
    /** @type {any} */
    const bytes = XLSX.write(workbook, { bookType: 'xlsx', type: 'array' });
    /** @type {any} */
    const blob = new Blob([bytes], { type: 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet' });
    /** @type {any} */
    const safeName = String(filename || 'pivot.xlsx');
    /** @type {any} */
    const downloadName = /\.xlsx$/i.test(safeName)
        ? safeName
        : (/\.xls$/i.test(safeName) ? safeName.replace(/\.xls$/i, '.xlsx') : `${safeName}.xlsx`);
    saveAs(blob, downloadName || 'pivot.xlsx');

    return { rows: exportRows.length, columns: exportCols.length };
}

/**
 * Export the pivot table as UTF-8 CSV without loading the XLSX dependency.
  @param {any} [p0] @returns {any} */
export function buildCsvExport({
    table = null,
    rows = null,
    columns = null,
    getHeaderLabel = null,
    getCellValue = null,
    getCellRawValue = null,
    filename = 'pivot.csv',
} = {}) {
    /** @type {any} */
    const exportCols = resolveColumns(table, { columns: Array.isArray(columns) ? columns : undefined });
    /** @type {any} */
    const exportRows = Array.isArray(rows) ? rows : resolveRows(table, null);
    /** @type {any} */
    const headerRow = exportCols.map(/** @param {any} [column] @param {any} [columnIndex] @returns {any} */ (column, columnIndex) => escapeCsv(
        typeof getHeaderLabel === 'function'
            ? getHeaderLabel(column, columnIndex)
            : defaultHeaderLabel(column)
    ));
    /** @type {any} */
    const dataRows = exportRows.map(/** @param {any} [rowLike] @param {any} [rowIndex] @returns {any} */ (rowLike, rowIndex) => exportCols.map(/** @param {any} [column] @param {any} [columnIndex] @returns {any} */ (column, columnIndex) => {
        /** @type {any} */
        const rawValue = typeof getCellRawValue === 'function'
            ? getCellRawValue(rowLike, column, rowIndex)
            : undefined;
        /** @type {any} */
        const value = rawValue !== undefined
            ? rawValue
            : (typeof getCellValue === 'function'
                ? getCellValue(rowLike, column, rowIndex)
                : defaultCellValue(rowLike, column, rowIndex));
        return escapeCsv(value);
    }));
    /** @type {any} */
    const csv = [headerRow, ...dataRows].map(row => row.join(',')).join('\r\n');
    /** @type {any} */
    const blob = new Blob([`\ufeff${csv}`], { type: 'text/csv;charset=utf-8' });
    /** @type {any} */
    const safeName = String(filename || 'pivot.csv');
    saveAs(blob, /\.csv$/i.test(safeName) ? safeName : `${safeName}.csv`);

    return { rows: exportRows.length, columns: exportCols.length };
}

// ── AOA helper (used by legacy paths) ───────────────────────────────────────

/**
 * Build an array-of-arrays (AOA) suitable for simple spreadsheet export from
 * the table's row model and header groups.
  @param {any} [allRows] @param {any} [table] @returns {any} */
export function buildExportAoa(allRows, table) {
    /** @type {any} */
    const headerGroups = table.getHeaderGroups();

    const lastHeaderGroup = headerGroups[headerGroups.length - 1];
    /** @type {any} */
    const leafHeaders = (lastHeaderGroup && lastHeaderGroup.headers != null ? lastHeaderGroup.headers : [])
        .filter(/** @param {any} [h] @returns {any} */ h => !SKIP_COL_IDS.has(h.column.id) && !h.isPlaceholder);

    const leafCount = leafHeaders.length;

    /** @type {any[]} */
    const headerAoaRows = [];
    /** @type {any[]} */
    const allMerges = [];

    headerGroups.forEach(/** @param {any} [hg] @param {any} [rowIdx] @returns {any} */ (hg, rowIdx) => {
        /** @type {any} */
        const aoaRow = new Array(leafCount).fill('');
        let leafPos = 0;
        hg.headers.forEach(/** @param {any} [h] @returns {any} */ h => {
            if (SKIP_COL_IDS.has(h.column.id)) return;
            const span = (h.colSpan != null ? h.colSpan : 1);
            if (!h.isPlaceholder) {
                /** @type {any} */
                const headerText = defaultHeaderLabel(h.column)
                    || (typeof h.column.id === 'string'
                        ? h.column.id.replace(/^group_/, '').replace(/\|\|\|/g, ' > ')
                        : '');
                aoaRow[leafPos] = headerText;
                if (span > 1 && rowIdx < headerGroups.length - 1) {
                    allMerges.push({ s: { r: rowIdx, c: leafPos }, e: { r: rowIdx, c: leafPos + span - 1 } });
                }
            }
            leafPos += span;
        });
        headerAoaRows.push(aoaRow);
    });

    /** @type {any} */
    const colWidths = leafHeaders.map(/** @param {any} [h] @returns {any} */ h => defaultHeaderLabel(h.column).length || (h.column.id != null ? String(h.column.id).length : 0));

    /** @type {any} */
    const dataRows = allRows.map(/** @param {any} [rowLike] @param {any} [index] @returns {any} */ (rowLike, index) => leafHeaders.map(/** @param {any} [h] @param {any} [ci] @returns {any} */ (h, ci) => {
        /** @type {any} */
        const value = defaultCellValue(rowLike, h.column, index);
        const cellLen = String(value).length;
        if (cellLen > colWidths[ci]) colWidths[ci] = cellLen;
        return value;
    }));

    return {
        aoa: [...headerAoaRows, ...dataRows],
        merges: allMerges,
        wsCols: colWidths.map(/** @param {any} [w] @returns {any} */ w => ({ wch: Math.min(Math.max(w + 2, 8), 60) })),
        headerRowCount: headerAoaRows.length,
    };
}

/** @param {any} [payload] @param {any} [filename] @returns {Promise<any>} */
export async function downloadHtmlTableAsExcel(payload, filename = 'pivot.xlsx') {
    const XLSX = await loadXlsxHtmlParser();
    /** @type {any} */
    const html = payload && payload.html ? payload.html : '';
    /** @type {any} */
    const workbook = XLSX.read(html || '<table></table>', { type: 'string' });
    /** @type {any} */
    const bytes = XLSX.write(workbook, { bookType: 'xlsx', type: 'array' });
    /** @type {any} */
    const blob = new Blob([bytes], { type: 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet' });
    /** @type {any} */
    const safeName = String(filename || 'pivot.xlsx');
    saveAs(blob, /\.xlsx$/i.test(safeName) ? safeName : `${safeName.replace(/\.xls$/i, '')}.xlsx`);
}

/**
 * Export the pivot table as a real .xlsx file.
  @param {any} [table] @param {any} [rowCount] @param {any} [rawRowsOverride] @param {any} [options] @returns {Promise<any>} */
export async function exportPivotTable(table, rowCount, rawRowsOverride = null, options = {}) {
    /** @type {any} */
    const allRows = resolveRows(table, rawRowsOverride);
    /** @type {any} */
    const exportCols = resolveColumns(table, options);
    await buildXlsxExport({
        table,
        rows: allRows,
        columns: exportCols,
        getHeaderLabel: options.getHeaderLabel,
        getHeaderStack: options.getHeaderStack,
        getCellValue: options.getCellValue,
        getCellRawValue: options.getCellRawValue,
        filename: options.filename || 'pivot.xlsx',
        xlsxLargeNumbers: options.xlsxLargeNumbers,
    });
    return { rows: allRows.length, columns: exportCols.length, requestedRows: rowCount || allRows.length };
}

/**
 * Export the pivot table as a .csv file.
  @param {any} [table] @param {any} [rowCount] @param {any} [rawRowsOverride] @param {any} [options] @returns {Promise<any>} */
export async function exportPivotTableCsv(table, rowCount, rawRowsOverride = null, options = {}) {
    /** @type {any} */
    const allRows = resolveRows(table, rawRowsOverride);
    /** @type {any} */
    const exportCols = resolveColumns(table, options);
    buildCsvExport({
        table,
        rows: allRows,
        columns: exportCols,
        getHeaderLabel: options.getHeaderLabel,
        getCellValue: options.getCellValue,
        getCellRawValue: options.getCellRawValue,
        filename: options.filename || 'pivot.csv',
    });
    return { rows: allRows.length, columns: exportCols.length, requestedRows: rowCount || allRows.length };
}
