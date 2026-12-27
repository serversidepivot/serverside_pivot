/** @type {any} */
export const SKIP_COL_IDS = new Set(['__row_number__']);

/** @type {any} */
const UNITLESS_CSS_PROPS = new Set([
    'fontWeight',
    'lineHeight',
    'opacity',
    'zIndex',
]);

/** @type {any} */
const DEFAULT_HEADER_STYLE = Object.freeze({
    fontWeight: 700,
    textAlign: 'center',
    verticalAlign: 'middle',
    whiteSpace: 'nowrap',
});

/** @type {any} */
const DEFAULT_CELL_STYLE = Object.freeze({
    verticalAlign: 'middle',
    whiteSpace: 'nowrap',
});

/** @type {Record<string, any>} */
const htmlEscapeMap = {
    '&': '&amp;',
    '<': '&lt;',
    '>': '&gt;',
    '"': '&quot;',
    "'": '&#39;',
};

/** @param {any} [name] @returns {any} */
const cssPropertyName = (name) => String(name || '').replace(/[A-Z]/g, (match) => `-${match.toLowerCase()}`);

/** @param {any} [value] @returns {any} */
export function escapeHtml(value) {
    return String(value === undefined || value === null ? '' : value).replace(/[&<>"']/g, (match) => htmlEscapeMap[match]);
}

/** @param {any} [value] @returns {any} */
export function escapeTsv(value) {
    /** @type {any} */
    const text = String(value === undefined || value === null ? '' : value);
    return /["\t\r\n]/.test(text) ? `"${text.replace(/"/g, '""')}"` : text;
}

/** @param {any} [value] @returns {any} */
export function escapeCsv(value) {
    /** @type {any} */
    const text = String(value === undefined || value === null ? '' : value);
    return /[",\r\n]/.test(text) ? `"${text.replace(/"/g, '""')}"` : text;
}

/** @param {any} [prop] @param {any} [value] @returns {any} */
function cssValue(prop, value) {
    if (value === undefined || value === null || value === false || value === '') return null;
    if (typeof value === 'number' && Number.isFinite(value) && !UNITLESS_CSS_PROPS.has(prop)) {
        return `${value}px`;
    }
    return String(value);
}

/** @param {any} [style] @returns {any} */
export function styleObjectToCss(style) {
    if (!style || typeof style !== 'object') return '';
    return Object.entries(style)
        .map(([prop, rawValue]) => {
            /** @type {any} */
            const value = cssValue(prop, rawValue);
            return value === null ? null : `${cssPropertyName(prop)}:${value}`;
        })
        .filter(Boolean)
        .join(';');
}

/** @param {any} [column] @returns {any} */
export function getColumnSize(column) {
    if (!column) return null;
    if (typeof column.getSize === 'function') {
        /** @type {any} */
        const size = Number(column.getSize());
        if (Number.isFinite(size) && size > 0) return Math.round(size);
    }
    /** @type {any} */
    const size = Number(column.size || (column.columnDef && column.columnDef.size));
    return Number.isFinite(size) && size > 0 ? Math.round(size) : null;
}

/** @param {any} [column] @returns {any} */
export function defaultHeaderLabel(column) {
    if (!column) return '';
    /** @type {any} */
    const columnDef = column.columnDef || {};
    if (typeof columnDef.header === 'string' && columnDef.header.trim()) return columnDef.header;
    if (columnDef.headerVal !== undefined && columnDef.headerVal !== null) return String(columnDef.headerVal);
    return column.id !== undefined && column.id !== null ? String(column.id) : '';
}

/**
 * Convert the visible leaf columns' header ancestry into a compact grid that
 * spreadsheet writers can turn into merged cells. Keeping this derived from
 * the leaf order means it works with virtual columns as well as ordinary
 * TanStack header groups.
  @param {any} [columns] @param {any} [p1] @returns {any} */
export function buildMergedHeaderRows(columns = [], { getHeaderStack = null, getHeaderLabel = null } = {}) {
    /** @type {any} */
    const leaves = (Array.isArray(columns) ? columns : []).filter(Boolean);
    if (leaves.length === 0) return { rows: [], depth: 0 };
    /** @type {any} */
    const labelFor = typeof getHeaderLabel === 'function' ? getHeaderLabel : defaultHeaderLabel;
    /** @type {any} */
    const stacks = leaves.map(/** @param {any} [column] @returns {any} */ (column) => {
        /** @type {any} */
        const rawStack = typeof getHeaderStack === 'function' ? getHeaderStack(column) : null;
        /** @type {any} */
        const stack = (Array.isArray(rawStack) ? rawStack : [])
            .map(value => String(value === undefined || value === null ? '' : value).trim())
            .filter(Boolean);
        return stack.length > 0 ? stack : [String(labelFor(column) || column.id || '')];
    });
    /** @type {any} */
    const depth = Math.max(...stacks.map(/** @param {any} [stack] @returns {any} */ stack => stack.length), 1);
    /** @type {any} */
    const rows = Array.from({ length: depth }, () => ({ cells: [] }));

    for (let level = 0; level < depth; level += 1) {
        let start = 0;
        while (start < leaves.length) {
            const stack = stacks[start];
            if (level >= stack.length) {
                start += 1;
                continue;
            }
            /** @type {any} */
            const prefix = stack.slice(0, level + 1).join('\u0000');
            /** @type {any} */
            let end = start + 1;
            while (end < leaves.length) {
                const candidate = stacks[end];
                if (level >= candidate.length || candidate.slice(0, level + 1).join('\u0000') !== prefix) break;
                end += 1;
            }
            /** @type {any} */
            const columnIds = leaves.slice(start, end).map(/** @param {any} [column] @param {any} [index] @returns {any} */ (column, index) => (
                column && column.id !== undefined && column.id !== null ? String(column.id) : String(start + index)
            ));
            /** @type {any} */
            const rowSpan = level === stack.length - 1 ? depth - level : 1;
            rows[level].cells.push({
                label: stack[level],
                columnIds,
                colSpan: end - start,
                rowSpan,
                startIndex: start,
                endIndex: end - 1,
                styleColumnId: columnIds[0],
            });
            start = end;
        }
    }
    return { rows, depth };
}

/** @param {any} [rowLike] @param {any} [column] @param {any} [rowIndex] @returns {any} */
export function defaultCellValue(rowLike, column, rowIndex) {
    if (!column) return '';
    /** @type {any} */
    const rowData = rowLike && rowLike.original !== undefined ? rowLike.original : rowLike;
    if (column.id === 'hierarchy') {
        /** @type {any} */
        const depth = rowData && rowData.depth != null ? rowData.depth : (rowLike && rowLike.depth != null ? rowLike.depth : 0);
        /** @type {any} */
        const label = rowData && rowData._isTotal
            ? (rowData._id != null ? rowData._id : 'Total')
            : (rowData && rowData._id != null ? rowData._id : '');
        return `${'  '.repeat(Math.max(0, Number(depth) || 0))}${label}`;
    }
    if (rowLike && typeof rowLike.getValue === 'function') {
        /** @type {any} */
        const value = rowLike.getValue(column.id);
        return value === undefined || value === null ? '' : value;
    }
    /** @type {any} */
    const columnDef = column.columnDef || {};
    if (typeof columnDef.accessorFn === 'function') {
        /** @type {any} */
        const value = columnDef.accessorFn(rowData, rowIndex);
        return value === undefined || value === null ? '' : value;
    }
    if (columnDef.accessorKey && rowData) {
        const value = rowData[columnDef.accessorKey];
        return value === undefined || value === null ? '' : value;
    }
    if (rowData && column.id && Object.prototype.hasOwnProperty.call(rowData, column.id)) {
        const value = rowData[column.id];
        return value === undefined || value === null ? '' : value;
    }
    return '';
}

/** @param {any} [table] @param {any} [rawRowsOverride] @returns {any} */
export function resolveRows(table, rawRowsOverride) {
    if (Array.isArray(rawRowsOverride)) return rawRowsOverride;
    if (table && typeof table.getRowModel === 'function') {
        /** @type {any} */
        const rowModel = table.getRowModel();
        return Array.isArray(rowModel && rowModel.rows) ? rowModel.rows : [];
    }
    return [];
}

/** @param {any} [table] @param {any} [options] @returns {any} */
export function resolveColumns(table, options) {
    if (Array.isArray(options.columns)) return options.columns;
    if (table && typeof table.getVisibleLeafColumns === 'function') {
        return table.getVisibleLeafColumns().filter(/** @param {any} [column] @returns {any} */ (column) => column && !SKIP_COL_IDS.has(column.id));
    }
    return [];
}

/** @param {any} [p0] @returns {any} */
export function buildStyledHtmlTableExport({
    table = null,
    rows = null,
    columns = null,
    includeHeaders = true,
    getHeaderLabel = null,
    getHeaderStack = null,
    getHeaderStyle = null,
    getCellValue = null,
    getCellStyle = null,
    tableStyle = null,
    bodyStyle = null,
} = {}) {
    /** @type {any} */
    const exportColumns = Array.isArray(columns)
        ? columns
        : resolveColumns(table, {});
    /** @type {any} */
    const exportRows = Array.isArray(rows)
        ? rows
        : resolveRows(table, null);

    /** @type {Record<string, any>} */
    const baseTableStyle = {
        borderCollapse: 'collapse',
        borderSpacing: 0,
        fontFamily: 'Inter, Arial, sans-serif',
        fontSize: '12px',
        ...bodyStyle,
        ...tableStyle,
    };
    /** @type {any} */
    const tableCss = styleObjectToCss(baseTableStyle);

    /** @type {any[]} */
    const textLines = [];
    /** @type {any[]} */
    const htmlRows = [];

    if (includeHeaders) {
        // TSV text header is always flat (leaf columns)
        /** @type {any} */
        const textHeader = exportColumns.map(/** @param {any} [column] @param {any} [columnIndex] @returns {any} */ (column, columnIndex) => {
            /** @type {any} */
            const label = typeof getHeaderLabel === 'function' ? getHeaderLabel(column, columnIndex) : defaultHeaderLabel(column);
            return escapeTsv(label);
        });
        textLines.push(textHeader.join('\t'));

        // HTML header: multi-level when table has multiple header groups
        /** @type {any} */
        const headerGroups = table && typeof table.getHeaderGroups === 'function' ? table.getHeaderGroups() : [];
        if (typeof getHeaderStack === 'function') {
            /** @type {any} */
            const merged = buildMergedHeaderRows(exportColumns, { getHeaderStack, getHeaderLabel });
            merged.rows.forEach(/** @param {any} p0 @returns {any} */ ({ cells }) => {
                /** @type {any} */
                const rowCells = cells.map(/** @param {any} [cell] @returns {any} */ (cell) => {
                    const column = exportColumns[cell.startIndex];
                    /** @type {any} */
                    const width = cell.colSpan === 1 ? getColumnSize(column) : null;
                    /** @type {Record<string, any>} */
                    const style = {
                        ...DEFAULT_HEADER_STYLE,
                        width: width ? `${width}px` : undefined,
                        minWidth: width ? `${width}px` : undefined,
                        ...(typeof getHeaderStyle === 'function' ? getHeaderStyle(column, cell.startIndex) : null),
                    };
                    let attrs = `style="${escapeHtml(styleObjectToCss(style))}"`;
                    if (cell.colSpan > 1) attrs += ` colspan="${cell.colSpan}"`;
                    if (cell.rowSpan > 1) attrs += ` rowspan="${cell.rowSpan}"`;
                    return `<th ${attrs}>${escapeHtml(cell.label)}</th>`;
                }).join('');
                htmlRows.push(`<tr>${rowCells}</tr>`);
            });
        } else if (headerGroups.length > 1) {
            headerGroups.forEach(/** @param {any} [hg] @returns {any} */ (hg) => {
                let rowCells = '';
                hg.headers.forEach(/** @param {any} [h] @returns {any} */ (h) => {
                    if (!h.column || SKIP_COL_IDS.has(h.column.id)) return;
                    if (h.isPlaceholder) return; // covered by parent rowspan
                    /** @type {any} */
                    const span = h.colSpan || 1;
                    /** @type {any} */
                    const rowSpan = h.rowSpan || 1;
                    /** @type {any} */
                    const label = typeof getHeaderLabel === 'function' ? getHeaderLabel(h.column, 0) : defaultHeaderLabel(h.column);
                    /** @type {any} */
                    const width = getColumnSize(h.column);
                    /** @type {Record<string, any>} */
                    const style = {
                        ...DEFAULT_HEADER_STYLE,
                        width: width ? `${width}px` : undefined,
                        minWidth: width ? `${width}px` : undefined,
                        ...(typeof getHeaderStyle === 'function' ? getHeaderStyle(h.column, 0) : null),
                    };
                    let attrs = `style="${escapeHtml(styleObjectToCss(style))}"`;
                    if (span > 1) attrs += ` colspan="${span}"`;
                    if (rowSpan > 1) attrs += ` rowspan="${rowSpan}"`;
                    rowCells += `<th ${attrs}>${escapeHtml(label)}</th>`;
                });
                htmlRows.push(`<tr>${rowCells}</tr>`);
            });
        } else {
            // Single-level: flat header row
            /** @type {any} */
            const htmlHeaderCells = exportColumns.map(/** @param {any} [column] @param {any} [columnIndex] @returns {any} */ (column, columnIndex) => {
                /** @type {any} */
                const label = typeof getHeaderLabel === 'function' ? getHeaderLabel(column, columnIndex) : defaultHeaderLabel(column);
                /** @type {any} */
                const width = getColumnSize(column);
                /** @type {Record<string, any>} */
                const style = {
                    ...DEFAULT_HEADER_STYLE,
                    width: width ? `${width}px` : undefined,
                    minWidth: width ? `${width}px` : undefined,
                    ...(typeof getHeaderStyle === 'function' ? getHeaderStyle(column, columnIndex) : null),
                };
                return `<th style="${escapeHtml(styleObjectToCss(style))}">${escapeHtml(label)}</th>`;
            });
            htmlRows.push(`<tr>${htmlHeaderCells.join('')}</tr>`);
        }
    }

    exportRows.forEach(/** @param {any} [rowLike] @param {any} [rowIndex] @returns {any} */ (rowLike, rowIndex) => {
        /** @type {any[]} */
        const textRow = [];
        /** @type {any} */
        const htmlCells = exportColumns.map(/** @param {any} [column] @param {any} [columnIndex] @returns {any} */ (column, columnIndex) => {
            /** @type {any} */
            const value = typeof getCellValue === 'function'
                ? getCellValue(rowLike, column, rowIndex, columnIndex)
                : defaultCellValue(rowLike, column, rowIndex);
            textRow.push(escapeTsv(value));
            /** @type {any} */
            const width = getColumnSize(column);
            /** @type {Record<string, any>} */
            const style = {
                ...DEFAULT_CELL_STYLE,
                width: width ? `${width}px` : undefined,
                minWidth: width ? `${width}px` : undefined,
                ...(typeof getCellStyle === 'function' ? getCellStyle(rowLike, column, value, rowIndex, columnIndex) : null),
            };
            return `<td style="${escapeHtml(styleObjectToCss(style))}">${escapeHtml(value)}</td>`;
        });
        textLines.push(textRow.join('\t'));
        htmlRows.push(`<tr>${htmlCells.join('')}</tr>`);
    });

    /** @type {any} */
    const html = [
        '<!DOCTYPE html>',
        '<html>',
        '<head>',
        '<meta charset="utf-8" />',
        '<style>table.pivot-export-table{border-collapse:collapse;border-spacing:0}table.pivot-export-table th,table.pivot-export-table td{mso-number-format:"\\@";}</style>',
        '</head>',
        '<body>',
        `<table class="pivot-export-table" style="${escapeHtml(tableCss)}">`,
        htmlRows.join(''),
        '</table>',
        '</body>',
        '</html>',
    ].join('');

    return {
        html,
        text: textLines.join('\n'),
        rowCount: exportRows.length,
        columnCount: exportColumns.length,
    };
}

/** @param {any} [html] @returns {any} */
export function htmlTableToTsv(html) {
    if (!html || typeof DOMParser === 'undefined') return '';
    // HTML parsing normalizes raw CR/CRLF to LF, but character references
    // retain CR. Protect text without changing tag/attribute whitespace.
    /** @type {any} */
    const source = String(html).replace(/<!--[\s\S]*?-->|<(?:"[^"]*"|'[^']*'|[^'">])*>|[^<]+/g, (part) => (
        part.startsWith('<') ? part : part.replace(/\r/g, '&#13;')
    ));
    /** @type {any} */
    const doc = new DOMParser().parseFromString(source, 'text/html');
    /** @type {any} */
    const table = doc.querySelector('table');
    if (!table) return doc.body ? doc.body.textContent || '' : '';
    return Array.from(table.querySelectorAll('tr')).map((row) => (
        Array.from(row.querySelectorAll('th,td')).map((cell) => escapeTsv(cell.textContent || '')).join('\t')
    )).join('\n');
}

/** @param {any} [payload] @returns {any} */
export function writeClipboardPayload(payload) {
    /** @type {any} */
    const text = payload && payload.text !== undefined && payload.text !== null ? String(payload.text) : '';
    /** @type {any} */
    const html = payload && payload.html !== undefined && payload.html !== null ? String(payload.html) : '';
    try {
        if (
            html
            && navigator.clipboard
            && typeof navigator.clipboard.write === 'function'
            && typeof ClipboardItem !== 'undefined'
            && typeof Blob !== 'undefined'
        ) {
            /** @type {any} */
            const item = new ClipboardItem({
                'text/html': new Blob([html], { type: 'text/html' }),
                'text/plain': new Blob([text], { type: 'text/plain' }),
            });
            return navigator.clipboard.write([item]);
        }
        if (navigator.clipboard && typeof navigator.clipboard.writeText === 'function') {
            return navigator.clipboard.writeText(text);
        }
        if (typeof document !== 'undefined' && document.body && typeof document.execCommand === 'function') {
            /** @type {any} */
            const textarea = document.createElement('textarea');
            textarea.value = text;
            textarea.setAttribute('readonly', '');
            textarea.style.position = 'fixed';
            textarea.style.top = '-1000px';
            textarea.style.opacity = '0';
            document.body.appendChild(textarea);
            textarea.focus();
            textarea.select();
            /** @type {any} */
            const copied = document.execCommand('copy');
            document.body.removeChild(textarea);
            if (copied) {
                return Promise.resolve();
            }
        }
    } catch (error) {
        return Promise.reject(error);
    }
    return Promise.reject(new Error('Clipboard API is unavailable.'));
}
