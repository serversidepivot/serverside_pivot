import { flexRender } from '@tanstack/react-table';
import type { InteropValue } from '../interop';

export const HEADER_FORMATTING_RESERVED_KEYS = new Set([
    'default', 'defaultStyle', 'all', '*', 'columns', 'byColumn', 'columnStyles', 'rules', 'headerRules',
]);

/**
 * Render a cell or header template of a column definition.
 *
 * Every live tick and selection rebuilds the column definitions. Rendered as a component, a new template
 * function would replace the elements it drew, and a click on a button that is replaced between press and
 * release does nothing. Templates use no hooks, so they are called.
 */
export const renderColumnTemplate = (template: InteropValue, context: InteropValue) => (
    typeof template === 'function' ? template(context) : flexRender(template, context)
);

export const resolveHeaderRowSpan = (header: InteropValue) => {
    if (!header) return 1;
    if (Number.isFinite(header.rowSpan) && header.rowSpan > 1) return header.rowSpan;
    if (!header.isPlaceholder) return 1;
    let span = 1;
    let current = header;
    while (
        current
        && current.isPlaceholder
        && Array.isArray(current.subHeaders)
        && current.subHeaders.length === 1
    ) {
        span += 1;
        current = current.subHeaders[0];
    }
    return span;
};
