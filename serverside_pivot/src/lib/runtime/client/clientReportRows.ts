/**
 * The rows of a report (REQ-RPT) in the browser, by the rules of the server's `runtime/report_rows.py`: a walk through
 * the levels of its definition, each one over the records of the group above it.
 */
import { reportConditionHolds, reportTextMeans, type ReportCondition } from '../../hooks/normalization/reports';
import { gridPathKey } from '../rowIdentity';
import {
    applyWindowFunctions, buildGroupTreeLevel, columnOfWholeRow, columnsOf, compareByRules, computeAggregatedRecord,
    dropRowTotals, getMeasureSuffix, grandTotalRowOf, inShares, shareColumns, siblingWindow, tenorsOfTexts,
    type ClientVisibleTree,
} from './clientResponsePostProcessor';
import { normalizeSorting } from './clientSqlPlanner';
import type { ClientExecutedDataset, LogicalPivotPlan } from './types';

type Row = { [key: string]: unknown };

/** A level of the definition, as `normalizeReportDefValue` gives it. */
interface ReportLevel {
    field: string;
    label: string;
    topN: number | null;
    sortBy: string | null;
    sortDir: 'asc' | 'desc';
    sortAbs?: boolean;
    filters?: ReportCondition;
    format?: { showSubtotal?: boolean; labelPrefix?: string; labelSuffix?: string };
    branches?: Array<{ label: string; condition: ReportCondition; child: ReportLevel | null }>;
    childrenByValue?: { [member: string]: ReportLevel };
    defaultChild?: ReportLevel;
}

/** The groups that lead to a row, the row itself included. */
interface Place {
    fields: string[];
    members: unknown[];
}

const textOf = (member: unknown) => (member === null || member === undefined ? '' : String(member));

export function buildReportRows(plan: LogicalPivotPlan, executed: ClientExecutedDataset): ClientVisibleTree {
    const { colCombinations, filteredRows } = executed;
    const { naturalSort } = plan.sortOptions;
    const root = plan.reportDef?.root as ReportLevel;
    const marked = new Set((plan.expandedAll ? plan.collapsedPaths : plan.expandedPaths).map((path) => path.join('|||')));
    const formulaErrors: Record<string, string> = {};
    // Orders and conditions go by the figures of the whole row, whether it shows them or not.
    const whole = { ...plan, showRowTotals: true };
    const figuresOf = (records: Row[]) => computeAggregatedRecord(records, whole, colCombinations, formulaErrors);
    const totals = figuresOf(filteredRows);
    const figureIds = new Set(Object.keys(totals));
    const shares = shareColumns(plan, colCombinations);
    const placings = plan.valConfigs.filter(siblingWindow).flatMap((vc) => columnsOf(vc, plan, colCombinations));

    /** What a definition calls a measure is the figure of the whole row. */
    const columnOf = (name: string) => {
        const measure = plan.valConfigs.find((vc) => getMeasureSuffix(vc) === name)
            ?? plan.valConfigs.find((vc) => (vc.agg === 'formula' ? vc.field : `${vc.field}_${vc.agg}`) === name);
        return measure ? columnOfWholeRow(measure, plan) : name;
    };

    /** The order of a level: its own, else what the view says of its field and of the figures. */
    const orderOf = ({ field, sortBy, sortDir, sortAbs }: ReportLevel) => tenorsOfTexts(sortBy
        ? normalizeSorting([{
            id: sortBy === '__field__' ? field : columnOf(sortBy), desc: sortDir !== 'asc', ...(sortAbs ? { absoluteSort: true } : {}),
        }], plan.sortOptions)
        : plan.sorting.filter(({ id }) => id === field || figureIds.has(id)), filteredRows);

    const rowOf = (level: ReportLevel, { fields, members }: Place, figures: Row): Row => {
        const texts = members.map(textOf);
        return {
            ...figures,
            ...Object.fromEntries(fields.map((field, i) => [field, members[i]])),
            _id: texts[texts.length - 1],
            _path: texts.join('|||'),
            _pathFields: fields,
            _pivotPath: members,
            _levelField: level.field,
            _levelLabel: level.label || level.field,
            depth: fields.length - 1,
            _has_children: false,
            _is_expanded: false,
        };
    };

    const rows: Row[] = [];
    const show = (level: ReportLevel, row: Row, more: Row) => {
        Object.assign(row, more);
        const { labelPrefix = '', labelSuffix = '' } = level.format || {};
        row._reportFormat = level.format || {};
        row._reportDisplayLabel = `${labelPrefix}${textOf(row._label ?? row._id)}${labelSuffix}`;
        rows.push(row);
    };

    const walk = (level: ReportLevel, above: Place, records: Row[]) => {
        const { field, topN } = level;
        const fields = [...above.fields, field];
        const recordsOf = new Map<Row, Row[]>();
        for (const group of buildGroupTreeLevel(records, [field], 0, [])) {
            const members = [...above.members, group.rows[0][field] ?? null];
            recordsOf.set(rowOf(level, { fields, members }, figuresOf(group.rows)), group.rows);
        }
        const toOrder = new Map([...recordsOf.keys()].map((row) => [row, inShares(row, shares, totals, true)]));
        const rules = [...orderOf(level), { id: field, desc: false }];
        const groups = [...recordsOf.keys()]
            .sort((a, b) => compareByRules(toOrder.get(a)!, toOrder.get(b)!, rules, naturalSort));
        applyWindowFunctions(groups, null, totals, whole, colCombinations); // among all of them, whatever is shown

        const holds = (condition: ReportCondition | undefined, row: Row) => (
            reportConditionHolds(condition, (name) => row[fields.includes(name) ? name : columnOf(name)]));
        const shown = new Set(groups.filter((row) => holds(level.filters, row)).slice(0, topN ?? undefined));
        for (const row of shown) {
            const members = row._pivotPath as unknown[];
            const branch = level.branches?.find(({ condition }) => holds(condition, row));
            const byValue = level.branches ? undefined : Object.entries(level.childrenByValue || {})
                .find(([text]) => reportTextMeans(text, members[members.length - 1]))?.[1];
            const child = [branch?.child, byValue, level.defaultChild].find((node) => node?.field);
            const id = gridPathKey(members.map((member) => (member === null ? null : String(member))));
            const isOpen = Boolean(child) && marked.has(id) !== plan.expandedAll;
            show(level, row, {
                _has_children: Boolean(child),
                _is_expanded: isOpen,
                ...(branch?.label ? { _label: branch.label } : {}),
                ...(topN ? { _levelTopN: topN, ...(groups.length > topN ? { _groupTotalCount: groups.length } : {}) } : {}),
            });
            if (child && isOpen) walk(child, { fields, members }, recordsOf.get(row)!);
        }
        const left = groups.filter((row) => !shown.has(row));
        if (left.length > 0 && level.format?.showSubtotal !== false) {
            // The measures over the records of the groups that are left out. A rank is that of a group: it has none.
            const figures = inShares(figuresOf(left.flatMap((row) => recordsOf.get(row)!)), shares, totals);
            placings.forEach((id) => { figures[id] = null; });
            const place = { fields, members: [...above.members, '__other__'] };
            show(level, rowOf(level, place, figures), {
                [field]: 'Other', _id: 'Other', _label: 'Other', _isOther: true, _otherCount: left.length,
            });
        }
    };
    walk(root, { fields: [], members: [] }, filteredRows);

    const grandTotalRow = plan.includeGrandTotal ? grandTotalRowOf(totals, root.field) : null;
    applyWindowFunctions([], grandTotalRow, totals, whole, colCombinations);
    if (!plan.showRowTotals) dropRowTotals(grandTotalRow ? [...rows, grandTotalRow] : rows, plan);
    return { rows, grandTotalRow, formulaErrors };
}
