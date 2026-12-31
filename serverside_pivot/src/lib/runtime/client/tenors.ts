/**
 * The order of tenors (REQ-SORT-005) in the browser's engines: which columns have it, and the key of a member.
 * The server's own are `named_as_tenors` (transport/request_mapper.py) and `days_of_tenor` (core/physical/union_all.py).
 */

/** Asked for by the request, or suggested by the name of the column. A suggested one is for a text column only. */
export type TenorOrder = 'asked' | 'suggested';

const TENOR_WORDS = new Set(['tenor', 'maturity', 'term']);
const WORDS_OF_VALUES = new Set(['date', 'dates', 'day', 'days', 'month', 'months', 'year', 'years']);

/**
 * Whether a column's name says that it holds tenors: one of its words is tenor, maturity or term, and none says that
 * it holds dates or numbers. `swap_tenor` and `Maturity` do; `terminal`, `maturity_date` and `term_years` do not.
 */
export function namedAsTenors(name: string): boolean {
    const words = name.replace(/([a-z0-9])([A-Z])/g, '$1 $2').toLowerCase().match(/[a-z]+/g) ?? [];
    return words.some((word) => TENOR_WORDS.has(word)) && !words.some((word) => WORDS_OF_VALUES.has(word));
}

export function tenorOrder(column: string, semantic: unknown, sortType: unknown): TenorOrder | undefined {
    if (semantic) return String(semantic).trim().toLowerCase() === 'tenor' ? 'asked' : undefined;
    if (['tenor', 'curve_pillar_tenor'].includes(String(sortType ?? '').trim().toLowerCase())) return 'asked';
    return namedAsTenors(column) ? 'suggested' : undefined;
}

const DAYS = new Map([['d', 1], ['w', 7], ['m', 30.4375], ['y', 365.25]]);
const MONTHS = ['jan', 'feb', 'mar', 'apr', 'may', 'jun', 'jul', 'aug', 'sep', 'oct', 'nov', 'dec'];
const TENOR = /^[\t\n\f\r ]*([0-9]+(?:\.[0-9]+)?)[\t\n\f\r ]*([A-Za-z])[\t\n\f\r ]*$/;
const ISO_DATE = /^[\t\n\f\r ]*([0-9]{4})-([0-9]{2})-([0-9]{2})[\t\n\f\r ]*$/;
const MONTH_AND_YEAR = /^[\t\n\f\r ]*([A-Za-z]+)[\t\n\f\r ]+([0-9]{4})[\t\n\f\r ]*$/;

/** The days of a tenor (6M), else those of a date (2030-01-31) or of a month (Jan 2030) since 1970. Null: it is none. */
export function tenorDays(member: unknown): number | null {
    const text = String(member);
    const tenor = TENOR.exec(text);
    const unit = tenor && DAYS.get(tenor[2].toLowerCase());
    if (tenor && unit) return Number(tenor[1]) * unit;
    const sinceTheEpoch = (year: string, month: number, day: number) => (
        (Number(year) - 1970) * 365.25 + month * 30.4375 + day);
    const date = ISO_DATE.exec(text);
    if (date) return sinceTheEpoch(date[1], Number(date[2]) - 1, Number(date[3]));
    const named = MONTH_AND_YEAR.exec(text);
    const month = named ? MONTHS.indexOf(named[1].toLowerCase().slice(0, 3)) : -1;
    return named && month >= 0 ? sinceTheEpoch(named[2], month, 0) : null;
}
