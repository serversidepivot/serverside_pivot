import { useEffect, useRef } from 'react';

/** @param {string} key @param {any} value @returns {any} */
const withoutFigures = (key, value) => {
    if (typeof value === 'function') return String(value);
    if (Array.isArray(value) && (key === 'data' || key === 'source')) return `${value.length > 0}`;
    if (typeof value === 'number' && (key === 'min' || key === 'max')) return 'number';
    return value;
};

/**
 * True when a chart has to be drawn from nothing: at first, and when more than its figures changed.
 * Otherwise ECharts moves the marks it has. Drawing a chart from nothing plays its entry animation again and
 * puts a 3D view back in its first position, which must not happen each time that live figures arrive.
 * @param {any} option @returns {boolean}
 */
export function useIsNewDrawing(option) {
    const shape = JSON.stringify(option, withoutFigures);
    const drawn = useRef(/** @type {string | null} */ (null));
    useEffect(() => { drawn.current = shape; }, [shape]);
    return drawn.current !== shape;
}
