import { useMemo } from 'react';
import { canonicalRowKey } from '../../runtime/rowIdentity';
import type { useRowVirtualization } from './useRowVirtualization';
import type { ResolvedRowOptions } from './options';

/** The rows of the blocks that the screen touches, as the server delivered them. */
export interface ScreenRows {
    /** The place of the first of them in the table. */
    readonly startRow: number;
    /** Their canonical keys in order; "" for a row without one. */
    readonly rowKeys: readonly string[];
    /** Every row of these blocks is there, and none of them is being read again. */
    readonly complete: boolean;
    /** The requests that brought them, by number. */
    readonly versions: readonly number[];
}

/** Which rows are on the screen, for a view that has to know them. Null until there is an answer. */
export function useScreenRows(
    options: ResolvedRowOptions,
    virtualization: ReturnType<typeof useRowVirtualization>,
): ScreenRows | null {
    const { serverSide, rowCount, blockSize, stateEpoch, dataVersion } = options;
    const { getBlock, virtualRows, blockStructureVersion } = virtualization;
    const seen = virtualRows.length > 0;
    const first = seen ? Math.floor(virtualRows[0].index / blockSize) : 0;
    const last = seen ? Math.floor(virtualRows[virtualRows.length - 1].index / blockSize) : -1;
    const answered = Number(dataVersion) || 0;
    const empty = Number(rowCount) === 0;
    return useMemo(() => {
        if (!serverSide || !answered || !(seen || empty)) return null;
        const rowKeys: string[] = [];
        const versions = new Set<number>();
        let complete = true;
        for (let index = first; index <= last; index += 1) {
            const block = getBlock(index, stateEpoch);
            complete = complete && block?.status === 'loaded';
            block?.rows?.forEach((row) => { if (row) rowKeys.push(canonicalRowKey(row)); });
            block?.answers?.forEach((version) => versions.add(version));
        }
        if (!seen) versions.add(answered);
        return { startRow: first * blockSize, rowKeys, complete, versions: Array.from(versions) };
    }, [serverSide, answered, seen, empty, first, last, blockSize, stateEpoch, getBlock, blockStructureVersion]);
}
