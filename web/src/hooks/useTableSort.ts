import { useState } from "react";

export type SortDir = "asc" | "desc";
export type SortState = { key: string; dir: SortDir } | null;

function isEmpty(v: unknown): boolean {
  if (v == null || v === "") return true;
  if (typeof v === "number" && !Number.isFinite(v)) return true;
  return false;
}

export function compareSortValues(a: unknown, b: unknown): number {
  if (isEmpty(a) && isEmpty(b)) return 0;
  if (isEmpty(a)) return 1;
  if (isEmpty(b)) return -1;
  if (typeof a === "number" && typeof b === "number") return a - b;
  return String(a).localeCompare(String(b), "zh-CN", {
    numeric: true,
    sensitivity: "base",
  });
}

export function sortRows<T>(
  rows: T[],
  sort: SortState,
  getter: (row: T, key: string) => unknown,
): T[] {
  if (!sort) return rows;
  const indexed = rows.map((row, index) => ({ row, index }));
  indexed.sort((x, y) => {
    const cmp = compareSortValues(getter(x.row, sort.key), getter(y.row, sort.key));
    if (cmp !== 0) return sort.dir === "asc" ? cmp : -cmp;
    return x.index - y.index;
  });
  return indexed.map((item) => item.row);
}

/** 没点列名保持原顺序；点同一列在升/降之间切换。 */
export function useTableSort<T>(
  rows: T[],
  getter: (row: T, key: string) => unknown,
): {
  sorted: T[];
  sort: SortState;
  toggle: (key: string) => void;
} {
  const [sort, setSort] = useState<SortState>(null);
  const sorted = sortRows(rows, sort, getter);
  function toggle(key: string) {
    setSort((prev) => {
      if (!prev || prev.key !== key) return { key, dir: "asc" };
      return { key, dir: prev.dir === "asc" ? "desc" : "asc" };
    });
  }
  return { sorted, sort, toggle };
}
