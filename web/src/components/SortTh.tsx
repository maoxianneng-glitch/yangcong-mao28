import type { SortState } from "../hooks/useTableSort";

export function SortTh({
  label,
  sortKey,
  sort,
  onToggle,
  className = "pb-2 pr-3 font-normal",
}: {
  label: string;
  sortKey: string;
  sort: SortState;
  onToggle: (key: string) => void;
  className?: string;
}) {
  const active = sort?.key === sortKey;
  const dir = active ? sort?.dir ?? null : null;
  const arrow = dir === "asc" ? "↑" : dir === "desc" ? "↓" : "↑↓";
  return (
    <th className={className}>
      <button
        type="button"
        onClick={() => onToggle(sortKey)}
        className="inline-flex items-center gap-0.5 text-inherit hover:text-slate-300"
        title={active ? (dir === "asc" ? "升序 · 再点降序" : "降序 · 再点升序") : "点击排序"}
      >
        {label}
        <span
          className={`font-mono text-[9px] leading-none ${active ? "text-slate-300" : "text-slate-600"}`}
          aria-hidden
        >
          {arrow}
        </span>
      </button>
    </th>
  );
}
