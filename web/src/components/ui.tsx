import { useEffect, type ReactNode } from "react";

export function Card({
  title,
  subtitle,
  children,
  dense,
  className,
}: {
  title?: ReactNode;
  subtitle?: ReactNode;
  children: ReactNode;
  dense?: boolean;
  className?: string;
}) {
  return (
    <div
      className={[
        dense
          ? "rounded-lg border border-surface-border bg-surface-card/70 p-2.5"
          : "rounded-xl border border-surface-border bg-surface-card/70 p-3.5",
        className,
      ].filter(Boolean).join(" ")}
    >
      {title ? (
        <div className={`flex flex-wrap items-baseline gap-x-2 gap-y-0.5 ${dense ? "mb-1.5" : "mb-2.5"}`}>
          <h2 className={`shrink-0 font-semibold tracking-wide text-slate-200 ${dense ? "text-xs" : "text-[13px]"}`}>
            {title}
          </h2>
          {subtitle ? (
            <div className={`min-w-0 text-slate-500 ${dense ? "text-[10px] leading-snug" : "text-xs"}`}>
              {subtitle}
            </div>
          ) : null}
        </div>
      ) : null}
      {children}
    </div>
  );
}

export function Modal({
  open,
  title,
  subtitle,
  onClose,
  children,
  wide,
}: {
  open: boolean;
  title: string;
  subtitle?: string;
  onClose: () => void;
  children: ReactNode;
  wide?: boolean;
}) {
  useEffect(() => {
    if (!open) return;
    const onKey = (event: KeyboardEvent) => {
      if (event.key === "Escape") onClose();
    };
    const prev = document.body.style.overflow;
    document.body.style.overflow = "hidden";
    window.addEventListener("keydown", onKey);
    return () => {
      document.body.style.overflow = prev;
      window.removeEventListener("keydown", onKey);
    };
  }, [open, onClose]);

  if (!open) return null;

  return (
    <div className="fixed inset-0 z-[80] flex items-end justify-center sm:items-center">
      <button
        type="button"
        aria-label="关闭弹层"
        className="absolute inset-0 bg-black/65 backdrop-blur-[2px]"
        onClick={onClose}
      />
      <div
        role="dialog"
        aria-modal="true"
        className={`relative z-[81] flex max-h-[92vh] w-full flex-col overflow-hidden rounded-t-2xl border border-surface-border bg-[#0b1220] shadow-2xl sm:rounded-2xl ${
          wide ? "sm:max-w-5xl" : "sm:max-w-3xl"
        } mx-0 sm:mx-4`}
      >
        <div className="flex items-center justify-between gap-3 border-b border-surface-border px-4 py-3 sm:px-5">
          <div className="flex min-w-0 flex-wrap items-baseline gap-x-2 gap-y-0.5">
            <h2 className="shrink-0 text-sm font-semibold tracking-wide text-slate-100">{title}</h2>
            {subtitle ? <p className="min-w-0 text-xs text-slate-500">{subtitle}</p> : null}
          </div>
          <button
            type="button"
            onClick={onClose}
            className="shrink-0 rounded-lg border border-surface-border px-2.5 py-1 text-xs text-slate-400 hover:text-slate-200"
          >
            关闭
          </button>
        </div>
        <div className="overflow-y-auto px-4 py-4 sm:px-5 sm:py-5">{children}</div>
      </div>
    </div>
  );
}

export function Metric({
  label,
  value,
  tone,
  dense,
}: {
  label: string;
  value: string | number;
  tone?: string;
  dense?: boolean;
}) {
  return (
    <div
      className={
        dense
          ? "flex items-baseline justify-between gap-2 rounded-lg border border-surface-border bg-surface-card px-2 py-1"
          : "flex items-baseline justify-between gap-2 rounded-lg border border-surface-border bg-surface-card px-2.5 py-1.5"
      }
    >
      <div className={`shrink-0 text-slate-500 ${dense ? "text-[10px]" : "text-[11px]"}`}>{label}</div>
      <div
        className={`min-w-0 truncate font-semibold tabular-nums ${
          dense ? "text-sm" : "text-base"
        } ${tone ?? "text-slate-100"}`}
      >
        {value}
      </div>
    </div>
  );
}

type Tone = "ok" | "warn" | "bad" | "muted" | "accent";
const toneClass: Record<Tone, string> = {
  ok: "bg-status-ok/15 text-status-ok",
  warn: "bg-status-warn/15 text-status-warn",
  bad: "bg-status-bad/15 text-status-bad",
  muted: "bg-slate-600/20 text-slate-400",
  accent: "bg-accent/15 text-accent",
};

export function Badge({ tone = "muted", children }: { tone?: Tone; children: ReactNode }) {
  return (
    <span className={`inline-block rounded-md px-2 py-0.5 text-xs font-medium ${toneClass[tone]}`}>
      {children}
    </span>
  );
}

export function Loading() {
  return <div className="py-16 text-center text-sm text-slate-500">加载中…</div>;
}

export function ErrorBox({ message }: { message: string }) {
  return (
    <div className="rounded-xl border border-status-bad/30 bg-status-bad/[0.07] px-4 py-3 text-sm text-status-bad">
      {message}
    </div>
  );
}

export function Disclosure({ title, children, onOpenChange }: {
  title: string;
  children: ReactNode;
  onOpenChange?: (open: boolean) => void;
}) {
  return (
    <details className="rounded-lg border border-surface-border bg-surface-card/40"
      onToggle={onOpenChange ? (event) => onOpenChange(event.currentTarget.open) : undefined}>
      <summary className="cursor-pointer px-3 py-2 text-xs font-medium text-slate-300 hover:text-accent">
        {title}
      </summary>
      <div className="border-t border-surface-border/60 p-3">{children}</div>
    </details>
  );
}

export function PageTabs<T extends string>({
  tabs,
  active,
  onChange,
  dense,
  inline,
}: {
  tabs: { id: T; label: string; hint?: string }[];
  active: T;
  onChange: (id: T) => void;
  dense?: boolean;
  inline?: boolean;
}) {
  return (
    <div className={`flex flex-wrap ${inline ? "gap-1" : `border-b border-surface-border ${dense ? "gap-1 pb-0.5" : "gap-2 pb-1"}`}`}>
      {tabs.map((t) => (
        <button
          key={t.id}
          type="button"
          aria-pressed={active === t.id}
          onClick={() => onChange(t.id)}
          className={`font-medium transition ${
            inline
              ? `rounded-md px-2.5 py-1 text-xs ${
                  active === t.id
                    ? "bg-accent/15 text-accent"
                    : "text-slate-500 hover:bg-surface-border/40 hover:text-slate-200"
                }`
              : dense
              ? `rounded-t px-2.5 py-1.5 text-xs ${
                  active === t.id
                    ? "border border-b-0 border-surface-border bg-surface-card/80 text-accent"
                    : "text-slate-500 hover:text-slate-300"
                }`
              : `rounded-t-lg px-4 py-2.5 text-sm ${
                  active === t.id
                    ? "border border-b-0 border-surface-border bg-surface-card/80 text-accent"
                    : "text-slate-500 hover:text-slate-300"
                }`
          }`}
        >
          {t.label}
          {t.hint ? (
            <span className={`ml-1 font-normal text-slate-600 ${dense ? "text-[9px]" : "text-[10px]"}`}>
              {t.hint}
            </span>
          ) : null}
        </button>
      ))}
    </div>
  );
}

export function StatCell({
  label,
  value,
  tone,
}: {
  label: string;
  value: string | number;
  tone?: string;
}) {
  return (
    <div className="flex min-w-0 items-baseline justify-between gap-2 rounded-md border border-surface-border/60 bg-black/10 px-2 py-1">
      <div className="shrink-0 text-[10px] text-slate-500">{label}</div>
      <div className={`min-w-0 truncate text-right font-mono text-xs font-semibold tabular-nums ${tone ?? "text-slate-200"}`}>
        {value}
      </div>
    </div>
  );
}
