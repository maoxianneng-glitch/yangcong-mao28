import { useState } from "react";
import { NavLink, Navigate, Route, Routes, useSearchParams } from "react-router-dom";
import { RuntimeHealthBar } from "./components/RuntimeHealthBar";
import { AnalysisPage, RedirectResearch } from "./pages/AnalysisPage";
import { MicroPage } from "./pages/MicroPage";
import { HyperliquidPage } from "./pages/HyperliquidPage";
import { TraderResearchPage } from "./pages/TraderResearchPage";
import { OverviewPage } from "./pages/OverviewPage";
import { ManualHoldPage } from "./pages/ManualHoldPage";
import { RadarPage } from "./pages/RadarPage";
import { TradesPage } from "./pages/TradesPage";
import { WallLedgerPage } from "./pages/WallLedgerPage";

const links = [
  { to: "/overview", label: "作战总览" },
  { to: "/manual-hold", label: "手动持仓" },
  { to: "/radar", label: "雷达扫描" },
  { to: "/trades", label: "交易复盘" },
  { to: "/micro", label: "真钱微观" },
  { to: "/analysis", label: "分析" },
  { to: "/walls", label: "挂单墙" },
  { to: "/hyperliquid", label: "交易员观察" },
];

export function App() {
  const [open, setOpen] = useState(false);

  const nav = (
    <nav className="flex-1 space-y-0.5 p-2">
      {links.map((l) => (
        <NavLink
          key={l.to}
          to={l.to}
          onClick={() => setOpen(false)}
          className={({ isActive }) =>
            `block rounded-md px-2 py-1.5 text-[13px] transition ${
              isActive
                ? "bg-accent/10 text-accent"
                : "text-slate-400 hover:bg-surface-border/40 hover:text-slate-200"
            }`
          }
        >
          {l.label}
        </NavLink>
      ))}
    </nav>
  );

  return (
    <div className="min-h-screen lg:pl-36">
      <aside className="fixed inset-y-0 left-0 z-30 hidden w-36 flex-col border-r border-surface-border bg-[#080d15] lg:flex">
        <div className="flex h-11 items-center gap-1.5 border-b border-surface-border px-2.5">
          <div className="grid h-6 w-6 shrink-0 place-items-center rounded-md bg-accent/15 text-[10px] text-accent">洋</div>
          <span className="truncate text-sm font-bold text-slate-100">洋葱狙击</span>
          <span className="shrink-0 text-[9px] text-slate-600">只读</span>
        </div>
        {nav}
        <div className="border-t border-surface-border px-2.5 py-1.5 text-[10px] leading-tight text-slate-600">
          绿=正常
        </div>
      </aside>

      <header className="sticky top-0 z-40 border-b border-surface-border bg-[#080d15]/95 backdrop-blur lg:hidden">
        <div className="flex h-12 items-center justify-between px-4">
          <button
            type="button"
            className="rounded-md border border-surface-border px-2 py-1 text-xs text-slate-300"
            onClick={() => setOpen((v) => !v)}
          >
            {open ? "关闭" : "菜单"}
          </button>
          <div className="text-xs font-semibold tracking-wide text-slate-200">洋葱驾驶舱</div>
          <div className="w-10" />
        </div>
        {open ? (
          <div className="border-t border-surface-border bg-[#080d15]">{nav}</div>
        ) : null}
      </header>

      <main className="mx-auto max-w-[1680px] px-3 py-3 sm:px-4">
        <div className="mb-3 overflow-x-auto">
          <RuntimeHealthBar />
        </div>
        <Routes>
          <Route path="/" element={<Navigate to="/overview" replace />} />
          <Route path="/overview" element={<OverviewPage />} />
          <Route path="/manual-hold" element={<ManualHoldPage />} />
          <Route path="/radar" element={<RadarPage />} />
          <Route path="/risk" element={<Navigate to="/radar" replace />} />
          <Route path="/trades" element={<TradesPage />} />
          <Route path="/micro" element={<MicroPage />} />
          <Route path="/analysis" element={<AnalysisOrWallsRedirect />} />
          <Route path="/walls" element={<WallLedgerPage />} />
          <Route path="/hyperliquid" element={<TraderResearchPage />} />
          <Route path="/hyperliquid/details" element={<HyperliquidPage />} />
          <Route path="/research" element={<RedirectResearch />} />
          <Route path="/strategy-lab" element={<RedirectResearch />} />
          <Route path="/shadow" element={<Navigate to="/analysis" replace />} />
          <Route path="*" element={<Navigate to="/overview" replace />} />
        </Routes>
      </main>
    </div>
  );
}

function AnalysisOrWallsRedirect() {
  const [sp] = useSearchParams();
  if (sp.get("view") !== "walls") return <AnalysisPage />;
  const next = new URLSearchParams();
  const sym = sp.get("sym") || sp.get("wall_sym");
  const hours = sp.get("hours") || sp.get("wall_hours");
  if (sym) next.set("sym", sym);
  if (hours) next.set("hours", hours);
  const q = next.toString();
  return <Navigate to={q ? `/walls?${q}` : "/walls"} replace />;
}
