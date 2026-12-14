import { Navigate, useSearchParams } from "react-router-dom";
import { ResearchObservePanel } from "../components/researchObserve";

function analysisTarget(sp: URLSearchParams): string {
  const next = new URLSearchParams(sp);
  next.delete("mode");
  next.delete("tab");
  const q = next.toString();
  return q ? `/analysis?${q}` : "/analysis";
}

export function RedirectResearch() {
  const [sp] = useSearchParams();
  return <Navigate to={analysisTarget(sp)} replace />;
}

export function AnalysisPage() {
  return (
    <div className="space-y-3">
      <h1 className="text-lg font-semibold text-slate-100">策略分析</h1>
      <ResearchObservePanel />
    </div>
  );
}
