import { binanceFuturesChartUrl, symbolBase } from "../lib/format";

export function BinanceChartLink({
  symbol,
  label,
}: {
  symbol?: string | null;
  label?: string | null;
}) {
  const text = (label && String(label).trim()) || symbolBase(symbol) || "—";
  const href = binanceFuturesChartUrl(symbol);
  if (!href) return <span>{text}</span>;
  return (
    <a
      href={href}
      target="_blank"
      rel="noopener noreferrer"
      title="打开币安 U 本位合约走势图"
      onClick={(event) => event.stopPropagation()}
      className="text-sky-300 underline decoration-sky-500/40 underline-offset-2 hover:text-sky-200"
    >
      {text}
    </a>
  );
}
