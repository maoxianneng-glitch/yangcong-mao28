type RecordValue = Record<string, unknown>;
const object = (value: unknown): RecordValue =>
  value !== null && typeof value === "object" ? value as RecordValue : {};
const count = (value: unknown): string =>
  typeof value === "number" && Number.isFinite(value) && value >= 0 ? String(value) : "—";

export function confirmationHealth(value: unknown) {
  const filter = object(value);
  if (!filter.policy) return null;
  const inputs = object(filter.inputs);
  const evaluation = object(filter.evaluation);
  const outcomes = object(evaluation.outcomes);
  const legacyCounts = object(object(filter.health).counts);
  const disabled = filter.policy === "LEGACY" || filter.enabled === false;
  const state = disabled ? "disabled" : String(inputs.state || "unavailable");
  const errors = typeof outcomes.error === "number" ? outcomes.error : 0;
  const coverage = `${count(inputs.ready_symbols)}/${count(inputs.symbol_count)}`;
  let label: string;
  let tone: "ok" | "warn" | "bad" | "neutral" = "warn";
  switch (state) {
    case "disabled": label = "过滤关闭"; tone = "neutral"; break;
    case "idle": label = "过滤空池"; tone = "neutral"; break;
    case "ready": label = `过滤就绪 ${coverage}`; tone = "ok"; break;
    case "warming": label = `过滤预热 ${coverage}`; break;
    case "degraded": label = `过滤缺数 ${coverage}`; break;
    case "stopped": label = "过滤行情已停"; tone = "bad"; break;
    case "error": label = "过滤状态异常"; tone = "bad"; break;
    default: label = "过滤状态待更新";
  }
  if (!disabled && errors > 0) {
    label = "过滤计算异常";
    tone = "bad";
  }
  const lastError = object(evaluation.last_error);
  const fallbacks = evaluation.legacy_fallbacks;
  const unknowns = outcomes.unknown ?? legacyCounts.unknown;
  const missingRejected = typeof fallbacks === "number" && typeof unknowns === "number"
    ? Math.max(0, unknowns - fallbacks) : unknowns;
  const detail = [
    `尝试${count(evaluation.attempts)}`,
    `放行${count(outcomes.selected ?? legacyCounts.selected)}`,
    `条件拒绝${count(outcomes.skipped ?? legacyCounts.skipped)}`,
    `缺数拒绝${count(missingRejected)}`,
    ...(typeof fallbacks === "number" ? [`缺数沿用原R45 ${count(fallbacks)}`] : []),
    `计算异常${count(outcomes.error)}`,
    `新鲜报价${count(inputs.fresh_quotes)}/${count(inputs.symbol_count)}`,
    typeof lastError.reason === "string" ? lastError.reason : null,
  ].filter(Boolean).join(" · ");
  return { label, tone, attention: tone === "warn" || tone === "bad", detail };
}
