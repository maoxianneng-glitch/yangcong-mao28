import type { RuntimeVersions } from "../types";

/** API/UI 用的配置版本键（legacy → __legacy__）。 */
export function configHashSelectValue(hash: string): string {
  return hash === "legacy" ? "__legacy__" : hash;
}

export function runtimeConfigHash(
  runtime: RuntimeVersions | undefined,
  strategy: string,
): string {
  const raw = runtime?.by_strategy?.[strategy];
  return raw ? configHashSelectValue(raw) : "";
}

export function runtimeCodeVersion(runtime: RuntimeVersions | undefined): string {
  const raw = runtime?.code_version || "";
  return raw === "legacy" ? "__legacy__" : raw;
}

export function runtimeConfigHashSchema(
  runtime: RuntimeVersions | undefined,
): string {
  return runtime?.schema || "";
}

export function configHashSchemaOptions(
  rows: { key: string; count: number }[] | undefined,
  runtime: RuntimeVersions | undefined,
): string[][] {
  const current = runtimeConfigHashSchema(runtime);
  const seen = new Set<string>();
  const options: string[][] = [["", "全部口径"]];
  if (current) {
    options.push([current, `当前口径 · ${current}`]);
    seen.add(current);
  }
  for (const row of rows ?? []) {
    if (seen.has(row.key)) continue;
    seen.add(row.key);
    const label =
      row.key === "legacy_full_cfg"
        ? "旧全量口径"
        : row.key === "unversioned"
          ? "未版本化"
          : row.key;
    options.push([row.key, `${label} · n=${row.count}`]);
  }
  return options;
}

export function configVersionOptions(
  rows: { key: string; count: number }[] | undefined,
  runtime: RuntimeVersions | undefined,
  strategy: string,
): string[][] {
  const current = runtimeConfigHash(runtime, strategy);
  const seen = new Set<string>();
  const options: string[][] = [["", "全部配置"]];
  if (current) {
    options.push([current, `当前运行 · ${current.replace(/^__/, "")}`]);
    seen.add(current);
  }
  for (const row of rows ?? []) {
    const value = configHashSelectValue(row.key);
    if (seen.has(value)) continue;
    seen.add(value);
    const tag = current && value !== current ? "旧口径 · " : "";
    options.push([value, `${tag}${row.key} · n=${row.count}`]);
  }
  return options;
}

export function codeVersionOptions(
  rows: { key: string; count: number }[] | undefined,
  runtime: RuntimeVersions | undefined,
): string[][] {
  const current = runtimeCodeVersion(runtime);
  const seen = new Set<string>();
  const options: string[][] = [["", "全部代码"]];
  if (current) {
    options.push([current, `当前运行 · ${current.replace(/^__/, "")}`]);
    seen.add(current);
  }
  for (const row of rows ?? []) {
    const value = row.key === "legacy" ? "__legacy__" : row.key;
    if (seen.has(value)) continue;
    seen.add(value);
    const tag = current && value !== current ? "旧口径 · " : "";
    options.push([value, `${tag}${row.key} · n=${row.count}`]);
  }
  return options;
}

/** 当前筛选是否锁在「当前运行」交易口径（且非全部）。 */
export function isLockedToRuntimeVersion(
  configHash: string,
  codeVersion: string,
  runtime: RuntimeVersions | undefined,
  strategy: string,
): boolean {
  if (!configHash && !codeVersion) return false;
  const curCfg = runtimeConfigHash(runtime, strategy);
  const curCode = runtimeCodeVersion(runtime);
  if (configHash && curCfg && configHash === curCfg) {
    if (!codeVersion || codeVersion === curCode) return true;
  }
  if (codeVersion && curCode && codeVersion === curCode) {
    if (!configHash || configHash === curCfg) return true;
  }
  return false;
}

export function runtimeEmptyHint(
  configHash: string,
  codeVersion: string,
  runtime: RuntimeVersions | undefined,
  strategy: string,
  sampleCount: number,
): string | null {
  if (sampleCount > 0) return null;
  if (!isLockedToRuntimeVersion(configHash, codeVersion, runtime, strategy)) {
    return null;
  }
  return (
    "当前运行交易口径下还没有样本（新口径写入后才会出现）。" +
    "请改选「旧口径」历史短码或「全部配置/全部代码」查看已有数据；勿把空表当成采集故障。"
  );
}
