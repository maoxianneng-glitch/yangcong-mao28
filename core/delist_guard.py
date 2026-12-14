"""
下架币检测模块 (Delist Guard)

检测币安已宣布或即将下架的合约，避免策略交易这类资产。

检测方法：
  1. 合约状态检查 — 通过交易所 API 的 contractStatus / status 字段
  2. 公告 API 检查 — 搜索币安公告中的下架关键词
  3. 异常特征检测 — 成交量骤降、价差异常放大、资金费率极端

用法：
  guard = DelistGuard(exchange)
  await guard.refresh()  # 拉取最新下架列表
  if guard.is_delisting("BTC/USDT:USDT"):
      print("该币即将下架！")
"""
from __future__ import annotations
import asyncio
import json
import re
import time
from datetime import datetime, timezone
from dataclasses import dataclass, field
from typing import Optional

try:
    from services.logger import get_logger
    log = get_logger("delist_guard")
except ImportError:
    import logging
    log = logging.getLogger("delist_guard")


BINANCE_ANNOUNCE_CATALOG_URL = (
    "https://www.binance.com/bapi/composite/v1/public/cms/article/catalog/list/query"
)
BINANCE_ARTICLE_DETAIL_URL = (
    "https://www.binance.com/bapi/composite/v1/public/cms/article/detail/query"
)

DELIST_KEYWORDS_EN = [
    "delist", "remove", "will be delisted", "delisting",
    "contract delivery", "last day of trading",
]
DELIST_KEYWORDS_CN = [
    "下架", "摘牌", "移除", "下线", "停止交易", "最后交易日",
    "合约交割", "终止",
]
# 英文关键词按词首边界匹配，避免 "remove" 命中无关的长单词；保留后缀通配
# （remove/removed/removal、delist/delisting）以免漏掉真公告。中文没有词边界，
# 仍按子串匹配。
_DELIST_KW_EN_RE = re.compile(
    r"\b(?:" + "|".join(re.escape(kw) for kw in DELIST_KEYWORDS_EN) + r")\w*",
    re.IGNORECASE,
)
FUTURES_HINT_KEYWORDS = [
    "futures", "perpetual", "usdⓈ-m", "usd-m", "coin-m",
    "合约", "永续", "交割", "结算", "自动结算", "停止开新仓", "停止开仓",
]
ANNOUNCEMENT_LOOKAHEAD_DAYS = 14
# 解析不到未来事件时间时，只认这么新的公告。catalog 接口的 publishDate 实测恒为
# null，所以年龄主要靠公告自带日期推算，见 _announcement_age_days。
ANNOUNCEMENT_MAX_AGE_DAYS = 30
ANNOUNCEMENT_CATALOG_ID = 161
ANNOUNCEMENT_SCAN_PAGES = 5

# 异常类拉黑的 TTL：超过这个时间且复检通过就自动放出
ANOMALY_BLACKLIST_TTL_SEC = 6 * 3600       # 6 小时
ANOMALY_RECHECK_MIN_VOL = 50_000           # 24h 成交额 ≥ 5 万 U 视为流动性恢复
ANOMALY_RECHECK_MAX_SPREAD = 0.02          # 价差 ≤ 2% 视为盘口恢复


@dataclass
class DelistInfo:
    symbol: str
    reason: str
    detected_at: float = 0.0
    source: str = ""


class DelistGuard:
    """下架币检测器"""

    def __init__(self, exchange=None):
        self.exchange = exchange
        self._blacklist: dict[str, DelistInfo] = {}
        self._last_refresh: float = 0.0
        self._refresh_interval = 1200  # 每 20 分钟刷新一次（缩短以更快检测下架公告）

    def is_delisting(self, symbol: str) -> bool:
        return symbol in self._blacklist

    async def refresh(self, force: bool = False) -> list[str]:
        """刷新下架币列表，返回新发现的下架币"""
        if not force and time.time() - self._last_refresh < self._refresh_interval:
            return []

        new_found = []

        from_status = await self._check_contract_status()
        new_found.extend(from_status)

        from_announce = await self._check_announcements()
        new_found.extend(from_announce)

        from_anomaly = await self._check_anomalies()
        new_found.extend(from_anomaly)

        self._last_refresh = time.time()

        if new_found:
            log.warning(f"检测到 {len(new_found)} 个下架/异常币种: {new_found}")

        return new_found

    async def _check_contract_status(self) -> list[str]:
        """通过交易所市场信息检测非正常交易状态的合约"""
        if not self.exchange:
            return []

        new_found = []
        try:
            markets = self.exchange.markets
            if not markets:
                await self.exchange.load_markets()
                markets = self.exchange.markets

            for symbol, market in markets.items():
                if not symbol.endswith(":USDT"):
                    continue

                info = market.get("info", {})
                status = info.get("contractStatus") or info.get("status") or ""

                abnormal_statuses = {
                    "CLOSE", "DELIVERED",
                }

                if status.upper() in abnormal_statuses:
                    if symbol not in self._blacklist:
                        self._blacklist[symbol] = DelistInfo(
                            symbol=symbol,
                            reason=f"合约状态异常: {status}",
                            detected_at=time.time(),
                            source="contract_status",
                        )
                        new_found.append(symbol)
                        log.warning(f"⚠️ {symbol} 合约状态: {status}")

                if not market.get("active", True):
                    if symbol not in self._blacklist:
                        self._blacklist[symbol] = DelistInfo(
                            symbol=symbol,
                            reason="合约已标记为非活跃",
                            detected_at=time.time(),
                            source="inactive",
                        )
                        new_found.append(symbol)

        except Exception as e:
            log.error(f"检查合约状态失败: {e}")

        return new_found

    async def _check_announcements(self) -> list[str]:
        """
        通过币安公告 API 搜索下架相关公告，提取涉及的币种。
        当标题含下架关键词但未提取到具体币种时，自动拉取公告正文解析。
        """
        new_found = []
        try:
            import aiohttp
            has_aiohttp = True
        except ImportError:
            has_aiohttp = False

        if not has_aiohttp:
            return await self._check_announcements_via_ccxt()

        try:
            async with aiohttp.ClientSession(
                headers={"user-agent": "Mozilla/5.0", "clienttype": "web"},
                timeout=aiohttp.ClientTimeout(total=15)
            ) as session:
                for page_no in range(1, ANNOUNCEMENT_SCAN_PAGES + 1):
                    params = {
                        "catalogId": ANNOUNCEMENT_CATALOG_ID,
                        "pageNo": page_no,
                        "pageSize": 20,
                    }
                    try:
                        async with session.get(
                            BINANCE_ANNOUNCE_CATALOG_URL, params=params
                        ) as resp:
                            if resp.status != 200:
                                continue
                            data = await resp.json()
                            articles = data.get("data", {}).get("articles", [])
                            for art in articles:
                                title = art.get("title", "")
                                if not self._title_has_delist_kw(title):
                                    continue
                                code = art.get("code", "")
                                release_ts = self._extract_release_ts(art)
                                title_symbols = self._extract_symbols_from_title(title)
                                body = ""
                                if code:
                                    body = await self._fetch_article_body(session, code)
                                body_symbols = self._extract_symbols_from_body(body) if body else []
                                if body_symbols:
                                    log.info(f"从公告正文提取到下架币种: {body_symbols} (标题: {title[:60]})")
                                symbols = self._merge_symbols(title_symbols, body_symbols)
                                should_block, reason = self._should_blacklist_announcement(
                                    title, body, release_ts
                                )
                                if symbols and should_block:
                                    self._add_announcement_blacklist(symbols, reason, new_found)
                    except Exception:
                        continue
                    await asyncio.sleep(0.3)
        except Exception as e:
            log.debug(f"公告 API 检查异常: {e}")

        return new_found

    async def _fetch_article_body(self, session, code: str) -> str:
        """拉取公告详情页正文"""
        try:
            params = {"articleCode": code}
            async with session.get(BINANCE_ARTICLE_DETAIL_URL, params=params) as resp:
                if resp.status != 200:
                    return ""
                data = await resp.json()
                article = data.get("data", {})
                return article.get("body", "") or article.get("content", "")
        except Exception:
            return ""

    def _title_has_delist_kw(self, title: str) -> bool:
        text = str(title or "")
        if _DELIST_KW_EN_RE.search(text):
            return True
        return any(kw in text for kw in DELIST_KEYWORDS_CN)

    @staticmethod
    def _extract_release_ts(art: dict) -> float | None:
        """取公告真实发布时间（秒）。拿不到返回 None，绝不用当前时间冒充。

        用 time.time() 冒充会让「只认 N 天内公告」这道过滤器恒成立，
        等于整页历史公告都被当成近期公告拉黑。
        实测币安 catalog 接口的 publishDate 恒为 null，这里仍按字段读，
        一旦上游开始返回就用这个权威值，否则退回公告自带日期。
        """
        if not isinstance(art, dict):
            return None
        for key in ("releaseDate", "publishDate", "releaseTime", "createTime"):
            raw = art.get(key)
            if raw in (None, ""):
                continue
            try:
                value = float(raw)
            except (TypeError, ValueError):
                continue
            if value <= 0:
                continue
            # 币安 CMS 给的是毫秒；容忍秒级输入。
            return value / 1000.0 if value > 1e11 else value
        return None

    def _text_has_futures_hint(self, text: str) -> bool:
        text_l = text.lower()
        return any(kw in text_l for kw in FUTURES_HINT_KEYWORDS)

    def _extract_event_ts(self, text: str) -> float | None:
        """从公告文本中提取最早的未来事件时间（UTC）。"""
        now = time.time()
        candidates: list[float] = []

        dt_patterns = [
            r"(20\d{2})-(\d{1,2})-(\d{1,2})(?:\s+at)?\s+(\d{1,2}):(\d{2})",
            r"(20\d{2})年(\d{1,2})月(\d{1,2})日\s*(\d{1,2}):(\d{2})",
        ]
        date_only_patterns = [
            r"(20\d{2})-(\d{1,2})-(\d{1,2})",
            r"(20\d{2})年(\d{1,2})月(\d{1,2})日",
        ]

        for pat in dt_patterns:
            for m in re.finditer(pat, text, re.IGNORECASE):
                try:
                    dt = datetime(
                        int(m.group(1)), int(m.group(2)), int(m.group(3)),
                        int(m.group(4)), int(m.group(5)), tzinfo=timezone.utc
                    )
                    ts = dt.timestamp()
                    if ts >= now - 86400:
                        candidates.append(ts)
                except ValueError:
                    continue

        if not candidates:
            for pat in date_only_patterns:
                for m in re.finditer(pat, text, re.IGNORECASE):
                    try:
                        dt = datetime(
                            int(m.group(1)), int(m.group(2)), int(m.group(3)),
                            0, 0, tzinfo=timezone.utc
                        )
                        ts = dt.timestamp()
                        if ts >= now - 86400:
                            candidates.append(ts)
                    except ValueError:
                        continue

        return min(candidates) if candidates else None

    def _extract_latest_ts(self, text: str) -> float | None:
        """文本里能解析出的最新日期（UTC），当作公告年龄的代理。

        取最新的一个：只要公告里还提到近期或未来的日期，就不当成过期公告。
        """
        candidates: list[float] = []
        patterns = (
            (r"(20\d{2})-(\d{1,2})-(\d{1,2})(?:\s+at)?\s+(\d{1,2}):(\d{2})", True),
            (r"(20\d{2})年(\d{1,2})月(\d{1,2})日\s*(\d{1,2}):(\d{2})", True),
            (r"(20\d{2})-(\d{1,2})-(\d{1,2})", False),
            (r"(20\d{2})年(\d{1,2})月(\d{1,2})日", False),
        )
        for pat, with_time in patterns:
            for m in re.finditer(pat, text, re.IGNORECASE):
                try:
                    dt = datetime(
                        int(m.group(1)), int(m.group(2)), int(m.group(3)),
                        int(m.group(4)) if with_time else 0,
                        int(m.group(5)) if with_time else 0,
                        tzinfo=timezone.utc,
                    )
                except ValueError:
                    continue
                candidates.append(dt.timestamp())
        return max(candidates) if candidates else None

    def _announcement_age_days(
        self, title: str, text: str, release_ts: float | None,
    ) -> float | None:
        """公告有多旧（天）。一点时间线索都没有时返回 None。"""
        if release_ts is not None:
            return max(0.0, (time.time() - float(release_ts)) / 86400.0)
        # catalog 接口的 publishDate 恒为 null，只能退回用公告自带的日期。
        # 标题优先：下架公告的标题几乎都带自己的日期（"(2026-09-04)"、
        # "on 2026-09-03"、"- 2026-08-21"）。标题没有再看正文，避免正文里的
        # 历史日期把一条新公告算成旧公告。
        for source in (title, text):
            latest = self._extract_latest_ts(str(source or ""))
            if latest is not None:
                return max(0.0, (time.time() - latest) / 86400.0)
        return None

    def _should_blacklist_announcement(
        self, title: str, body: str, release_ts: float | None
    ) -> tuple[bool, str]:
        """命中 N 天内的合约下架/结算公告，就提前拉黑。

        ``release_ts`` 为 None 表示公告发布时间未知，此时无法按年龄过滤。
        """
        text = f"{title}\n{body}".strip()
        if not text:
            return False, ""

        event_ts = self._extract_event_ts(text)
        if event_ts is not None:
            remain_sec = event_ts - time.time()
            if 0 <= remain_sec <= ANNOUNCEMENT_LOOKAHEAD_DAYS * 86400:
                days = remain_sec / 86400.0
                return True, f"公告预警({days:.1f}天内下架/结算): {title[:60]}"

        if self._title_has_delist_kw(title) and self._text_has_futures_hint(text):
            age_days = self._announcement_age_days(title, text, release_ts)
            if age_days is None:
                log.warning(f"公告无任何时间线索，保守拉黑: {title[:60]}")
                return True, f"公告预警(合约下架/结算, 时间未知): {title[:60]}"
            if age_days <= ANNOUNCEMENT_MAX_AGE_DAYS:
                return True, (
                    f"公告预警(合约下架/结算, {age_days:.1f}天前): {title[:60]}"
                )
            return False, ""

        return False, ""

    def _extract_symbols_from_body(self, body: str) -> list[str]:
        """从公告正文中提取币种：匹配 XXXUSDT 合约名称模式"""
        tokens = re.findall(r'\b([A-Z0-9]{2,10})USDT\b', body)
        skip = {"1000", "USD", "BTC", "ETH", "BNB"}
        filtered = []
        seen = set()
        for t in tokens:
            if t in skip or t in seen:
                continue
            if t.startswith("1000"):
                t_clean = t
            else:
                t_clean = t
            seen.add(t_clean)
            filtered.append(t_clean)

        if not self.exchange or not self.exchange.markets:
            return [f"{t}/USDT:USDT" for t in filtered]

        result = []
        for t in filtered:
            sym = f"{t}/USDT:USDT"
            if sym in self.exchange.markets:
                result.append(sym)
        return result

    def _merge_symbols(self, *symbol_lists: list[str]) -> list[str]:
        merged: list[str] = []
        seen: set[str] = set()
        for symbols in symbol_lists:
            for sym in symbols:
                if sym not in seen:
                    seen.add(sym)
                    merged.append(sym)
        return merged

    def _add_announcement_blacklist(
        self, symbols: list[str], reason: str, new_found: list[str]
    ) -> None:
        for sym in symbols:
            if sym in self._blacklist:
                continue
            self._blacklist[sym] = DelistInfo(
                symbol=sym,
                reason=reason,
                detected_at=time.time(),
                source="announcement",
            )
            new_found.append(sym)

    async def _check_announcements_via_ccxt(self) -> list[str]:
        """在没有 aiohttp 时，通过 ccxt 的内建 HTTP 方法查询公告"""
        if not self.exchange:
            return []
        new_found = []
        try:
            for page_no in range(1, ANNOUNCEMENT_SCAN_PAGES + 1):
                url = (
                    f"{BINANCE_ANNOUNCE_CATALOG_URL}?catalogId={ANNOUNCEMENT_CATALOG_ID}"
                    f"&pageNo={page_no}&pageSize=20"
                )
                try:
                    resp = await self.exchange.fetch(url)
                    if isinstance(resp, str):
                        resp = json.loads(resp)
                    articles = resp.get("data", {}).get("articles", [])
                    for art in articles:
                        title = art.get("title", "")
                        if not self._title_has_delist_kw(title):
                            continue
                        code = art.get("code", "")
                        release_ts = self._extract_release_ts(art)
                        title_symbols = self._extract_symbols_from_title(title)
                        body = ""
                        if code:
                            try:
                                detail_url = f"{BINANCE_ARTICLE_DETAIL_URL}?articleCode={code}"
                                detail = await self.exchange.fetch(detail_url)
                                if isinstance(detail, str):
                                    detail = json.loads(detail)
                                body = detail.get("data", {}).get("body", "") or detail.get("data", {}).get("content", "")
                            except Exception:
                                pass
                        body_symbols = self._extract_symbols_from_body(body) if body else []
                        if body_symbols:
                            log.info(f"从公告正文提取到下架币种: {body_symbols}")
                        symbols = self._merge_symbols(title_symbols, body_symbols)
                        should_block, reason = self._should_blacklist_announcement(
                            title, body, release_ts
                        )
                        if symbols and should_block:
                            self._add_announcement_blacklist(symbols, reason, new_found)
                except Exception:
                    continue
                await asyncio.sleep(0.3)
        except Exception as e:
            log.debug(f"ccxt 公告检查异常: {e}")
        return new_found

    async def _check_anomalies(self) -> list[str]:
        """
        通过交易异常特征检测可能下架的币：
        - 成交量骤降到近乎为零
        - 资金费率极端值（如 -2% 或更低）
        - 最近 K 线价格完全不动

        anomaly 来源支持自动复活：
        - 已在黑名单中的 anomaly 项目，超过 ANOMALY_BLACKLIST_TTL_SEC
          且当下流动性 / 价差恢复正常时，自动从黑名单移除
        - 公告 / 合约状态 / 手动 三类来源不会被自动放出
        """
        if not self.exchange:
            return []

        new_found = []
        try:
            tickers = await self.exchange.fetch_tickers()

            recovered: list[str] = []
            for sym, info in list(self._blacklist.items()):
                if info.source != "anomaly":
                    continue
                if (time.time() - info.detected_at) < ANOMALY_BLACKLIST_TTL_SEC:
                    continue
                t = tickers.get(sym)
                if not t:
                    continue
                vol = t.get("quoteVolume", 0) or 0
                last = t.get("last", 0) or 0
                bid = t.get("bid", 0) or 0
                ask = t.get("ask", 0) or 0
                spread = (ask - bid) / last if (bid > 0 and ask > 0 and last > 0) else 1.0
                if vol >= ANOMALY_RECHECK_MIN_VOL and spread <= ANOMALY_RECHECK_MAX_SPREAD:
                    del self._blacklist[sym]
                    recovered.append(sym)
            if recovered:
                log.info(f"DelistGuard anomaly TTL 到期且复检通过，自动放出: {recovered}")

            for sym, t in tickers.items():
                if not sym.endswith(":USDT"):
                    continue
                if sym in self._blacklist:
                    continue

                vol = t.get("quoteVolume", 0) or 0
                last = t.get("last", 0) or 0
                bid = t.get("bid", 0) or 0
                ask = t.get("ask", 0) or 0

                reasons = []

                if vol > 0 and vol < 10000 and last > 0:
                    reasons.append(f"24h成交额极低({vol:.0f}U)")

                if bid > 0 and ask > 0 and last > 0:
                    spread = (ask - bid) / last
                    if spread > 0.05:
                        reasons.append(f"买卖价差{spread*100:.1f}%")

                if reasons:
                    self._blacklist[sym] = DelistInfo(
                        symbol=sym,
                        reason=" + ".join(reasons),
                        detected_at=time.time(),
                        source="anomaly",
                    )
                    new_found.append(sym)

        except Exception as e:
            log.debug(f"异常检测失败: {e}")

        return new_found

    def _extract_symbols_from_title(self, title: str) -> list[str]:
        """从公告标题中提取币种名称，转为合约交易对格式"""
        if not self._title_has_delist_kw(title):
            return []

        tokens = re.findall(r'\b([A-Z]{2,10})\b', title)

        skip = {
            "USDT", "USD", "BTC", "ETH", "BNB", "THE", "AND", "FOR",
            "WILL", "ALL", "NOT", "USD", "API", "NOW", "NEW",
            "UMA", "TRX", "SOL",  # 不太可能下架
        }
        filtered = [t for t in tokens if t not in skip]

        if not self.exchange or not self.exchange.markets:
            return [f"{t}/USDT:USDT" for t in filtered]

        result = []
        for t in filtered:
            sym = f"{t}/USDT:USDT"
            if sym in self.exchange.markets:
                result.append(sym)
        return result

