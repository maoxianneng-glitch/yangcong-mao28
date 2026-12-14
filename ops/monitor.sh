#!/bin/bash
# 洋葱狙击系统 — 日志监控辅助脚本
# 用法: ./monitor.sh [命令]
#   health   — 健康检查摘要
#   errors   — 最近30分钟的错误
#   trades   — 最近交易记录
#   stats    — 运行统计
#   full     — 完整诊断报告

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)"
LOG="$ROOT/yangcong.log"
POSITIONS="$ROOT/data/positions.json"

case "${1:-health}" in
  health)
    echo "=== 健康检查 $(date '+%Y-%m-%d %H:%M:%S') ==="
    
    # 进程状态
    PID=$(pgrep -f "python3 main.py" | head -1)
    if [ -n "$PID" ]; then
      UPTIME=$(ps -o etime= -p "$PID" 2>/dev/null | tr -d ' ')
      MEM=$(ps -o rss= -p "$PID" 2>/dev/null | awk '{printf "%.1f", $1/1024}')
      echo "✅ 进程运行中 PID:$PID 运行时间:$UPTIME 内存:${MEM}MB"
    else
      echo "❌ 进程未运行！"
    fi
    
    # 最近错误计数
    RECENT_ERRORS=$(grep -c "ERROR\|CRITICAL" "$LOG" 2>/dev/null | tail -1)
    LAST_30M_ERRORS=$(awk -v cutoff="$(date -d '30 minutes ago' '+%Y-%m-%d %H:%M' 2>/dev/null || date '+%Y-%m-%d %H:%M')" '$0 >= cutoff && /ERROR|CRITICAL/' "$LOG" 2>/dev/null | wc -l)
    echo "错误统计: 总计:$RECENT_ERRORS  近30分钟:$LAST_30M_ERRORS"
    
    # 最近扫描
    LAST_SCAN=$(grep "冷启动完成\|扫描周期完成" "$LOG" | tail -1)
    echo "最近扫描: $LAST_SCAN"
    
    # 持仓状态
    if [ -f "$POSITIONS" ]; then
      POS_COUNT=$(python3 -c "import json; d=json.load(open('$POSITIONS')); print(len(d))" 2>/dev/null || echo "?")
      echo "持仓数量: $POS_COUNT"
    else
      echo "持仓数量: 0 (无持久化文件)"
    fi
    
    # 持仓详情 + 止损状态
    if [ -f "$POSITIONS" ] && [ "$POS_COUNT" != "0" ] && [ "$POS_COUNT" != "?" ]; then
      python3 -c "
import json
d=json.load(open('$POSITIONS'))
for s,p in d.items():
    n=s.replace('/USDT:USDT','')
    e=p['entry_price']; pk=p['peak_price']
    pnl_pk=((pk-e)/e)*100 if e else 0
    trail='激活' if p.get('trailing_active') else '未激活'
    nsl=p.get('last_native_sl',0)
    sl_st='已挂' if nsl > 0 else '⚠️未挂'
    print(f'  {n}: 入场={e:.6f} 峰值={pk:.6f}({pnl_pk:+.2f}%) 移动止损:{trail} 原生止损:{sl_st}({nsl:.6f})')
" 2>/dev/null
    fi

    # 交易所条件委托统计
    STOP_PLACED=$(grep "交易所止损单已挂" "$LOG" | grep "$(date '+%Y-%m-%d')" | wc -l)
    STOP_GONE=$(grep "止损单已消失\|止损单确认消失\|止损单已失效" "$LOG" | grep "$(date '+%Y-%m-%d')" | wc -l)
    STOP_CLEAN=$(grep "清理了.*旧止损单" "$LOG" | grep "$(date '+%Y-%m-%d')" | wc -l)
    STOP_FAIL=$(grep "止损挂单失败\|Reach max stop order" "$LOG" | grep "$(date '+%Y-%m-%d')" | wc -l)
    echo "止损单统计(今日): 挂单:$STOP_PLACED 消失:$STOP_GONE 清理:$STOP_CLEAN 失败:$STOP_FAIL"
    
    # 系统状态
    PAUSED=$(grep "manual_entry_paused\|system_paused\|熔断\|暂停" "$LOG" | tail -1)
    [ -n "$PAUSED" ] && echo "⚠️ 最近状态变化: $PAUSED"
    ;;

  errors)
    echo "=== 最近错误 (30分钟内) ==="
    CUTOFF=$(date -d '30 minutes ago' '+%Y-%m-%d %H:%M' 2>/dev/null || date '+%Y-%m-%d %H:%M')
    grep -A2 "ERROR\|CRITICAL\|Traceback" "$LOG" | tail -60
    ;;

  trades)
    echo "=== 最近交易记录 ==="
    grep -E "开仓|平仓|DCA|止损|止盈|模拟|研究|影子" "$LOG" | tail -20
    ;;

  stats)
    echo "=== 运行统计 ==="
    echo "--- 错误分布 ---"
    grep "ERROR" "$LOG" | awk '{print $NF}' | sort | uniq -c | sort -rn | head -10
    echo ""
    echo "--- 警告分布 ---"
    grep "WARNING" "$LOG" | awk -F'|' '{print $NF}' | sed 's/^[[:space:]]*//' | cut -c1-60 | sort | uniq -c | sort -rn | head -10
    echo ""
    echo "--- WebSocket 断连 ---"
    grep -c "reconnect\|断连\|ConnectionClosed" "$LOG" 2>/dev/null
    ;;

  patrol)
    # 标准化 JSON 输出，供 AI 巡检流程解析
    PID=$(pgrep -f "python3 main.py" | head -1)
    RUNNING="false"
    UPTIME="0"
    MEM_MB="0"
    if [ -n "$PID" ]; then
      RUNNING="true"
      UPTIME=$(ps -o etimes= -p "$PID" 2>/dev/null | tr -d ' ' || echo "0")
      MEM_MB=$(ps -o rss= -p "$PID" 2>/dev/null | awk '{printf "%.1f", $1/1024}' || echo "0")
    fi

    TOTAL_ERRORS=$(grep -c "ERROR\|CRITICAL" "$LOG" 2>/dev/null || true)
    TOTAL_ERRORS=${TOTAL_ERRORS:-0}
    CUTOFF_30M=$(date -d '30 minutes ago' '+%Y-%m-%d %H:%M' 2>/dev/null || date '+%Y-%m-%d %H:%M')
    ERRORS_30M=$(awk -v cutoff="$CUTOFF_30M" '$0 >= cutoff && /ERROR|CRITICAL/' "$LOG" 2>/dev/null | wc -l)
    LAST_ERROR=$(grep "ERROR\|CRITICAL" "$LOG" 2>/dev/null | tail -1 | head -c 200)

    POS_COUNT=0
    POS_JSON="[]"
    if [ -f "$POSITIONS" ]; then
      POS_COUNT=$(python3 -c "import json; d=json.load(open('$POSITIONS')); print(len(d))" 2>/dev/null || echo "0")
      POS_JSON=$(python3 -c "
import json, time
d=json.load(open('$POSITIONS'))
out=[]
for s,p in d.items():
    e=p['entry_price']; pk=p['peak_price']; nsl=p.get('last_native_sl',0)
    hold_h=round((time.time()-p.get('opened_at',time.time()))/3600,1)
    out.append({'symbol':s.replace('/USDT:USDT',''),'entry':e,'peak':pk,
      'pnl_peak_pct':round(((pk-e)/e)*100,2) if e else 0,
      'trailing_active':p.get('trailing_active',False),
      'native_sl':nsl,'dca_count':p.get('dca_count',0),
      'hold_hours':hold_h})
print(json.dumps(out))
" 2>/dev/null || echo "[]")
    fi

    LAST_SCAN=$(grep "Scanner 增量更新完成\|冷启动完成" "$LOG" 2>/dev/null | tail -1 | cut -c1-19)
    SCAN_AGE=999
    if [ -n "$LAST_SCAN" ]; then
      SCAN_TS=$(date -d "$LAST_SCAN" '+%s' 2>/dev/null || echo "0")
      NOW_TS=$(date '+%s')
      if [ "$SCAN_TS" -gt 0 ] 2>/dev/null; then
        SCAN_AGE=$(( (NOW_TS - SCAN_TS) / 60 ))
      fi
    fi

    SL_PLACED=$(grep "交易所止损单已挂" "$LOG" 2>/dev/null | grep "$(date '+%Y-%m-%d')" | wc -l)
    SL_GONE=$(grep "止损单已消失\|止损单确认消失" "$LOG" 2>/dev/null | grep "$(date '+%Y-%m-%d')" | wc -l)

    DISK_FREE=$(df --output=avail / 2>/dev/null | tail -1 | awk '{printf "%.1f", $1/1048576}')
    MEM_FREE=$(free -m 2>/dev/null | awk '/Mem:/{print $7}')
    LOAD=$(uptime 2>/dev/null | awk -F'load average: ' '{print $2}' | cut -d, -f1 | tr -d ' ')

    TRADES_TODAY=0
    TRADES_FILE="$ROOT/data/trades.jsonl"
    if [ -f "$TRADES_FILE" ]; then
      TRADES_TODAY=$(grep "$(date '+%Y-%m-%d')" "$TRADES_FILE" 2>/dev/null | wc -l)
    fi

    RECENT_EVENTS=$(grep -E "左脚锚定|右脚确认|信号确认|开仓|平仓|DCA|熔断" "$LOG" 2>/dev/null | tail -5 | while IFS= read -r line; do printf '%s\\n' "$line"; done)

    cat <<ENDJSON
{
  "ts": "$(date '+%Y-%m-%d %H:%M:%S')",
  "process": {"running": $RUNNING, "pid": "${PID:-0}", "uptime_sec": ${UPTIME:-0}, "mem_mb": ${MEM_MB:-0}},
  "errors": {"total": $TOTAL_ERRORS, "last_30m": $ERRORS_30M, "last_error": $(echo "$LAST_ERROR" | python3 -c "import sys,json; print(json.dumps(sys.stdin.read().strip()))" 2>/dev/null || echo '""')},
  "positions": {"count": $POS_COUNT, "details": $POS_JSON},
  "scanner": {"last_scan": "$LAST_SCAN", "age_min": $SCAN_AGE},
  "stop_loss": {"placed_today": $SL_PLACED, "gone_today": $SL_GONE},
  "system": {"disk_free_gb": ${DISK_FREE:-0}, "mem_free_mb": ${MEM_FREE:-0}, "load_1m": ${LOAD:-0}},
  "trades_today": $TRADES_TODAY,
  "recent_events": $(echo "$RECENT_EVENTS" | python3 -c "import sys,json; print(json.dumps(sys.stdin.read().strip().split('\n')))" 2>/dev/null || echo '[]')
}
ENDJSON
    ;;

  full)
    echo "=========================================="
    echo "  洋葱狙击系统 — 完整诊断报告"
    echo "  $(date '+%Y-%m-%d %H:%M:%S')"
    echo "=========================================="
    echo ""
    $0 health
    echo ""
    $0 errors
    echo ""
    $0 trades
    echo ""
    $0 stats
    ;;

  *)
    echo "用法: $0 {health|errors|trades|stats|full|patrol}"
    ;;
esac
