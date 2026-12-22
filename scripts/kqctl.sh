#!/usr/bin/env bash
# KimiQuant 本地运维脚本 — 按需启停后端与固定域名 ngrok 隧道。
#
# 默认语义（start / stop）不开启「开机自启」：
#   - start：立即拉起后端 + 隧道，并把 launchd 自启标志保持为 disabled（不影响当前运行实例），
#     避免「手动启动一次后，下次重启电脑又变成后台常驻」。
#   - stop：立即停止后端 + 隧道并 bootout，释放内存；重启电脑不会自启。
# 如需恢复开机自启常驻，使用：kqctl.sh autostart-on
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BACKEND_PLIST="$HOME/Library/LaunchAgents/com.kimiquant.backend.plist"
TUNNEL_PLIST="$HOME/Library/LaunchAgents/com.kimiquant.tunnel.plist"
DOMAIN_TARGET="gui/$(id -u)"
BACKEND_LABEL="com.kimiquant.backend"
TUNNEL_LABEL="com.kimiquant.tunnel"
LOCAL_HEALTH="http://127.0.0.1:3018/health"
NGROK_ORIGIN="https://uniflagellate-unconfoundingly-linn.ngrok-free.dev"

is_loaded() {
  launchctl print "$DOMAIN_TARGET/$1" >/dev/null 2>&1
}

is_enabled_autostart() {
  local out
  out="$(launchctl print-disabled "$DOMAIN_TARGET" 2>/dev/null | grep "\"$1\"" || true)"
  [[ "$out" == *'" => disabled'* ]] && return 1
  return 0
}

backend_health_ok() {
  curl -s -m 3 "$LOCAL_HEALTH" 2>/dev/null | grep -q '"status":"ok"'
}

cmd_start() {
  if [[ ! -f "$BACKEND_PLIST" || ! -f "$TUNNEL_PLIST" ]]; then
    echo "缺少 launchd plist：$BACKEND_PLIST 或 $TUNNEL_PLIST" >&2
    exit 1
  fi

  # launchd 的 disabled 服务会拒绝 bootstrap（报 I/O error 5），须先临时 enable 加载；
  # 加载并确认运行后再 disable，仅阻止下次登录自启，不影响当前运行中的进程。
  launchctl enable "$DOMAIN_TARGET/$BACKEND_LABEL"
  launchctl enable "$DOMAIN_TARGET/$TUNNEL_LABEL"

  if ! backend_health_ok; then
    if is_loaded "$BACKEND_LABEL"; then
      launchctl kickstart -k "$DOMAIN_TARGET/$BACKEND_LABEL" || true
    else
      for _ in $(seq 1 15); do
        if launchctl bootstrap "$DOMAIN_TARGET" "$BACKEND_PLIST" 2>/dev/null || is_loaded "$BACKEND_LABEL"; then
          break
        fi
        sleep 1
      done
    fi
    echo -n "等待后端就绪"
    for _ in $(seq 1 45); do
      if backend_health_ok; then
        echo " OK"
        break
      fi
      echo -n "."
      sleep 1
    done
    if ! backend_health_ok; then
      echo ""
      echo "后端 45 秒内未就绪，请查看日志：$ROOT_DIR/data/logs/backend.err.log" >&2
      exit 1
    fi
  else
    echo "后端已在运行，直接复用。"
  fi

  if ! is_loaded "$TUNNEL_LABEL"; then
    for _ in $(seq 1 10); do
      if launchctl bootstrap "$DOMAIN_TARGET" "$TUNNEL_PLIST" 2>/dev/null || is_loaded "$TUNNEL_LABEL"; then
        break
      fi
      sleep 1
    done
  fi

  echo -n "等待固定域名隧道就绪"
  for _ in $(seq 1 20); do
    if curl -s -m 5 -H "ngrok-skip-browser-warning: true" "$NGROK_ORIGIN/health" 2>/dev/null | grep -q '"status":"ok"'; then
      echo " OK"
      break
    fi
    echo -n "."
    sleep 1
  done

  # 保持当前进程继续运行，但禁止下次登录自动加载
  launchctl disable "$DOMAIN_TARGET/$BACKEND_LABEL" 2>/dev/null || true
  launchctl disable "$DOMAIN_TARGET/$TUNNEL_LABEL" 2>/dev/null || true

  echo ""
  echo "启动完成（开机自启保持关闭）："
  echo "  线上入口: https://kimiquant.vercel.app"
  echo "  本机直连: http://127.0.0.1:3018"
  echo "  隧道域名: $NGROK_ORIGIN"
  echo "  提示: 首次启动后指标缓存在后台预热约 40 秒；K线数据日期以页面标注为准。"
  echo "  停止并释放内存: $ROOT_DIR/scripts/kqctl.sh stop"
}

cmd_stop() {
  launchctl bootout "$DOMAIN_TARGET/$TUNNEL_LABEL" 2>/dev/null || true
  launchctl bootout "$DOMAIN_TARGET/$BACKEND_LABEL" 2>/dev/null || true
  launchctl disable "$DOMAIN_TARGET/$TUNNEL_LABEL" 2>/dev/null || true
  launchctl disable "$DOMAIN_TARGET/$BACKEND_LABEL" 2>/dev/null || true
  sleep 2
  echo "已停止后端与隧道，且重启电脑不会自启。"
}

cmd_status() {
  for label in "$BACKEND_LABEL" "$TUNNEL_LABEL"; do
    if is_loaded "$label"; then
      state="$(launchctl print "$DOMAIN_TARGET/$label" 2>/dev/null | awk -F'= ' '/state =/{print $2; exit}')"
      echo "$label: loaded ($state)"
    else
      echo "$label: not loaded"
    fi
    if is_enabled_autostart "$label"; then
      echo "  开机自启: enabled"
    else
      echo "  开机自启: disabled"
    fi
  done
  local pid
  pid="$(pgrep -f 'backend/.venv/bin/python .*uvicorn app.main:app' | head -1 || true)"
  if [[ -n "$pid" ]]; then
    echo "后端进程 PID=$pid"
    footprint -p "$pid" 2>/dev/null | grep -E 'phys_footprint' || true
  fi
  sysctl vm.swapusage 2>/dev/null || true
  curl -s -m 3 "$LOCAL_HEALTH" 2>/dev/null && echo "" || echo "本机 /health: 不可达"
}

cmd_autostart_on() {
  launchctl enable "$DOMAIN_TARGET/$BACKEND_LABEL"
  launchctl enable "$DOMAIN_TARGET/$TUNNEL_LABEL"
  if ! is_loaded "$BACKEND_LABEL"; then
    launchctl bootstrap "$DOMAIN_TARGET" "$BACKEND_PLIST"
  fi
  if ! is_loaded "$TUNNEL_LABEL"; then
    launchctl bootstrap "$DOMAIN_TARGET" "$TUNNEL_PLIST"
  fi
  echo "已开启开机自启（RunAtLoad + KeepAlive 生效，重启后自动拉起后端与隧道）。"
}

cmd_autostart_off() {
  launchctl disable "$DOMAIN_TARGET/$BACKEND_LABEL" 2>/dev/null || true
  launchctl disable "$DOMAIN_TARGET/$TUNNEL_LABEL" 2>/dev/null || true
  echo "已关闭开机自启；当前已运行进程保持不变，需停止请执行 stop。"
}

case "${1:-status}" in
  start) cmd_start ;;
  stop) cmd_stop ;;
  status) cmd_status ;;
  autostart-on) cmd_autostart_on ;;
  autostart-off) cmd_autostart_off ;;
  *)
    echo "用法: $0 {start|stop|status|autostart-on|autostart-off}" >&2
    exit 2
    ;;
esac
