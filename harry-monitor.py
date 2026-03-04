#!/usr/bin/env python3
"""
Harry Monitor — OpenClaw Gateway Dashboard
Run:  python3 ~/harry-monitor.py
Open: http://localhost:7749
"""

import http.server
import json
import subprocess
import os
import re
import time as time_mod
import threading
from datetime import datetime, timedelta, timezone
from pathlib import Path
from collections import Counter

PORT = 7749
LOG_DIR = Path("/tmp/openclaw")
AUTH_FILE = Path.home() / ".openclaw/agents/main/agent/auth-profiles.json"
GATEWAY_CONFIG = Path.home() / ".openclaw/openclaw.json"
SESSIONS_DIR = Path.home() / ".openclaw/agents/main/sessions"
SESSIONS_META = SESSIONS_DIR / "sessions.json"
GATEWAY_SERVICE = "ai.openclaw.gateway"
CONTEXT_RESET_THRESHOLD = 150000  # tokens — auto-reset when context exceeds this

# ---------------------------------------------------------------------------
# Auto-reset state
# ---------------------------------------------------------------------------
_auto_reset_enabled = True
_auto_reset_last = None       # ISO timestamp of last auto-reset
_auto_reset_count = 0
_auto_reset_lock = threading.Lock()

# ---------------------------------------------------------------------------
# Cache
# ---------------------------------------------------------------------------
_log_cache = None
_log_cache_time = 0
_log_cache_size = 0

# ---------------------------------------------------------------------------
# Data helpers
# ---------------------------------------------------------------------------

def get_process_info():
    try:
        r = subprocess.run(["pgrep", "-f", "openclaw-gateway"],
                           capture_output=True, text=True, timeout=5)
        if r.returncode != 0 or not r.stdout.strip():
            return {"running": False, "pid": None, "cpu": 0, "memory_mb": 0, "uptime": ""}
        pid = r.stdout.strip().split("\n")[0]
        r2 = subprocess.run(["ps", "-p", pid, "-o", "pcpu=,rss=,etime="],
                            capture_output=True, text=True, timeout=5)
        parts = r2.stdout.strip().split()
        return {
            "running": True,
            "pid": int(pid),
            "cpu": float(parts[0]),
            "memory_mb": round(int(parts[1]) / 1024, 1),
            "uptime": parts[2].strip(),
        }
    except Exception as e:
        return {"running": False, "pid": None, "cpu": 0, "memory_mb": 0, "uptime": "", "error": str(e)}


def parse_logs():
    global _log_cache, _log_cache_time, _log_cache_size

    log_file = LOG_DIR / f"openclaw-{datetime.now().strftime('%Y-%m-%d')}.log"
    empty = {
        "stats": {"tool_calls": 0, "messages": 0, "warnings": 0, "errors": 0, "messages_last_hour": 0},
        "activity_chart": [], "recent_activity": [], "last_activity_time": None,
    }
    if not log_file.exists():
        return empty

    file_size = log_file.stat().st_size
    now_ts = time_mod.time()
    if _log_cache and file_size == _log_cache_size and (now_ts - _log_cache_time) < 8:
        return _log_cache

    local_tz = datetime.now().astimezone().tzinfo
    now_utc = datetime.now(timezone.utc)
    one_hour_ago = now_utc - timedelta(hours=1)

    tool_calls = messages = warnings = errors = messages_last_hour = 0
    recent = []
    last_activity = None
    time_buckets = {}
    error_patterns = Counter()
    active_runs = set()  # track runs that started but haven't ended

    with open(log_file, "r") as f:
        for line in f:
            try:
                entry = json.loads(line)
            except Exception:
                continue
            meta = entry.get("_meta", {})
            level = meta.get("logLevelName", "")
            ts_str = meta.get("date", "")
            msg = entry.get("1", "")

            if level == "WARN":
                warnings += 1
            elif level in ("ERROR", "FATAL"):
                errors += 1
                err_msg = str(msg).strip() if str(msg).strip() else str(entry.get("0", "")).strip()
                if isinstance(msg, dict):
                    err_msg = json.dumps(msg)
                err_msg = err_msg[:90]
                if err_msg:
                    error_patterns[err_msg] += 1

            if isinstance(msg, str) and "embedded run tool start:" in msg:
                m = re.search(r"tool=(\w+)", msg)
                if m:
                    tool_name = m.group(1)
                    tool_calls += 1
                    if tool_name == "message":
                        messages += 1
                    try:
                        ts = datetime.fromisoformat(ts_str.replace("Z", "+00:00"))
                        last_activity = ts
                        ts_local = ts.astimezone(local_tz)
                        recent.append({
                            "time": ts_local.strftime("%H:%M:%S"),
                            "tool": tool_name,
                            "is_message": tool_name == "message",
                        })
                        if ts > one_hour_ago and tool_name == "message":
                            messages_last_hour += 1
                        bucket_key = ts_local.strftime("%H:") + f"{(ts_local.minute // 5) * 5:02d}"
                        time_buckets[bucket_key] = time_buckets.get(bucket_key, 0) + 1
                    except Exception:
                        pass

            # Track active runs (started but not yet ended)
            if isinstance(msg, str):
                if "embedded run start:" in msg:
                    run_m = re.search(r"runId=(\S+)", msg)
                    if run_m:
                        active_runs.add(run_m.group(1))
                    try:
                        ts = datetime.fromisoformat(ts_str.replace("Z", "+00:00"))
                        last_activity = ts
                    except Exception:
                        pass
                elif "embedded run done:" in msg:
                    run_m = re.search(r"runId=(\S+)", msg)
                    if run_m:
                        active_runs.discard(run_m.group(1))
                    try:
                        ts = datetime.fromisoformat(ts_str.replace("Z", "+00:00"))
                        last_activity = ts
                    except Exception:
                        pass

    now_local = datetime.now().astimezone()
    chart = []
    for i in range(24):
        t = now_local - timedelta(minutes=(23 - i) * 5)
        key = t.strftime("%H:") + f"{(t.minute // 5) * 5:02d}"
        chart.append({"time": key, "count": time_buckets.get(key, 0)})

    top_errors = [{"msg": m, "count": c} for m, c in error_patterns.most_common(6)]
    result = {
        "stats": {
            "tool_calls": tool_calls, "messages": messages,
            "warnings": warnings, "errors": errors,
            "messages_last_hour": messages_last_hour,
        },
        "activity_chart": chart,
        "recent_activity": list(reversed(recent[-30:])),
        "last_activity_time": last_activity.isoformat() if last_activity else None,
        "top_errors": top_errors,
        "has_active_run": len(active_runs) > 0,
    }
    _log_cache = result
    _log_cache_time = now_ts
    _log_cache_size = file_size
    return result


def get_auth_status():
    try:
        with open(AUTH_FILE) as f:
            data = json.load(f)
        profiles = []
        usage = data.get("usageStats", {})
        for name, profile in data.get("profiles", {}).items():
            stats = usage.get(name, {})
            cooldown = stats.get("cooldownUntil")
            err_count = stats.get("errorCount", 0)
            status = "ok"
            if cooldown and cooldown > time_mod.time() * 1000:
                status = "cooldown"
            elif err_count > 5:
                status = "degraded"
            profiles.append({
                "name": name, "provider": profile.get("provider", "unknown"),
                "status": status, "error_count": err_count,
            })
        overall = "cooldown" if any(p["status"] == "cooldown" for p in profiles) else "ok"
        return {"status": overall, "profiles": profiles}
    except Exception as e:
        return {"status": "unknown", "profiles": [], "error": str(e)}


def detect_state(proc, last_activity_iso, auth=None):
    if not proc.get("running"):
        return "dead"
    # Check auth cooldown
    if auth and auth.get("status") == "cooldown":
        return "blocked"
    if not last_activity_iso:
        return "idle"
    try:
        last = datetime.fromisoformat(last_activity_iso)
        delta = (datetime.now(timezone.utc) - last).total_seconds()
        if delta < 60:
            return "thinking"
        if delta > 600:
            return "unresponsive"
        return "idle"
    except Exception:
        return "idle"


def get_context_usage():
    try:
        with open(SESSIONS_META) as f:
            data = json.load(f)
        main = data.get("agent:main:main", {})
        context_max = main.get("contextTokens", 0)
        session_id = main.get("sessionId", "")
        model = main.get("model", "unknown")
        if not session_id or not context_max:
            return {"used": 0, "max": context_max or 0, "pct": 0, "model": model}
        session_file = SESSIONS_DIR / f"{session_id}.jsonl"
        if not session_file.exists():
            return {"used": 0, "max": context_max, "pct": 0, "model": model}
        with open(session_file) as f:
            lines = f.readlines()
        for line in reversed(lines[-60:]):
            try:
                msg = json.loads(line)
                usage = msg.get("message", {}).get("usage", {})
                if usage and "input" in usage:
                    used = usage.get("input", 0) + usage.get("cacheRead", 0) + usage.get("cacheWrite", 0)
                    return {
                        "used": used, "max": context_max,
                        "pct": round(used / context_max * 100, 1) if context_max else 0,
                        "model": model,
                    }
            except Exception:
                continue
        return {"used": 0, "max": context_max, "pct": 0, "model": model}
    except Exception as e:
        return {"used": 0, "max": 0, "pct": 0, "model": "unknown", "error": str(e)}


def get_models():
    try:
        with open(GATEWAY_CONFIG) as f:
            cfg = json.load(f)
        defaults = cfg.get("agents", {}).get("defaults", {})
        primary = defaults.get("model", {}).get("primary", "")
        fallbacks = defaults.get("model", {}).get("fallbacks", [])
        models_map = defaults.get("models", {})
        models = []
        for mid, info in models_map.items():
            if mid == "*":
                continue
            alias = info.get("alias", "")
            is_free = ":free" in mid or mid.startswith("free-") or alias.startswith("free-")
            models.append({
                "id": mid, "alias": alias, "is_free": is_free,
                "is_primary": mid == primary,
                "is_fallback": mid in fallbacks,
            })
        return {"primary": primary, "fallbacks": fallbacks, "models": models}
    except Exception as e:
        return {"primary": "", "fallbacks": [], "models": [], "error": str(e)}


def set_model(model_id):
    if not model_id:
        return {"success": False, "message": "No model specified"}
    try:
        with open(GATEWAY_CONFIG) as f:
            cfg = json.load(f)
        cfg["agents"]["defaults"]["model"]["primary"] = model_id
        with open(GATEWAY_CONFIG, "w") as f:
            json.dump(cfg, f, indent=2)
            f.write("\n")
        # Find alias for display
        alias = cfg["agents"]["defaults"].get("models", {}).get(model_id, {}).get("alias", "")
        name = alias or model_id.split("/")[-1]
        return {"success": True, "message": f"Switched to {name}"}
    except Exception as e:
        return {"success": False, "message": str(e)}


def get_all_data():
    proc = get_process_info()
    logs = parse_logs()
    auth = get_auth_status()
    context = get_context_usage()
    models = get_models()
    proc["state"] = detect_state(proc, logs["last_activity_time"], auth)
    return {
        "process": proc, "stats": logs["stats"],
        "activity_chart": logs["activity_chart"],
        "recent_activity": logs["recent_activity"],
        "top_errors": logs.get("top_errors", []),
        "auth": auth, "context": context, "models": models,
        "auto_reset": {
            "enabled": _auto_reset_enabled,
            "threshold": CONTEXT_RESET_THRESHOLD,
            "last": _auto_reset_last,
            "count": _auto_reset_count,
        },
    }


def restart_gateway():
    try:
        uid = os.getuid()
        r = subprocess.run(
            ["launchctl", "kickstart", "-k", f"gui/{uid}/{GATEWAY_SERVICE}"],
            capture_output=True, text=True, timeout=30,
        )
        if r.returncode == 0:
            global _log_cache
            _log_cache = None
            return {"success": True, "message": "Gateway restarting…"}
        return {"success": False, "message": r.stderr.strip() or "Restart failed"}
    except Exception as e:
        return {"success": False, "message": str(e)}


def reset_session():
    try:
        with open(SESSIONS_META) as f:
            data = json.load(f)
        main = data.get("agent:main:main", {})
        session_id = main.get("sessionId", "")
        if not session_id:
            return {"success": False, "message": "No active session found"}
        session_file = SESSIONS_DIR / f"{session_id}.jsonl"
        if not session_file.exists():
            return {"success": False, "message": f"Session file not found: {session_id}"}
        # Back up the session file
        ts = datetime.now().strftime("%H%M%S")
        bak = session_file.with_suffix(f".{ts}.bak")
        session_file.rename(bak)
        # Restart gateway to pick up the clean state
        uid = os.getuid()
        subprocess.run(
            ["launchctl", "kickstart", "-k", f"gui/{uid}/{GATEWAY_SERVICE}"],
            capture_output=True, text=True, timeout=30,
        )
        global _log_cache
        _log_cache = None
        return {"success": True, "message": f"Session reset — backed up to {bak.name}"}
    except Exception as e:
        return {"success": False, "message": str(e)}


def _watchdog_tick():
    """Check context usage and auto-reset if over threshold."""
    global _auto_reset_enabled, _auto_reset_last, _auto_reset_count
    if not _auto_reset_enabled:
        return
    try:
        ctx = get_context_usage()
        used = ctx.get("used", 0)
        if used < CONTEXT_RESET_THRESHOLD:
            return
        # Only reset when idle (not mid-conversation or mid-run)
        proc = get_process_info()
        logs = parse_logs()
        auth = get_auth_status()
        if logs.get("has_active_run"):
            return  # never kill an active run
        state = detect_state(proc, logs["last_activity_time"], auth)
        if state not in ("idle", "unresponsive"):
            return
        with _auto_reset_lock:
            result = reset_session()
            if result.get("success"):
                _auto_reset_last = datetime.now().astimezone().isoformat()
                _auto_reset_count += 1
                print(f"[auto-reset] Context was {used:,} tokens (threshold {CONTEXT_RESET_THRESHOLD:,}) — session reset #{_auto_reset_count}")
    except Exception as e:
        print(f"[auto-reset] error: {e}")


def _watchdog_loop():
    """Background loop that checks context every 30 seconds."""
    while True:
        time_mod.sleep(30)
        _watchdog_tick()


# ---------------------------------------------------------------------------
# HTML Dashboard
# ---------------------------------------------------------------------------

DASHBOARD_HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="apple-mobile-web-app-capable" content="yes">
<meta name="apple-mobile-web-app-status-bar-style" content="black-translucent">
<meta name="mobile-web-app-capable" content="yes">
<meta name="theme-color" content="#080c16">
<link rel="manifest" href="/manifest.json">
<title>Harry Monitor</title>
<link rel="icon" href="data:image/svg+xml,<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 100 100'><text y='.9em' font-size='90'>🦞</text></svg>">
<style>
*,*::before,*::after{box-sizing:border-box;margin:0;padding:0}
:root{
  --bg:#080c16;--surface:#182038;--surface2:#223050;--border:#2c3e5a;
  --text:#ffffff;--text2:#e2e8f0;--dim:#a0b4cc;
  --green:#4ade80;--green-g:rgba(74,222,128,.4);
  --amber:#fbbf24;--amber-g:rgba(251,191,36,.4);
  --red:#f87171;--red-g:rgba(248,113,113,.4);
  --indigo:#a5b4fc;
}
body{background:var(--bg);color:var(--text);font-family:-apple-system,BlinkMacSystemFont,"SF Pro Display",system-ui,sans-serif;height:100vh;padding:20px 32px;line-height:1.4;font-size:16px;display:flex;align-items:flex-start;justify-content:center;overflow:hidden}
.dash{max-width:1400px;width:100%;display:flex;flex-direction:column;height:calc(100vh - 40px)}

/* ---- header ---- */
header{display:flex;justify-content:space-between;align-items:center;margin-bottom:20px;gap:16px;height:44px;flex-shrink:0}
.hdr-left{display:flex;align-items:center;gap:14px;min-width:0}
.status-dot{width:18px;height:18px;border-radius:50%;flex-shrink:0;transition:background .4s,box-shadow .4s}
.status-dot.thinking{background:var(--green);box-shadow:0 0 0 0 var(--green-g);animation:pulse 2s infinite}
.status-dot.idle{background:var(--green);box-shadow:0 0 10px var(--green-g)}
.status-dot.unresponsive{background:var(--amber);box-shadow:0 0 0 0 var(--amber-g);animation:pulse-warn 3s infinite}
.status-dot.blocked{background:var(--amber);box-shadow:0 0 10px var(--amber-g)}
.status-dot.dead{background:var(--red);box-shadow:0 0 10px var(--red-g)}
@keyframes pulse{0%,100%{box-shadow:0 0 0 0 var(--green-g)}50%{box-shadow:0 0 0 14px transparent}}
@keyframes pulse-warn{0%,100%{box-shadow:0 0 0 0 var(--amber-g)}50%{box-shadow:0 0 0 14px transparent}}
.hdr-title{font-size:24px;font-weight:700;letter-spacing:-.02em;white-space:nowrap}
.hdr-sep{color:var(--border);font-weight:300;font-size:20px}
.state-label{font-size:16px;font-weight:600;text-transform:uppercase;letter-spacing:.05em;white-space:nowrap}
.state-label.thinking{color:var(--green)}.state-label.idle{color:var(--dim)}.state-label.unresponsive{color:var(--amber)}.state-label.blocked{color:var(--amber)}.state-label.dead{color:var(--red)}
.hdr-right{display:flex;align-items:center;gap:10px;flex-shrink:0}
.uptime{font-family:"SF Mono",SFMono-Regular,Menlo,monospace;font-size:15px;color:var(--dim);white-space:nowrap}
.hdr-btn{background:transparent;border:1.5px solid var(--border);color:var(--text2);padding:6px 16px;border-radius:8px;font-size:14px;cursor:pointer;transition:all .2s;font-weight:500;white-space:nowrap}
.hdr-btn:hover{border-color:var(--text2);background:rgba(255,255,255,.05)}
.hdr-btn.danger:hover{border-color:var(--red);color:var(--red);background:rgba(248,113,113,.1)}
.hdr-btn.warn{border-color:var(--amber);color:var(--amber)}
.hdr-btn.warn:hover{background:rgba(251,191,36,.1)}
.fs-btn{border-color:var(--border);color:var(--dim);padding:6px 10px;font-size:13px}
.fs-btn:hover{color:var(--text2)}
.ar-toggle{display:flex;align-items:center;gap:6px;cursor:pointer;font-size:13px;color:var(--dim);white-space:nowrap;user-select:none}
.ar-toggle:hover{color:var(--text2)}
.ar-switch{width:32px;height:18px;border-radius:99px;background:var(--border);position:relative;transition:background .2s;flex-shrink:0}
.ar-switch::after{content:'';position:absolute;top:2px;left:2px;width:14px;height:14px;border-radius:50%;background:var(--dim);transition:transform .2s,background .2s}
.ar-switch.on{background:rgba(74,222,128,.35)}
.ar-switch.on::after{transform:translateX(14px);background:var(--green)}
.ar-info{font-size:11px;color:var(--dim);font-family:"SF Mono",monospace}
.gauge-threshold{fill:none;stroke:var(--amber);stroke-width:2;stroke-linecap:round;opacity:.6}

/* ---- model picker (inline in header) ---- */
.model-picker{position:relative;display:inline-flex}
.model-trigger{background:none;border:none;color:var(--dim);font-size:14px;font-family:"SF Mono",monospace;cursor:pointer;display:flex;align-items:center;gap:5px;padding:2px 0;transition:color .2s}
.model-trigger:hover{color:var(--text2)}
.model-trigger svg{opacity:.5;transition:transform .2s,opacity .2s}
.model-trigger.open svg{transform:rotate(180deg);opacity:.8}
.model-dropdown{display:none;position:absolute;top:100%;left:0;margin-top:6px;background:var(--surface);border:1px solid var(--border);border-radius:10px;padding:12px;min-width:360px;max-height:420px;overflow-y:auto;z-index:50;box-shadow:0 12px 40px rgba(0,0,0,.5);scrollbar-width:thin;scrollbar-color:var(--border) transparent}
.model-dropdown.open{display:block}
.models-group{margin-bottom:8px}
.models-group:last-child{margin-bottom:0}
.models-group-label{font-size:10px;color:var(--dim);text-transform:uppercase;letter-spacing:.1em;margin-bottom:4px;font-weight:700;padding:0 4px}
.model-option{display:flex;align-items:center;justify-content:space-between;padding:7px 10px;border-radius:6px;cursor:pointer;transition:all .15s;margin-bottom:1px}
.model-option:hover{background:var(--surface2)}
.model-option.active{background:rgba(74,222,128,.1)}
.model-option .mo-left{display:flex;flex-direction:column;gap:0}
.model-option .mo-alias{font-size:13px;font-weight:600;color:var(--text2)}
.model-option.active .mo-alias{color:var(--green)}
.model-option .mo-id{font-size:10px;color:var(--dim);font-family:"SF Mono",monospace}
.model-option.active .mo-id{color:rgba(74,222,128,.5)}
.model-option .mo-badge{font-size:9px;padding:2px 6px;border-radius:99px;font-weight:600;text-transform:uppercase;letter-spacing:.04em;flex-shrink:0}
.mo-badge.fb{background:rgba(160,180,204,.1);color:var(--dim)}
.mo-badge.primary{background:rgba(74,222,128,.15);color:var(--green)}

/* ---- stats row ---- */
.stats-row{display:grid;grid-template-columns:repeat(4,1fr);gap:16px;margin-bottom:20px;flex-shrink:0}
.stat-card{background:var(--surface);border:1px solid var(--border);border-radius:14px;padding:24px 28px;text-align:center}
.stat-val{font-size:52px;font-weight:700;font-family:"SF Mono",SFMono-Regular,Menlo,monospace;line-height:1.1;color:var(--text)}
.stat-lbl{font-size:15px;color:var(--dim);text-transform:uppercase;letter-spacing:.08em;margin-top:6px;font-weight:600}
.stat-card.warn .stat-val{color:var(--amber)}.stat-card.bad .stat-val{color:var(--red)}

/* ---- gauges ---- */
.gauges-row{display:grid;grid-template-columns:repeat(4,1fr);gap:16px;flex:1;min-height:0}
.gauge-card{background:var(--surface);border:1px solid var(--border);border-radius:14px;padding:24px 10px 16px;display:flex;flex-direction:column;align-items:center;justify-content:center}
.gauge-svg{width:110%;max-width:260px;height:auto;aspect-ratio:1}
.gauge-bg{fill:none;stroke:var(--border);stroke-width:9;stroke-linecap:round}
.gauge-fill{fill:none;stroke-width:9;stroke-linecap:round;transition:stroke-dashoffset .8s cubic-bezier(.4,0,.2,1),stroke .5s}
.gauge-text{fill:var(--text);font-size:22px;font-weight:700;font-family:"SF Mono",monospace}
.gauge-unit{fill:var(--dim);font-size:11px;text-transform:uppercase;letter-spacing:.08em}
.gauge-label{font-size:17px;color:var(--text2);margin-top:8px;font-weight:600}
.gauge-sub{font-size:12px;color:var(--dim);margin-top:2px;font-family:"SF Mono",monospace}

/* modal */
.modal-overlay{position:fixed;inset:0;background:rgba(0,0,0,.7);display:none;justify-content:center;align-items:center;z-index:100;backdrop-filter:blur(4px)}
.modal-overlay.open{display:flex}
.modal{background:var(--surface);border:1px solid var(--border);border-radius:12px;padding:28px;max-width:380px;width:90%;text-align:center}
.modal h2{font-size:18px;margin-bottom:8px}.modal p{color:var(--text2);font-size:14px;margin-bottom:20px}
.modal-btns{display:flex;gap:10px;justify-content:center}
.btn{padding:8px 20px;border-radius:6px;font-size:13px;font-weight:500;cursor:pointer;border:none;transition:all .2s}
.btn-cancel{background:var(--surface2);color:var(--text2)}.btn-cancel:hover{background:var(--border)}
.btn-danger{background:var(--red);color:white}.btn-danger:hover{opacity:.85}
.toast{position:fixed;bottom:20px;left:50%;transform:translateX(-50%);background:var(--surface);border:1px solid var(--border);padding:10px 20px;border-radius:8px;font-size:13px;display:none;z-index:101;box-shadow:0 8px 32px rgba(0,0,0,.5)}
.toast.show{display:block}

.conn-err{background:rgba(248,113,113,.12);border:1px solid rgba(248,113,113,.35);color:var(--red);padding:8px 14px;border-radius:6px;font-size:13px;text-align:center;margin-bottom:8px;display:none}
.conn-err.show{display:block}

@media(max-width:900px){
  .gauges-row{grid-template-columns:repeat(2,1fr)}
}
@media(max-width:600px){
  body{padding:12px}
  .stats-row{grid-template-columns:repeat(2,1fr)}
  .gauge-svg{width:110px;height:110px}
}
</style>
</head>
<body>
<div class="dash">
  <div class="conn-err" id="conn-err">Dashboard disconnected — is harry-monitor still running?</div>
  <header>
    <div class="hdr-left">
      <div class="status-dot" id="status-dot"></div>
      <span class="hdr-title">Harry</span>
      <span class="hdr-sep">&middot;</span>
      <span class="state-label" id="state-label">…</span>
      <span class="hdr-sep">&middot;</span>
      <div class="model-picker">
        <button class="model-trigger" id="model-trigger" onclick="toggleModels()">
          <span id="model-label">…</span>
          <svg width="10" height="10" viewBox="0 0 12 12" fill="none"><path d="M3 5l3 3 3-3" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"/></svg>
        </button>
        <div class="model-dropdown" id="model-dropdown">
          <div id="models-panel"><div style="color:var(--dim);padding:8px">Loading…</div></div>
        </div>
      </div>
    </div>
    <div class="hdr-right">
      <div class="uptime" id="uptime"></div>
      <div class="ar-toggle" onclick="toggleAutoReset()" title="Auto-reset session when context exceeds threshold">
        <div class="ar-switch on" id="ar-switch"></div>
        <span>Auto</span>
      </div>
      <span class="ar-info" id="ar-info"></span>
      <button class="hdr-btn warn" onclick="confirmReset()">Reset</button>
      <button class="hdr-btn danger" onclick="confirmReboot()">Reboot</button>
      <button class="hdr-btn fs-btn" onclick="toggleFullscreen()" title="Fullscreen (F)">&#9974;</button>
    </div>
  </header>

  <div class="stats-row">
    <div class="stat-card" id="sc-tools"><div class="stat-val" id="s-tools">—</div><div class="stat-lbl">Tool Calls</div></div>
    <div class="stat-card" id="sc-msgs"><div class="stat-val" id="s-msgs">—</div><div class="stat-lbl">Messages</div></div>
    <div class="stat-card" id="sc-warns"><div class="stat-val" id="s-warns">—</div><div class="stat-lbl">Warnings</div></div>
    <div class="stat-card" id="sc-errs"><div class="stat-val" id="s-errs">—</div><div class="stat-lbl">Errors</div></div>
  </div>

  <div class="gauges-row">
    <div class="gauge-card">
      <svg class="gauge-svg" viewBox="0 0 120 120">
        <circle class="gauge-bg" cx="60" cy="60" r="45" stroke-dasharray="212.06 282.74" transform="rotate(135 60 60)"/>
        <circle class="gauge-fill" id="g-cpu-arc" cx="60" cy="60" r="45" stroke-dasharray="212.06 282.74" stroke-dashoffset="212.06" transform="rotate(135 60 60)"/>
        <text class="gauge-text" id="g-cpu-val" x="60" y="56" text-anchor="middle" dominant-baseline="middle">—</text>
        <text class="gauge-unit" x="60" y="74" text-anchor="middle">%</text>
      </svg>
      <div class="gauge-label">CPU</div>
    </div>
    <div class="gauge-card">
      <svg class="gauge-svg" viewBox="0 0 120 120">
        <circle class="gauge-bg" cx="60" cy="60" r="45" stroke-dasharray="212.06 282.74" transform="rotate(135 60 60)"/>
        <circle class="gauge-fill" id="g-mem-arc" cx="60" cy="60" r="45" stroke-dasharray="212.06 282.74" stroke-dashoffset="212.06" transform="rotate(135 60 60)"/>
        <text class="gauge-text" id="g-mem-val" x="60" y="56" text-anchor="middle" dominant-baseline="middle">—</text>
        <text class="gauge-unit" x="60" y="74" text-anchor="middle">MB</text>
      </svg>
      <div class="gauge-label">Memory</div>
    </div>
    <div class="gauge-card">
      <svg class="gauge-svg" viewBox="0 0 120 120">
        <circle class="gauge-bg" cx="60" cy="60" r="45" stroke-dasharray="212.06 282.74" transform="rotate(135 60 60)"/>
        <circle class="gauge-threshold" id="g-ctx-thresh" cx="60" cy="60" r="45" stroke-dasharray="4 278.74" stroke-dashoffset="0" transform="rotate(135 60 60)"/>
        <circle class="gauge-fill" id="g-ctx-arc" cx="60" cy="60" r="45" stroke-dasharray="212.06 282.74" stroke-dashoffset="212.06" transform="rotate(135 60 60)"/>
        <text class="gauge-text" id="g-ctx-val" x="60" y="56" text-anchor="middle" dominant-baseline="middle">—</text>
        <text class="gauge-unit" x="60" y="74" text-anchor="middle">%</text>
      </svg>
      <div class="gauge-label">Context</div>
      <div class="gauge-sub" id="ctx-sub"></div>
    </div>
    <div class="gauge-card">
      <svg class="gauge-svg" viewBox="0 0 120 120">
        <circle class="gauge-bg" cx="60" cy="60" r="45" stroke-dasharray="212.06 282.74" transform="rotate(135 60 60)"/>
        <circle class="gauge-fill" id="g-mph-arc" cx="60" cy="60" r="45" stroke-dasharray="212.06 282.74" stroke-dashoffset="212.06" transform="rotate(135 60 60)"/>
        <text class="gauge-text" id="g-mph-val" x="60" y="56" text-anchor="middle" dominant-baseline="middle">—</text>
        <text class="gauge-unit" x="60" y="74" text-anchor="middle">/hr</text>
      </svg>
      <div class="gauge-label">Messages</div>
    </div>
  </div>
</div>

<div class="modal-overlay" id="modal" onclick="closeModal()">
  <div class="modal" onclick="event.stopPropagation()">
    <h2 id="modal-title">Reboot Harry?</h2>
    <p id="modal-desc">This will restart the OpenClaw gateway process via launchctl.</p>
    <div class="modal-btns">
      <button class="btn btn-cancel" onclick="closeModal()">Cancel</button>
      <button class="btn btn-danger" id="confirm-btn" onclick="modalAction()">Reboot</button>
    </div>
  </div>
</div>
<div class="toast" id="toast"></div>

<script>
const ARC=212.06;
let polling;

function $(id){return document.getElementById(id)}

/* ---- fullscreen toggle ---- */
function toggleFullscreen(){
  if(!document.fullscreenElement&&!document.webkitFullscreenElement){
    const el=document.documentElement;
    (el.requestFullscreen||el.webkitRequestFullscreen).call(el);
  }else{
    (document.exitFullscreen||document.webkitExitFullscreen).call(document);
  }
}
document.addEventListener('keydown',e=>{if(e.key==='f'&&!e.ctrlKey&&!e.metaKey&&!e.altKey&&e.target===document.body)toggleFullscreen()});

/* ---- gauge helpers ---- */
function gaugeColor(pct){
  if(pct<.5)return'#4ade80';if(pct<.8)return'#fbbf24';return'#f87171';
}
function setGauge(id,value,max){
  const pct=Math.min(value/max,1);
  const arc=$(id+'-arc'), val=$(id+'-val');
  arc.style.strokeDashoffset=ARC*(1-pct);
  arc.style.stroke=gaugeColor(pct);
  val.textContent=value<10?value.toFixed(1):Math.round(value);
}
function fmtK(n){return n>=1000?(n/1000).toFixed(0)+'k':n.toString()}

function updateStatus(p,ctx){
  const dot=$('status-dot'), lbl=$('state-label'), up=$('uptime');
  dot.className='status-dot '+p.state;
  const labels={thinking:'THINKING',idle:'IDLE',unresponsive:'UNRESPONSIVE',blocked:'BLOCKED',dead:'DEAD'};
  lbl.textContent=labels[p.state]||p.state;
  lbl.className='state-label '+p.state;
  up.textContent=p.uptime?'Up '+p.uptime:'';
  if(ctx&&ctx.model)$('model-label').textContent=ctx.model;
}

function updateStats(s){
  $('s-tools').textContent=s.tool_calls.toLocaleString();
  $('s-msgs').textContent=s.messages.toLocaleString();
  $('s-warns').textContent=s.warnings.toLocaleString();
  $('s-errs').textContent=s.errors.toLocaleString();
  $('sc-warns').className='stat-card'+(s.warnings>50?' warn':'');
  $('sc-errs').className='stat-card'+(s.errors>0?' bad':'');
}

function toggleModels(){
  const dd=$('model-dropdown'),tr=$('model-trigger');
  const open=dd.classList.toggle('open');
  tr.classList.toggle('open',open);
  if(open){document.addEventListener('click',closeModelsOutside,true)}
  else{document.removeEventListener('click',closeModelsOutside,true)}
}
function closeModelsOutside(e){
  if(!e.target.closest('.model-picker')){
    $('model-dropdown').classList.remove('open');
    $('model-trigger').classList.remove('open');
    document.removeEventListener('click',closeModelsOutside,true);
  }
}

function updateModels(data){
  const el=$('models-panel');
  if(data&&data.primary){
    const active=data.models.find(m=>m.is_primary);
    $('model-label').textContent=active?active.alias||active.id.split('/').pop():data.primary.split('/').pop();
  }
  if(!data||!data.models||!data.models.length){el.innerHTML='<div style="color:var(--dim);padding:8px">No models</div>';return;}
  const paid=data.models.filter(m=>!m.is_free);
  const free=data.models.filter(m=>m.is_free);
  function grp(label,models){
    if(!models.length)return'';
    const items=models.map(m=>{
      const cls=m.is_primary?'active':'';
      const name=m.alias||m.id.split('/').pop();
      const short=m.id.replace('openrouter/','');
      const badge=m.is_primary?'<span class="mo-badge primary">active</span>':(m.is_fallback?'<span class="mo-badge fb">fallback</span>':'');
      return`<div class="model-option ${cls}" onclick="switchModel('${m.id}')"><div class="mo-left"><span class="mo-alias">${name}</span><span class="mo-id">${short}</span></div>${badge}</div>`;
    }).join('');
    return`<div class="models-group"><div class="models-group-label">${label}</div>${items}</div>`;
  }
  el.innerHTML=grp('Paid',paid)+grp('Free',free);
}

async function switchModel(modelId){
  try{
    const r=await fetch('/api/set-model',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({model:modelId})});
    const d=await r.json();
    showToast(d.success?'&#10003; '+d.message:'&#10007; '+d.message,3000);
    if(d.success){
      $('model-dropdown').classList.remove('open');
      $('model-trigger').classList.remove('open');
      poll();
    }
  }catch(e){showToast('&#10007; '+e.message,3000)}
}

/* ---- auto-reset toggle ---- */
let _arPrevCount=0;
async function toggleAutoReset(){
  try{
    const sw=$('ar-switch');
    const isOn=sw.classList.contains('on');
    const r=await fetch('/api/auto-reset',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({enabled:!isOn})});
    const d=await r.json();
    sw.classList.toggle('on',d.enabled);
    showToast('Auto-reset '+(d.enabled?'enabled':'disabled'),2000);
  }catch(e){showToast('&#10007; '+e.message,3000)}
}
function updateAutoReset(ar,ctx){
  if(!ar)return;
  $('ar-switch').classList.toggle('on',ar.enabled);
  // threshold tick on context gauge
  if(ctx&&ctx.max>0){
    const threshPct=Math.min(ar.threshold/ctx.max,1);
    const offset=ARC*(1-threshPct);
    $('g-ctx-thresh').style.strokeDashoffset=offset;
  }
  // last reset info
  const info=$('ar-info');
  if(ar.last){
    const d=new Date(ar.last);
    info.textContent='#'+ar.count+' @ '+d.toLocaleTimeString([],{hour:'2-digit',minute:'2-digit'});
  }else{
    info.textContent='';
  }
  // toast on new reset
  if(ar.count>_arPrevCount&&_arPrevCount>0){
    showToast('&#8635; Auto-reset triggered (context exceeded '+fmtK(ar.threshold)+' tokens)',4000);
  }
  _arPrevCount=ar.count;
}

async function poll(){
  try{
    const r=await fetch('/api/status');
    const d=await r.json();
    updateStatus(d.process,d.context);
    updateStats(d.stats);
    setGauge('g-cpu',d.process.cpu,100);
    setGauge('g-mem',d.process.memory_mb,1024);
    setGauge('g-ctx',d.context.pct,100);
    $('ctx-sub').textContent=fmtK(d.context.used)+' / '+fmtK(d.context.max)+' tokens';
    setGauge('g-mph',d.stats.messages_last_hour,50);
    updateModels(d.models);
    updateAutoReset(d.auto_reset,d.context);
    $('conn-err').classList.remove('show');
  }catch(e){
    $('conn-err').classList.add('show');
  }
}

let pendingAction=null;
function openModal(title,desc,btnLabel,action){
  $('modal-title').textContent=title;
  $('modal-desc').textContent=desc;
  $('confirm-btn').textContent=btnLabel;
  pendingAction=action;
  $('modal').classList.add('open');
}
function confirmReboot(){openModal('Reboot Harry?','This will restart the OpenClaw gateway process via launchctl.','Reboot','reboot')}
function confirmReset(){openModal('Reset Session?','This will back up the current session file and restart Harry with a clean context window.','Reset Session','reset')}
function closeModal(){$('modal').classList.remove('open');pendingAction=null}
function showToast(msg,ms){const t=$('toast');t.innerHTML=msg;t.classList.add('show');setTimeout(()=>t.classList.remove('show'),ms||3000)}

async function modalAction(){
  const action=pendingAction;
  const btn=$('confirm-btn');
  const origLabel=btn.textContent;
  btn.textContent=action==='reset'?'Resetting…':'Rebooting…';btn.disabled=true;
  try{
    const url=action==='reset'?'/api/reset-session':'/api/restart';
    const r=await fetch(url,{method:'POST'});
    const d=await r.json();
    closeModal();
    showToast(d.success?'&#10003; '+d.message:'&#10007; '+d.message,4000);
  }catch(e){
    closeModal();showToast('&#10007; Failed: '+e.message,4000);
  }
  btn.textContent=origLabel;btn.disabled=false;
}

poll();
polling=setInterval(poll,3000);
</script>
</body>
</html>
"""

# ---------------------------------------------------------------------------
# HTTP Server
# ---------------------------------------------------------------------------

PWA_MANIFEST = json.dumps({
    "name": "Harry Monitor",
    "short_name": "Harry",
    "start_url": "/",
    "display": "standalone",
    "background_color": "#080c16",
    "theme_color": "#080c16",
    "icons": [{
        "src": "data:image/svg+xml,<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 100 100'><text y='.9em' font-size='90'>🦞</text></svg>",
        "sizes": "any",
        "type": "image/svg+xml",
    }],
})


class MonitorHandler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/":
            self._html(DASHBOARD_HTML)
        elif self.path == "/manifest.json":
            self._json_raw(PWA_MANIFEST)
        elif self.path == "/api/status":
            self._json(get_all_data())
        else:
            self.send_error(404)

    def do_POST(self):
        if self.path == "/api/restart":
            self._json(restart_gateway())
        elif self.path == "/api/reset-session":
            self._json(reset_session())
        elif self.path == "/api/set-model":
            length = int(self.headers.get("Content-Length", 0))
            body = json.loads(self.rfile.read(length)) if length else {}
            self._json(set_model(body.get("model", "")))
        elif self.path == "/api/auto-reset":
            global _auto_reset_enabled
            length = int(self.headers.get("Content-Length", 0))
            body = json.loads(self.rfile.read(length)) if length else {}
            if "enabled" in body:
                _auto_reset_enabled = bool(body["enabled"])
            self._json({"success": True, "enabled": _auto_reset_enabled})
        else:
            self.send_error(404)

    def _html(self, content):
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.end_headers()
        self.wfile.write(content.encode())

    def _json(self, data):
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps(data).encode())

    def _json_raw(self, raw_json):
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(raw_json.encode())

    def log_message(self, fmt, *args):
        pass  # quiet


def main():
    server = http.server.HTTPServer(("127.0.0.1", PORT), MonitorHandler)
    # Start context watchdog
    wd = threading.Thread(target=_watchdog_loop, daemon=True)
    wd.start()
    print(f"\033[1;32m✦ Harry Monitor\033[0m  →  http://localhost:{PORT}")
    print(f"  Watching: {LOG_DIR}")
    print(f"  Auto-reset: ON (threshold {CONTEXT_RESET_THRESHOLD:,} tokens)")
    print(f"  Press Ctrl+C to stop\n")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nStopped.")
        server.server_close()


if __name__ == "__main__":
    main()
