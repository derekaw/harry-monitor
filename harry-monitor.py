#!/usr/bin/env python3
"""
OpenClaw Agent Dashboard — Multi-Agent Monitor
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
GATEWAY_CONFIG = Path.home() / ".openclaw/openclaw.json"
GATEWAY_SERVICE = "ai.openclaw.gateway"
CONTEXT_RESET_THRESHOLD = 25000  # tokens — auto-reset when context exceeds this

AGENTS = [
    {"id": "main",    "name": "Harry",   "emoji": "\U0001F99E"},
    {"id": "dez",     "name": "Helen",   "emoji": "\U0001F33A"},
    {"id": "hillary", "name": "Hillary", "emoji": "\U0001F50D"},
]

AGENTS_DIR = Path.home() / ".openclaw/agents"

# ---------------------------------------------------------------------------
# Auto-reset state — per agent
# ---------------------------------------------------------------------------
_auto_reset_state = {}
_auto_reset_lock = threading.Lock()

def _get_ar(agent_id):
    if agent_id not in _auto_reset_state:
        _auto_reset_state[agent_id] = {
            "enabled": agent_id == "main",  # only Harry on by default
            "last": None,
            "count": 0,
        }
    return _auto_reset_state[agent_id]

# ---------------------------------------------------------------------------
# Cache — per agent logs
# ---------------------------------------------------------------------------
_log_cache = {}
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


def _build_session_to_agent_map():
    """Build a map of sessionId -> agent_id from all agents' sessions.json."""
    mapping = {}
    for agent in AGENTS:
        aid = agent["id"]
        sessions_file = AGENTS_DIR / aid / "sessions" / "sessions.json"
        try:
            with open(sessions_file) as f:
                data = json.load(f)
            for key, val in data.items():
                sid = val.get("sessionId", "")
                if sid:
                    mapping[sid] = aid
        except Exception:
            pass
    return mapping


def _scan_session_files_for_agent():
    """Fallback: map sessionId to agent by checking which agent dir has the file."""
    mapping = {}
    for agent in AGENTS:
        aid = agent["id"]
        sessions_dir = AGENTS_DIR / aid / "sessions"
        if not sessions_dir.exists():
            continue
        for f in sessions_dir.iterdir():
            if f.suffix == ".jsonl" and not f.name.startswith("sessions"):
                sid = f.stem
                mapping[sid] = aid
    return mapping


def parse_all_logs():
    """Parse today's log and return per-agent stats."""
    global _log_cache, _log_cache_time, _log_cache_size

    log_file = LOG_DIR / f"openclaw-{datetime.now().strftime('%Y-%m-%d')}.log"
    empty_stats = lambda: {
        "stats": {"tool_calls": 0, "messages": 0, "warnings": 0, "errors": 0},
        "last_activity_time": None,
        "has_active_run": False,
    }

    if not log_file.exists():
        return {a["id"]: empty_stats() for a in AGENTS}

    file_size = log_file.stat().st_size
    now_ts = time_mod.time()
    if _log_cache and file_size == _log_cache_size and (now_ts - _log_cache_time) < 8:
        return _log_cache

    # Build session->agent mapping
    session_map = _build_session_to_agent_map()
    file_map = _scan_session_files_for_agent()

    # runId -> agent_id
    run_to_agent = {}
    # Per-agent accumulators
    agent_data = {a["id"]: {
        "tool_calls": 0, "messages": 0, "warnings": 0, "errors": 0,
        "last_activity": None, "active_runs": set(),
    } for a in AGENTS}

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
            sub = entry.get("0", "")

            # Determine agent from subsystem field (e.g. "[agent:nested] session=agent:dez:main ...")
            sub_agent = None
            if isinstance(sub, str):
                m = re.search(r'session=agent:(\w+):', sub)
                if m:
                    sub_agent = m.group(1)

            # Map embedded run starts to agents via sessionId
            if isinstance(msg, str) and "embedded run start:" in msg:
                rm = re.search(r"runId=(\S+)", msg)
                sm = re.search(r"sessionId=(\S+)", msg)
                if rm and sm:
                    run_id = rm.group(1)
                    sess_id = sm.group(1)
                    agent_id = session_map.get(sess_id) or file_map.get(sess_id) or "main"
                    run_to_agent[run_id] = agent_id

            if isinstance(msg, str) and "embedded run done:" in msg:
                rm = re.search(r"runId=(\S+)", msg)
                if rm:
                    run_id = rm.group(1)
                    agent_id = run_to_agent.get(run_id, "main")
                    agent_data[agent_id]["active_runs"].discard(run_id)
                    try:
                        ts = datetime.fromisoformat(ts_str.replace("Z", "+00:00"))
                        prev = agent_data[agent_id]["last_activity"]
                        if not prev or ts > prev:
                            agent_data[agent_id]["last_activity"] = ts
                    except Exception:
                        pass

            # Count warnings/errors — attribute to agent from subsystem or run context
            if level == "WARN":
                aid = sub_agent or "main"
                if aid in agent_data:
                    agent_data[aid]["warnings"] += 1
            elif level in ("ERROR", "FATAL"):
                aid = sub_agent or "main"
                if aid in agent_data:
                    agent_data[aid]["errors"] += 1

            # Tool calls
            if isinstance(msg, str) and "embedded run tool start:" in msg:
                rm = re.search(r"runId=(\S+)", msg)
                tm = re.search(r"tool=(\w+)", msg)
                if rm and tm:
                    run_id = rm.group(1)
                    tool_name = tm.group(1)
                    agent_id = run_to_agent.get(run_id, "main")
                    agent_data[agent_id]["tool_calls"] += 1
                    if tool_name == "message":
                        agent_data[agent_id]["messages"] += 1
                    try:
                        ts = datetime.fromisoformat(ts_str.replace("Z", "+00:00"))
                        prev = agent_data[agent_id]["last_activity"]
                        if not prev or ts > prev:
                            agent_data[agent_id]["last_activity"] = ts
                    except Exception:
                        pass

            # Track active runs
            if isinstance(msg, str) and "embedded run start:" in msg and "tool" not in msg:
                rm = re.search(r"runId=(\S+)", msg)
                if rm:
                    run_id = rm.group(1)
                    agent_id = run_to_agent.get(run_id, "main")
                    agent_data[agent_id]["active_runs"].add(run_id)
                    try:
                        ts = datetime.fromisoformat(ts_str.replace("Z", "+00:00"))
                        prev = agent_data[agent_id]["last_activity"]
                        if not prev or ts > prev:
                            agent_data[agent_id]["last_activity"] = ts
                    except Exception:
                        pass

    result = {}
    for a in AGENTS:
        aid = a["id"]
        d = agent_data[aid]
        result[aid] = {
            "stats": {
                "tool_calls": d["tool_calls"],
                "messages": d["messages"],
                "warnings": d["warnings"],
                "errors": d["errors"],
            },
            "last_activity_time": d["last_activity"].isoformat() if d["last_activity"] else None,
            "has_active_run": len(d["active_runs"]) > 0,
        }

    _log_cache = result
    _log_cache_time = now_ts
    _log_cache_size = file_size
    return result


def get_auth_status(agent_id):
    auth_file = AGENTS_DIR / agent_id / "agent" / "auth-profiles.json"
    try:
        with open(auth_file) as f:
            data = json.load(f)
        usage = data.get("usageStats", {})
        for name, profile in data.get("profiles", {}).items():
            stats = usage.get(name, {})
            cooldown = stats.get("cooldownUntil")
            if cooldown and cooldown > time_mod.time() * 1000:
                return "cooldown"
        return "ok"
    except Exception:
        return "unknown"


def detect_state(proc_running, last_activity_iso, has_active_run):
    if not proc_running:
        return "dead"
    if has_active_run:
        return "thinking"
    if not last_activity_iso:
        return "idle"
    try:
        last = datetime.fromisoformat(last_activity_iso)
        delta = (datetime.now(timezone.utc) - last).total_seconds()
        if delta < 60:
            return "thinking"
        if delta > 600:
            return "idle"
        return "idle"
    except Exception:
        return "idle"


def get_context_usage(agent_id):
    sessions_dir = AGENTS_DIR / agent_id / "sessions"
    sessions_meta = sessions_dir / "sessions.json"
    try:
        with open(sessions_meta) as f:
            data = json.load(f)
        main_key = f"agent:{agent_id}:main"
        main = data.get(main_key, {})
        context_max = main.get("contextTokens", 0)
        session_id = main.get("sessionId", "")
        model = main.get("model", "unknown")
        if not session_id or not context_max:
            return {"used": 0, "max": context_max or 0, "pct": 0, "model": model}
        session_file = sessions_dir / f"{session_id}.jsonl"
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
        alias = cfg["agents"]["defaults"].get("models", {}).get(model_id, {}).get("alias", "")
        name = alias or model_id.split("/")[-1]
        return {"success": True, "message": f"Switched to {name}"}
    except Exception as e:
        return {"success": False, "message": str(e)}


def get_all_data():
    proc = get_process_info()
    all_logs = parse_all_logs()
    models = get_models()

    agents_data = []
    for agent in AGENTS:
        aid = agent["id"]
        logs = all_logs.get(aid, {"stats": {"tool_calls": 0, "messages": 0, "warnings": 0, "errors": 0}, "last_activity_time": None, "has_active_run": False})
        context = get_context_usage(aid)
        auth = get_auth_status(aid)
        state = detect_state(proc.get("running"), logs["last_activity_time"], logs["has_active_run"])
        ar = _get_ar(aid)
        agents_data.append({
            "id": aid,
            "name": agent["name"],
            "emoji": agent["emoji"],
            "state": state,
            "auth": auth,
            "context": context,
            "stats": logs["stats"],
            "auto_reset": {
                "enabled": ar["enabled"],
                "threshold": CONTEXT_RESET_THRESHOLD,
                "last": ar["last"],
                "count": ar["count"],
            },
        })

    return {
        "gateway": {
            "running": proc.get("running", False),
            "cpu": proc.get("cpu", 0),
            "memory_mb": proc.get("memory_mb", 0),
            "uptime": proc.get("uptime", ""),
        },
        "agents": agents_data,
        "models": models,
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
            _log_cache = {}
            return {"success": True, "message": "Gateway restarting\u2026"}
        return {"success": False, "message": r.stderr.strip() or "Restart failed"}
    except Exception as e:
        return {"success": False, "message": str(e)}


def reset_session(agent_id):
    sessions_dir = AGENTS_DIR / agent_id / "sessions"
    sessions_meta = sessions_dir / "sessions.json"
    try:
        with open(sessions_meta) as f:
            data = json.load(f)
        main_key = f"agent:{agent_id}:main"
        main = data.get(main_key, {})
        session_id = main.get("sessionId", "")
        if not session_id:
            return {"success": False, "message": f"No active session for {agent_id}"}
        session_file = sessions_dir / f"{session_id}.jsonl"
        if not session_file.exists():
            return {"success": False, "message": f"Session file not found: {session_id}"}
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
        _log_cache = {}
        return {"success": True, "message": f"Session reset \u2014 backed up to {bak.name}"}
    except Exception as e:
        return {"success": False, "message": str(e)}


def _watchdog_tick():
    """Check context usage for all agents and auto-reset if over threshold."""
    for agent in AGENTS:
        aid = agent["id"]
        ar = _get_ar(aid)
        if not ar["enabled"]:
            continue
        try:
            ctx = get_context_usage(aid)
            used = ctx.get("used", 0)
            if used < CONTEXT_RESET_THRESHOLD:
                continue
            # Only reset when idle
            proc = get_process_info()
            all_logs = parse_all_logs()
            logs = all_logs.get(aid, {})
            if logs.get("has_active_run"):
                continue
            state = detect_state(proc.get("running"), logs.get("last_activity_time"), logs.get("has_active_run", False))
            if state not in ("idle",):
                continue
            with _auto_reset_lock:
                result = reset_session(aid)
                if result.get("success"):
                    ar["last"] = datetime.now().astimezone().isoformat()
                    ar["count"] += 1
                    print(f"[auto-reset] {agent['name']}: context was {used:,} tokens (threshold {CONTEXT_RESET_THRESHOLD:,}) \u2014 session reset #{ar['count']}")
        except Exception as e:
            print(f"[auto-reset] {agent['name']}: error: {e}")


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
<title>Agent Dashboard</title>
<link rel="icon" href="data:image/svg+xml,<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 100 100'><text y='.9em' font-size='90'>🦞</text></svg>">
<style>
*,*::before,*::after{box-sizing:border-box;margin:0;padding:0}
:root{
  --bg:#080c16;--surface:#0f1729;--surface2:#182038;--border:#1e2d48;
  --text:#ffffff;--text2:#e2e8f0;--dim:#94a7be;
  --green:#4ade80;--green-g:rgba(74,222,128,.4);
  --amber:#fbbf24;--amber-g:rgba(251,191,36,.4);
  --red:#f87171;--red-g:rgba(248,113,113,.4);
  --indigo:#a5b4fc;
}
body{background:var(--bg);color:var(--text);font-family:-apple-system,BlinkMacSystemFont,"SF Pro Display",system-ui,sans-serif;min-height:100vh;min-height:100dvh;padding:16px 24px;line-height:1.4;font-size:15px}
.dash{max-width:1400px;width:100%;margin:0 auto;display:flex;flex-direction:column}

/* ---- header ---- */
header{display:flex;justify-content:space-between;align-items:center;padding-bottom:16px;border-bottom:1px solid var(--border);margin-bottom:16px;gap:12px;flex-shrink:0}
.hdr-left{display:flex;align-items:center;gap:10px;min-width:0}
.gw-dot{width:12px;height:12px;border-radius:50%;flex-shrink:0;transition:background .4s,box-shadow .4s}
.gw-dot.up{background:var(--green);box-shadow:0 0 8px var(--green-g)}
.gw-dot.down{background:var(--red);box-shadow:0 0 8px var(--red-g)}
.hdr-title{font-size:19px;font-weight:600;color:var(--text2);white-space:nowrap}
.hdr-meta{font-family:"SF Mono",SFMono-Regular,Menlo,monospace;font-size:15px;color:var(--dim);white-space:nowrap}
.hdr-right{display:flex;align-items:center;gap:10px;flex-shrink:0}
.hdr-btn{background:transparent;border:1.5px solid var(--border);color:var(--text2);padding:7px 18px;border-radius:6px;font-size:15px;cursor:pointer;transition:all .2s;font-weight:500;white-space:nowrap}
.hdr-btn:hover{border-color:var(--text2);background:rgba(255,255,255,.05)}
.hdr-btn.danger:hover{border-color:var(--red);color:var(--red);background:rgba(248,113,113,.1)}

/* ---- model picker ---- */
.model-picker{position:relative;display:inline-flex}
.model-trigger{background:none;border:none;color:var(--dim);font-size:15px;font-family:"SF Mono",monospace;cursor:pointer;display:flex;align-items:center;gap:5px;padding:2px 0;transition:color .2s}
.model-trigger:hover{color:var(--text2)}
.model-trigger svg{opacity:.5;transition:transform .2s,opacity .2s}
.model-trigger.open svg{transform:rotate(180deg);opacity:.8}
.model-dropdown{display:none;position:absolute;top:100%;right:0;margin-top:6px;background:var(--surface2);border:1px solid var(--border);border-radius:10px;padding:10px;min-width:340px;max-height:400px;overflow-y:auto;z-index:50;box-shadow:0 12px 40px rgba(0,0,0,.5);scrollbar-width:thin;scrollbar-color:var(--border) transparent}
.model-dropdown.open{display:block}
.models-group{margin-bottom:6px}.models-group:last-child{margin-bottom:0}
.models-group-label{font-size:9px;color:var(--dim);text-transform:uppercase;letter-spacing:.1em;margin-bottom:3px;font-weight:700;padding:0 4px}
.model-option{display:flex;align-items:center;justify-content:space-between;padding:6px 8px;border-radius:6px;cursor:pointer;transition:all .15s;margin-bottom:1px}
.model-option:hover{background:rgba(255,255,255,.05)}
.model-option.active{background:rgba(74,222,128,.08)}
.model-option .mo-left{display:flex;flex-direction:column}
.model-option .mo-alias{font-size:12px;font-weight:600;color:var(--text2)}
.model-option.active .mo-alias{color:var(--green)}
.model-option .mo-id{font-size:9px;color:var(--dim);font-family:"SF Mono",monospace}
.model-option.active .mo-id{color:rgba(74,222,128,.5)}
.model-option .mo-badge{font-size:8px;padding:2px 5px;border-radius:99px;font-weight:600;text-transform:uppercase;letter-spacing:.04em;flex-shrink:0}
.mo-badge.fb{background:rgba(160,180,204,.1);color:var(--dim)}
.mo-badge.primary{background:rgba(74,222,128,.15);color:var(--green)}

/* ---- 3-column grid ---- */
.agents-grid{display:grid;grid-template-columns:repeat(3,1fr);gap:20px}
.agent-col{background:var(--surface);border:1px solid var(--border);border-radius:16px;padding:24px;display:flex;flex-direction:column;align-items:center}

/* agent header */
.agent-hdr{display:flex;align-items:center;gap:10px;margin-bottom:6px;width:100%}
.agent-dot{width:12px;height:12px;border-radius:50%;flex-shrink:0;transition:background .4s,box-shadow .4s}
.agent-dot.thinking{background:var(--green);box-shadow:0 0 0 0 var(--green-g);animation:pulse 2s infinite}
.agent-dot.idle{background:var(--green);box-shadow:0 0 6px var(--green-g)}
.agent-dot.dead{background:var(--red);box-shadow:0 0 6px var(--red-g)}
@keyframes pulse{0%,100%{box-shadow:0 0 0 0 var(--green-g)}50%{box-shadow:0 0 0 12px transparent}}
.agent-name{font-size:28px;font-weight:700;letter-spacing:-.01em}
.agent-state{font-size:16px;font-weight:600;text-transform:uppercase;letter-spacing:.06em;margin-left:auto}
.agent-state.thinking{color:var(--green)}.agent-state.idle{color:var(--dim)}.agent-state.dead{color:var(--red)}
.agent-model{font-size:15px;color:var(--dim);font-family:"SF Mono",monospace;margin-bottom:14px;width:100%}

/* context gauge — the hero element */
.gauge-wrap{display:flex;flex-direction:column;align-items:center;margin:10px 0 14px}
.gauge-svg{width:220px;height:220px}
.gauge-bg{fill:none;stroke:var(--border);stroke-width:9;stroke-linecap:round}
.gauge-fill{fill:none;stroke-width:9;stroke-linecap:round;transition:stroke-dashoffset .8s cubic-bezier(.4,0,.2,1),stroke .5s}
.gauge-threshold{fill:none;stroke:var(--amber);stroke-width:2;stroke-linecap:round;opacity:.5}
.gauge-text{fill:var(--text);font-size:32px;font-weight:700;font-family:"SF Mono",monospace}
.gauge-unit{fill:var(--dim);font-size:13px;text-transform:uppercase;letter-spacing:.08em}
.gauge-label{font-size:18px;color:var(--text2);margin-top:6px;font-weight:600}
.gauge-sub{font-size:15px;color:var(--dim);margin-top:3px;font-family:"SF Mono",monospace}

/* stats compact row */
.stats-compact{display:flex;gap:36px;justify-content:center;width:100%;margin:40px 0 16px;padding:16px 24px;background:var(--bg);border-radius:10px}
.sc-item{display:flex;flex-direction:column;align-items:center;gap:3px}
.sc-label{font-size:15px;color:var(--dim)}
.sc-val{font-size:36px;font-weight:700;font-family:"SF Mono",monospace}
.sc-val.warn{color:var(--amber)}
.sc-val.bad{color:var(--red)}

/* auto-reset + reset btn */
.agent-footer{width:100%;margin-top:auto;display:flex;align-items:center;gap:8px;justify-content:space-between}
.ar-toggle{display:flex;align-items:center;gap:8px;cursor:pointer;font-size:15px;color:var(--dim);white-space:nowrap;user-select:none}
.ar-toggle:hover{color:var(--text2)}
.ar-switch{width:38px;height:21px;border-radius:99px;background:var(--border);position:relative;transition:background .2s;flex-shrink:0}
.ar-switch::after{content:'';position:absolute;top:2px;left:2px;width:17px;height:17px;border-radius:50%;background:var(--dim);transition:transform .2s,background .2s}
.ar-switch.on{background:rgba(74,222,128,.35)}
.ar-switch.on::after{transform:translateX(17px);background:var(--green)}
.ar-info{font-size:14px;color:var(--dim);font-family:"SF Mono",monospace}
.reset-btn{background:transparent;border:1px solid var(--border);color:var(--dim);padding:7px 16px;border-radius:6px;font-size:15px;cursor:pointer;transition:all .2s;white-space:nowrap}
.reset-btn:hover{border-color:var(--amber);color:var(--amber);background:rgba(251,191,36,.08)}

/* modal */
.modal-overlay{position:fixed;inset:0;background:rgba(0,0,0,.7);display:none;justify-content:center;align-items:center;z-index:100;backdrop-filter:blur(4px)}
.modal-overlay.open{display:flex}
.modal{background:var(--surface2);border:1px solid var(--border);border-radius:12px;padding:24px;max-width:360px;width:90%;text-align:center}
.modal h2{font-size:18px;margin-bottom:8px}.modal p{color:var(--text2);font-size:15px;margin-bottom:18px}
.modal-btns{display:flex;gap:10px;justify-content:center}
.btn{padding:8px 20px;border-radius:6px;font-size:14px;font-weight:500;cursor:pointer;border:none;transition:all .2s}
.btn-cancel{background:var(--surface);color:var(--text2)}.btn-cancel:hover{background:var(--border)}
.btn-danger{background:var(--red);color:white}.btn-danger:hover{opacity:.85}
.toast{position:fixed;bottom:24px;left:50%;transform:translateX(-50%);background:var(--surface2);border:1px solid var(--border);padding:10px 22px;border-radius:8px;font-size:14px;display:none;z-index:101;box-shadow:0 8px 32px rgba(0,0,0,.5)}
.toast.show{display:block}
.conn-err{background:rgba(248,113,113,.12);border:1px solid rgba(248,113,113,.35);color:var(--red);padding:8px 14px;border-radius:6px;font-size:14px;text-align:center;margin-bottom:8px;display:none}
.conn-err.show{display:block}
</style>
</head>
<body>
<div class="dash">
  <div class="conn-err" id="conn-err">Dashboard disconnected — is the monitor still running?</div>
  <header>
    <div class="hdr-left">
      <div class="gw-dot" id="gw-dot"></div>
      <span class="hdr-title">Gateway</span>
      <span class="hdr-meta" id="gw-meta"></span>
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
      <button class="hdr-btn" onclick="confirmReset()">Reset</button>
      <button class="hdr-btn danger" onclick="confirmReboot()">Reboot</button>
    </div>
  </header>

  <div class="agents-grid" id="agents-grid">
    <!-- populated by JS -->
  </div>
</div>

<div class="modal-overlay" id="modal" onclick="closeModal()">
  <div class="modal" onclick="event.stopPropagation()">
    <h2 id="modal-title">Confirm</h2>
    <p id="modal-desc"></p>
    <div class="modal-btns">
      <button class="btn btn-cancel" onclick="closeModal()">Cancel</button>
      <button class="btn btn-danger" id="confirm-btn" onclick="modalAction()">Confirm</button>
    </div>
  </div>
</div>
<div class="toast" id="toast"></div>

<script>
const ARC=212.06;
let polling;
let _prevArCounts={};
let _resetAgent=null; // for the reset modal

function $(id){return document.getElementById(id)}

/* ---- gauge helpers ---- */
function gaugeColor(pct){
  if(pct<50)return'#4ade80';if(pct<80)return'#fbbf24';return'#f87171';
}
function fmtK(n){return n>=1000?(n/1000).toFixed(0)+'k':n.toString()}

function buildAgentHTML(agent){
  return`<div class="agent-col" id="col-${agent.id}">
    <div class="agent-hdr">
      <div class="agent-dot" id="dot-${agent.id}"></div>
      <span class="agent-name">${agent.name}</span>
      <span class="agent-state" id="state-${agent.id}">…</span>
    </div>
    <div class="agent-model" id="model-${agent.id}">…</div>
    <div class="gauge-wrap">
      <svg class="gauge-svg" viewBox="0 0 120 120">
        <circle class="gauge-bg" cx="60" cy="60" r="45" stroke-dasharray="212.06 282.74" transform="rotate(135 60 60)"/>
        <circle class="gauge-threshold" id="thresh-${agent.id}" cx="60" cy="60" r="45" stroke-dasharray="4 278.74" stroke-dashoffset="0" transform="rotate(135 60 60)"/>
        <circle class="gauge-fill" id="arc-${agent.id}" cx="60" cy="60" r="45" stroke-dasharray="212.06 282.74" stroke-dashoffset="212.06" transform="rotate(135 60 60)"/>
        <text class="gauge-text" id="val-${agent.id}" x="60" y="54" text-anchor="middle" dominant-baseline="middle">—</text>
        <text class="gauge-unit" x="60" y="72" text-anchor="middle">%</text>
      </svg>
      <div class="gauge-label">Context</div>
      <div class="gauge-sub" id="ctx-sub-${agent.id}"></div>
    </div>
    <div class="stats-compact" id="stats-${agent.id}">
      <div class="sc-item"><span class="sc-val" id="st-warns-${agent.id}">—</span><span class="sc-label">Warnings</span></div>
      <div class="sc-item"><span class="sc-val" id="st-errs-${agent.id}">—</span><span class="sc-label">Errors</span></div>
    </div>
    <div class="agent-footer">
      <div style="display:flex;align-items:center;gap:6px">
        <div class="ar-toggle" onclick="toggleAutoReset('${agent.id}')" title="Auto-reset when context exceeds threshold">
          <div class="ar-switch" id="ar-sw-${agent.id}"></div>
          <span>Auto</span>
        </div>
        <span class="ar-info" id="ar-info-${agent.id}"></span>
      </div>
      <button class="reset-btn" onclick="confirmAgentReset('${agent.id}','${agent.name}')">Reset Session</button>
    </div>
  </div>`;
}

let _agents=[];
function initGrid(agents){
  _agents=agents;
  const grid=$('agents-grid');
  grid.innerHTML=agents.map(a=>buildAgentHTML(a)).join('');
}

function updateAgent(a){
  const dot=$('dot-'+a.id),state=$('state-'+a.id);
  if(!dot)return;
  dot.className='agent-dot '+a.state;
  const labels={thinking:'THINKING',idle:'IDLE',dead:'DEAD'};
  state.textContent=labels[a.state]||a.state;
  state.className='agent-state '+a.state;
  $('model-'+a.id).textContent=a.context.model||'—';

  // context gauge
  const arc=$('arc-'+a.id),val=$('val-'+a.id);
  const pct=Math.min(a.context.pct,100);
  arc.style.strokeDashoffset=ARC*(1-pct/100);
  arc.style.stroke=gaugeColor(pct);
  val.textContent=pct<10?pct.toFixed(1):Math.round(pct);
  $('ctx-sub-'+a.id).textContent=fmtK(a.context.used)+' / '+fmtK(a.context.max);

  // threshold tick
  if(a.context.max>0&&a.auto_reset){
    const thPct=Math.min(a.auto_reset.threshold/a.context.max,1);
    $('thresh-'+a.id).style.strokeDashoffset=ARC*(1-thPct);
  }

  // stats
  const s=a.stats;
  const we=$('st-warns-'+a.id);
  we.textContent=s.warnings.toLocaleString();
  we.className='sc-val'+(s.warnings>50?' warn':'');
  const ee=$('st-errs-'+a.id);
  ee.textContent=s.errors.toLocaleString();
  ee.className='sc-val'+(s.errors>0?' bad':'');

  // auto-reset
  if(a.auto_reset){
    const sw=$('ar-sw-'+a.id);
    sw.classList.toggle('on',a.auto_reset.enabled);
    const info=$('ar-info-'+a.id);
    if(a.auto_reset.last){
      const d=new Date(a.auto_reset.last);
      info.textContent='#'+a.auto_reset.count+' '+d.toLocaleTimeString([],{hour:'2-digit',minute:'2-digit'});
    }else{info.textContent='';}
    // toast on new reset
    const prev=_prevArCounts[a.id]||0;
    if(a.auto_reset.count>prev&&prev>0){
      showToast('&#8635; '+a.name+' auto-reset (context exceeded '+fmtK(a.auto_reset.threshold)+')',4000);
    }
    _prevArCounts[a.id]=a.auto_reset.count;
  }
}

/* ---- header ---- */
function updateGateway(gw){
  const dot=$('gw-dot');
  dot.className='gw-dot '+(gw.running?'up':'down');
  const parts=[];
  if(gw.running){
    if(gw.uptime)parts.push('Up '+gw.uptime);
    parts.push('CPU '+gw.cpu.toFixed(1)+'%');
    parts.push('MEM '+Math.round(gw.memory_mb)+'MB');
  }else{parts.push('DOWN');}
  $('gw-meta').textContent=parts.join('  ·  ');
}

/* ---- model picker ---- */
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
async function toggleAutoReset(agentId){
  try{
    const sw=$('ar-sw-'+agentId);
    const isOn=sw.classList.contains('on');
    const r=await fetch('/api/auto-reset',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({agent:agentId,enabled:!isOn})});
    const d=await r.json();
    sw.classList.toggle('on',d.enabled);
    showToast('Auto-reset '+(d.enabled?'enabled':'disabled')+' for '+agentId,2000);
  }catch(e){showToast('&#10007; '+e.message,3000)}
}

/* ---- polling ---- */
let _gridInit=false;
async function poll(){
  try{
    const r=await fetch('/api/status');
    const d=await r.json();
    if(!_gridInit&&d.agents){initGrid(d.agents);_gridInit=true;}
    updateGateway(d.gateway);
    if(d.agents)d.agents.forEach(a=>updateAgent(a));
    updateModels(d.models);
    $('conn-err').classList.remove('show');
  }catch(e){
    $('conn-err').classList.add('show');
  }
}

/* ---- modals ---- */
let pendingAction=null;
function openModal(title,desc,btnLabel,action){
  $('modal-title').textContent=title;
  $('modal-desc').textContent=desc;
  $('confirm-btn').textContent=btnLabel;
  pendingAction=action;
  $('modal').classList.add('open');
}
function confirmReboot(){openModal('Reboot Gateway?','This will restart the OpenClaw gateway process via launchctl.','Reboot','reboot')}
function confirmReset(){
  // Reset with agent picker - default to Harry
  _resetAgent='main';
  openModal('Reset Which Agent?','Choose an agent from its column, or reset Harry (main agent) now.','Reset Harry','reset');
}
function confirmAgentReset(agentId,name){
  _resetAgent=agentId;
  openModal('Reset '+name+'?','This will back up the current session file and restart with a clean context window.','Reset Session','reset');
}
function closeModal(){$('modal').classList.remove('open');pendingAction=null;_resetAgent=null;}
function showToast(msg,ms){const t=$('toast');t.innerHTML=msg;t.classList.add('show');setTimeout(()=>t.classList.remove('show'),ms||3000)}

async function modalAction(){
  const action=pendingAction;
  const btn=$('confirm-btn');
  const origLabel=btn.textContent;
  btn.textContent=action==='reset'?'Resetting…':'Rebooting…';btn.disabled=true;
  try{
    let url,opts={method:'POST'};
    if(action==='reset'){
      url='/api/reset-session';
      opts.headers={'Content-Type':'application/json'};
      opts.body=JSON.stringify({agent:_resetAgent||'main'});
    }else{
      url='/api/restart';
    }
    const r=await fetch(url,opts);
    const d=await r.json();
    closeModal();
    showToast(d.success?'&#10003; '+d.message:'&#10007; '+d.message,4000);
  }catch(e){
    closeModal();showToast('&#10007; Failed: '+e.message,4000);
  }
  btn.textContent=origLabel;btn.disabled=false;
}

/* ---- fullscreen ---- */
document.addEventListener('keydown',e=>{
  if(e.key==='f'&&!e.ctrlKey&&!e.metaKey&&!e.altKey&&e.target===document.body){
    if(!document.fullscreenElement&&!document.webkitFullscreenElement){
      const el=document.documentElement;
      (el.requestFullscreen||el.webkitRequestFullscreen).call(el);
    }else{
      (document.exitFullscreen||document.webkitExitFullscreen).call(document);
    }
  }
});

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
    "name": "Agent Dashboard",
    "short_name": "Agents",
    "start_url": "/",
    "display": "standalone",
    "background_color": "#080c16",
    "theme_color": "#080c16",
    "icons": [{
        "src": "data:image/svg+xml,<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 100 100'><text y='.9em' font-size='90'>\U0001F99E</text></svg>",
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
            length = int(self.headers.get("Content-Length", 0))
            body = json.loads(self.rfile.read(length)) if length else {}
            agent_id = body.get("agent", "main")
            # Validate agent_id
            valid = [a["id"] for a in AGENTS]
            if agent_id not in valid:
                self._json({"success": False, "message": f"Unknown agent: {agent_id}"})
                return
            self._json(reset_session(agent_id))
        elif self.path == "/api/set-model":
            length = int(self.headers.get("Content-Length", 0))
            body = json.loads(self.rfile.read(length)) if length else {}
            self._json(set_model(body.get("model", "")))
        elif self.path == "/api/auto-reset":
            length = int(self.headers.get("Content-Length", 0))
            body = json.loads(self.rfile.read(length)) if length else {}
            agent_id = body.get("agent", "main")
            ar = _get_ar(agent_id)
            if "enabled" in body:
                ar["enabled"] = bool(body["enabled"])
            self._json({"success": True, "enabled": ar["enabled"]})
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
    agent_names = ", ".join(a["name"] for a in AGENTS)
    print(f"\033[1;32m\u2726 Agent Dashboard\033[0m  \u2192  http://localhost:{PORT}")
    print(f"  Agents: {agent_names}")
    print(f"  Watching: {LOG_DIR}")
    print(f"  Auto-reset: Harry ON (threshold {CONTEXT_RESET_THRESHOLD:,} tokens)")
    print(f"  Press Ctrl+C to stop\n")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nStopped.")
        server.server_close()


if __name__ == "__main__":
    main()
