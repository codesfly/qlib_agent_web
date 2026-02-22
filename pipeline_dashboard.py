#!/usr/bin/env python3
import argparse
import json
import math
import re
import subprocess
from collections import Counter
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

BASE = Path('/home/jiumu/apps/rd-agent-freqtrade-integration')
CONT_DIR = BASE / 'runs' / 'continuous'
LAST_SUMMARY = CONT_DIR / 'last_run_summary.json'
STATE_PATH = CONT_DIR / 'state.json'
SCOUT_TOP = BASE / 'runs' / 'scout' / 'top_strategies.json'
VALID_OFFLINE = BASE / 'runs' / 'validation_suite_offline' / 'validation_report.json'
PRICEACTION_SUMMARY = BASE / 'runs' / 'priceaction_auto' / 'summary.json'
CRON_JOBS = Path('/home/jiumu/.openclaw/cron/jobs.json')

SERVICE_RD_LOOP = 'rd-optimize-qlib.service'
SERVICE_DASH = 'rd-pipeline-dashboard.service'
SERVICE_UI = 'rdagent-ui.service'


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def read_json(path: Path, default: Any = None) -> Any:
    try:
        return json.loads(path.read_text())
    except Exception:
        return default


def run(cmd: list[str]) -> tuple[int, str, str]:
    p = subprocess.run(cmd, text=True, capture_output=True)
    return p.returncode, (p.stdout or '').strip(), (p.stderr or '').strip()


def safe_num(v: Any) -> float | None:
    try:
        if v is None:
            return None
        x = float(v)
        if math.isfinite(x):
            return x
        return None
    except Exception:
        return None


def sanitize_json_obj(obj: Any) -> Any:
    if isinstance(obj, float):
        return obj if math.isfinite(obj) else None
    if isinstance(obj, dict):
        return {str(k): sanitize_json_obj(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [sanitize_json_obj(x) for x in obj]
    return obj


def systemd_unit(unit: str) -> dict[str, Any]:
    props = 'ActiveState,SubState,Result,MainPID,MemoryCurrent,CPUUsageNSec,StateChangeTimestamp'
    rc, out, err = run(['systemctl', '--user', 'show', unit, f'--property={props}'])
    if rc != 0:
        return {'unit': unit, 'ok': False, 'error': err or out or f'rc={rc}'}

    info = {'unit': unit, 'ok': True}
    for ln in out.splitlines():
        if '=' in ln:
            k, v = ln.split('=', 1)
            info[k] = v
    return info


def service_journal(unit: str, lines: int = 200) -> str:
    rc, out, _ = run(['journalctl', '--user', '-u', unit, '-n', str(lines), '--no-pager'])
    return out if rc == 0 else ''


def parse_cycle_progress(text: str) -> dict[str, Any]:
    lines = text.splitlines()

    scope_start = 0
    for i, ln in enumerate(lines):
        if ('Started rd-optimize-qlib.service' in ln) or ('开始持续优化策略' in ln):
            scope_start = i
    scope = '\n'.join(lines[scope_start:]) if lines else text

    starts = [int(x) for x in re.findall(r'===\s*执行优化周期\s*(\d+)\s*===', scope)]
    dones = [int(x) for x in re.findall(r'周期\s*(\d+)\s*结果:', scope)]
    maxs = [int(x) for x in re.findall(r'最大周期数:\s*(\d+)', scope)]

    current = starts[-1] if starts else 0
    completed = dones[-1] if dones else 0
    max_cycle = maxs[-1] if maxs else max(current, completed, 0)

    finished = ('优化完成总结' in scope) or ('Consumed ' in scope and 'memory peak' in scope and completed > 0)
    if current > completed:
        finished = False

    return {
        'current_cycle': current,
        'completed_cycle': completed,
        'max_cycle': max_cycle,
        'finished': finished,
    }


def parse_live_iteration(run_dir: Path) -> dict[str, Any]:
    log = run_dir / 'iterate.log'
    if not log.exists():
        return {'active': False, 'runId': run_dir.name}

    try:
        lines = log.read_text(errors='ignore').splitlines()
    except Exception:
        lines = []

    text = '\n'.join(lines[-500:])
    starts = re.findall(r'Iteration start:\s*(\d+)/(\d+)', text)
    dones = re.findall(r'Iteration done:\s*(\d+)/(\d+)\s+ok=(True|False)\s+score=([-+0-9.eE]+)', text)

    cur_iter = int(starts[-1][0]) if starts else 0
    total_iter = int(starts[-1][1]) if starts else 0
    done_iter = int(dones[-1][0]) if dones else 0

    last_score = None
    if dones:
        try:
            last_score = float(dones[-1][3])
        except Exception:
            last_score = None

    tail = '\n'.join(lines[-40:])
    stage = 'idle'
    if 'LLM call start' in tail:
        stage = 'llm'
    if 'Backtest start' in tail:
        stage = 'backtest'
    if 'Iteration done' in tail and done_iter >= cur_iter > 0:
        stage = 'post-iter'

    return {
        'active': not (run_dir / 'run_summary.json').exists(),
        'runId': run_dir.name,
        'currentIter': cur_iter,
        'totalIter': total_iter,
        'doneIter': done_iter,
        'stage': stage,
        'lastScore': last_score,
        'lastLine': lines[-1] if lines else '',
    }


def live_progress() -> dict[str, Any]:
    if not CONT_DIR.exists():
        return {'active': False}

    run_dirs = [d for d in CONT_DIR.iterdir() if d.is_dir() and (d / 'iterate.log').exists()]
    run_dirs.sort(key=lambda p: p.name, reverse=True)

    for d in run_dirs:
        if not (d / 'run_summary.json').exists():
            return parse_live_iteration(d)

    return {'active': False}


def list_runs(limit: int = 300) -> list[dict[str, Any]]:
    if not CONT_DIR.exists():
        return []

    run_dirs = [d for d in CONT_DIR.iterdir() if d.is_dir() and (d / 'run_summary.json').exists()]
    run_dirs.sort(key=lambda p: p.name, reverse=True)

    rows: list[dict[str, Any]] = []
    for d in run_dirs[:max(1, limit)]:
        rs = read_json(d / 'run_summary.json', default={}) or {}
        scores = rs.get('scores') or {}
        val = rs.get('validation') or {}
        seed = rs.get('seed') or {}
        cand = seed.get('candidate') or {}
        promo = rs.get('promotion') or {}
        deploy = rs.get('deploy') or {}

        rows.append({
            'runId': rs.get('runId') or d.name,
            'status': rs.get('status') or 'unknown',
            'startedAt': rs.get('startedAt'),
            'finishedAt': rs.get('finishedAt'),
            'scoreSource': scores.get('source'),
            'candidateScore': scores.get('currentCandidate'),
            'previousBest': scores.get('previousBest'),
            'improved': scores.get('improved'),
            'priceactionScore': scores.get('priceaction'),
            'qlibScore': scores.get('qlib'),
            'validationReco': ((val.get('evaluation') or {}).get('recommendation')),
            'validationGates': ((val.get('evaluation') or {}).get('gates')),
            'seedMethod': seed.get('method'),
            'seedRepo': cand.get('repo'),
            'seedPath': cand.get('path'),
            'promoted': promo.get('promoted'),
            'deployed': deploy.get('active'),
            'runDir': str(d),
        })
    return rows


def aggregate_runs(runs: list[dict[str, Any]]) -> dict[str, Any]:
    if not runs:
        return {
            'count': 0,
            'improved_count': 0,
            'best_candidate_score': None,
            'validation_reco_count': {},
            'seed_repo_top': [],
        }

    improved_count = sum(1 for r in runs if r.get('improved') is True)
    cand_scores = [(safe_num(r.get('candidateScore')), r.get('runId')) for r in runs]
    cand_scores = [x for x in cand_scores if x[0] is not None]
    best = max(cand_scores, key=lambda x: x[0]) if cand_scores else (None, None)

    reco_counter = Counter([(r.get('validationReco') or 'N/A') for r in runs])
    seed_counter = Counter([(r.get('seedRepo') or 'N/A') for r in runs])

    return {
        'count': len(runs),
        'improved_count': improved_count,
        'best_candidate_score': best[0],
        'best_run_id': best[1],
        'validation_reco_count': dict(reco_counter),
        'seed_repo_top': seed_counter.most_common(8),
    }


def cron_jobs_summary() -> list[dict[str, Any]]:
    data = read_json(CRON_JOBS, default={}) or {}
    jobs = data.get('jobs') if isinstance(data, dict) else None
    if not isinstance(jobs, list):
        return []

    out = []
    for j in jobs[:50]:
        st = j.get('state') or {}
        out.append({
            'id': j.get('id'),
            'name': j.get('name'),
            'enabled': j.get('enabled'),
            'lastStatus': st.get('lastStatus'),
            'lastRunAtMs': st.get('lastRunAtMs'),
            'nextRunAtMs': st.get('nextRunAtMs'),
            'consecutiveErrors': st.get('consecutiveErrors'),
        })
    return out


def build_status(limit: int = 300) -> dict[str, Any]:
    runs = list_runs(limit=limit)
    agg = aggregate_runs(runs)
    jlog = service_journal(SERVICE_RD_LOOP, lines=400)
    progress = parse_cycle_progress(jlog)
    live = live_progress()
    if live.get('active'):
        progress['finished'] = False

    return {
        'time': now_iso(),
        'services': {
            'rd_optimize_qlib': systemd_unit(SERVICE_RD_LOOP),
            'rd_dashboard': systemd_unit(SERVICE_DASH),
            'rdagent_ui': systemd_unit(SERVICE_UI),
        },
        'progress': progress,
        'live': live,
        'continuous': {
            'state': read_json(STATE_PATH, default={}) or {},
            'lastSummary': read_json(LAST_SUMMARY, default={}) or {},
            'aggregates': agg,
        },
        'scout': read_json(SCOUT_TOP, default={}) or {},
        'validation_offline': read_json(VALID_OFFLINE, default={}) or {},
        'priceaction': read_json(PRICEACTION_SUMMARY, default={}) or {},
        'cron': cron_jobs_summary(),
    }


def get_run(run_id: str) -> dict[str, Any] | None:
    if not run_id:
        return None
    p = CONT_DIR / run_id / 'run_summary.json'
    if not p.exists():
        return None
    return read_json(p, default={}) or {}


def tail_text(path: Path, max_lines: int = 220) -> str:
    if not path.exists():
        return ''
    try:
        lines = path.read_text(errors='ignore').splitlines()
        return '\n'.join(lines[-max(1, max_lines):])
    except Exception:
        return ''


HTML = """<!doctype html>
<html lang='zh-CN'>
<head>
  <meta charset='utf-8'>
  <meta name='viewport' content='width=device-width, initial-scale=1'>
  <title>RD Pipeline Dashboard</title>
  <script src='https://cdn.tailwindcss.com'></script>
  <style>
    /* 优化暗黑模式滚动条 */
    ::-webkit-scrollbar { width: 6px; height: 6px; }
    ::-webkit-scrollbar-track { background: transparent; }
    ::-webkit-scrollbar-thumb { background: #334155; border-radius: 3px; }
    ::-webkit-scrollbar-thumb:hover { background: #475569; }
    
    /* 移除原生 select 下拉箭头的丑陋底色 */
    select { -webkit-appearance: none; -moz-appearance: none; appearance: none; background-image: url("data:image/svg+xml;charset=UTF-8,%3csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 24 24' fill='none' stroke='%2394a3b8' stroke-width='2' stroke-linecap='round' stroke-linejoin='round'%3e%3cpolyline points='6 9 12 15 18 9'%3e%3c/polyline%3e%3c/svg%3e"); background-repeat: no-repeat; background-position: right 0.5rem center; background-size: 1em; padding-right: 2rem; }
  </style>
</head>
<body class='bg-slate-950 text-slate-300 min-h-screen font-sans antialiased selection:bg-blue-500/30'>
  <div class='max-w-[1800px] mx-auto p-4 md:p-6 space-y-5'>
    
    <header class='bg-slate-900 border border-slate-800 rounded-xl p-5 shadow-lg shadow-black/20 flex flex-col lg:flex-row lg:items-center lg:justify-between gap-4'>
      <div>
        <h1 class='text-2xl md:text-3xl font-bold tracking-tight text-white'>RD Pipeline Dashboard</h1>
        <p class='text-sm text-slate-500 mt-1 uppercase tracking-widest font-mono'>Quant & Strategy Optimization Terminal</p>
      </div>
      <div class='flex flex-wrap items-center gap-3'>
        <span id='badgeTime' class='inline-flex items-center rounded bg-slate-800/50 border border-slate-700/50 px-3 py-1 text-xs font-mono text-slate-400'>更新时间 -</span>
        <span id='badgeSvc' class='inline-flex items-center rounded border px-3 py-1 text-xs font-mono bg-slate-800 border-slate-700 text-slate-400'>服务 -</span>
        <button id='btnRefresh' type='button' class='rounded bg-blue-600/10 border border-blue-500/30 px-4 py-1.5 text-sm font-mono text-blue-400 hover:bg-blue-600/20 hover:text-blue-300 transition-all focus:outline-none focus:ring-2 focus:ring-blue-500/50'>REFRESH</button>
      </div>
    </header>

    <div id='errorBox' class='hidden rounded-lg border border-rose-500/30 bg-rose-500/10 px-4 py-3 text-sm text-rose-400 font-mono'></div>

    <section class='grid grid-cols-2 md:grid-cols-3 xl:grid-cols-6 gap-4'>
      <div class='bg-slate-900 border border-slate-800 rounded-xl p-4 shadow-lg shadow-black/10 hover:border-slate-700 transition-colors'>
        <p class='text-[10px] uppercase tracking-widest text-slate-500 font-semibold'>Total Runs</p>
        <p id='kRuns' class='mt-2 text-3xl font-bold text-white font-mono'>-</p>
        <p id='kRunsSub' class='text-xs text-emerald-400/80 mt-1 font-mono'>-</p>
      </div>
      <div class='bg-slate-900 border border-slate-800 rounded-xl p-4 shadow-lg shadow-black/10 hover:border-slate-700 transition-colors'>
        <p class='text-[10px] uppercase tracking-widest text-slate-500 font-semibold'>Best Candidate</p>
        <p id='kBest' class='mt-2 text-3xl font-bold text-emerald-400 font-mono'>-</p>
        <p id='kBestRun' class='text-xs text-slate-500 mt-1 truncate font-mono'>-</p>
      </div>
      <div class='bg-slate-900 border border-slate-800 rounded-xl p-4 shadow-lg shadow-black/10 hover:border-slate-700 transition-colors'>
        <p class='text-[10px] uppercase tracking-widest text-slate-500 font-semibold'>Latest Cand</p>
        <p id='kLast' class='mt-2 text-3xl font-bold text-white font-mono'>-</p>
        <p id='kLastSub' class='text-xs text-slate-500 mt-1 truncate font-mono'>-</p>
      </div>
      <div class='bg-slate-900 border border-slate-800 rounded-xl p-4 shadow-lg shadow-black/10 hover:border-slate-700 transition-colors'>
        <p class='text-[10px] uppercase tracking-widest text-slate-500 font-semibold'>Validation Dist</p>
        <p id='kReco' class='text-[11px] mt-3 leading-relaxed text-slate-400 font-mono'>-</p>
      </div>
      <div class='bg-slate-900 border border-slate-800 rounded-xl p-4 shadow-lg shadow-black/10 hover:border-slate-700 transition-colors'>
        <p class='text-[10px] uppercase tracking-widest text-slate-500 font-semibold'>Top Seed Repo</p>
        <p id='kSeed' class='text-[11px] mt-3 leading-relaxed text-slate-400 break-all font-mono'>-</p>
      </div>
      <div class='bg-slate-900 border border-slate-800 rounded-xl p-4 shadow-lg shadow-black/10 hover:border-slate-700 transition-colors flex flex-col justify-between'>
        <div>
          <p class='text-[10px] uppercase tracking-widest text-slate-500 font-semibold'>Cycle Progress</p>
          <p class='mt-2 text-sm font-mono text-slate-300'><span id='cycleText'>-/-</span> · Done: <span id='cycleDone'>-</span></p>
        </div>
        <div class='mt-3 w-full'>
          <div class='h-1.5 w-full rounded-full bg-slate-800 overflow-hidden'>
            <div id='cycleBar' class='h-1.5 rounded-full bg-blue-500' style='width:0%'></div>
          </div>
          <p id='cycleState' class='text-[10px] text-slate-500 mt-2 font-mono uppercase tracking-wide'>-</p>
        </div>
      </div>
    </section>

    <section class='grid grid-cols-1 md:grid-cols-4 gap-4'>
      <div class='bg-slate-900 border border-slate-800 rounded-xl p-4 shadow-lg shadow-black/10 md:col-span-2 relative overflow-hidden'>
        <div class="absolute -top-10 -right-10 w-32 h-32 bg-blue-500/5 rounded-full blur-3xl pointer-events-none"></div>
        <div class='flex items-center justify-between'>
          <p class='text-[10px] uppercase tracking-widest text-slate-500 font-semibold'>Active Iteration</p>
          <span id='liveBadge' class='inline-flex items-center rounded border px-2 py-0.5 text-[10px] uppercase tracking-widest font-mono border-slate-700 bg-slate-800 text-slate-400'>idle</span>
        </div>
        <p class='mt-2 text-xl font-bold text-white font-mono' id='liveRun'>-</p>
        <p class='text-sm mt-1 text-slate-400 font-mono'>Iter: <span id='liveIter' class='text-slate-200'>-/-</span> · Done: <span id='liveDone' class='text-slate-200'>-</span> · Stage: <span id='liveStage' class='text-blue-400'>-</span></p>
        <p class='text-[11px] text-slate-500 mt-3 break-all font-mono border-t border-slate-800 pt-2' id='liveLine'>-</p>
      </div>
      <div class='bg-slate-900 border border-slate-800 rounded-xl p-4 shadow-lg shadow-black/10 hover:border-slate-700 transition-colors'>
        <p class='text-[10px] uppercase tracking-widest text-slate-500 font-semibold'>Iteration Score</p>
        <p class='mt-2 text-3xl font-bold text-white font-mono' id='liveScore'>-</p>
        <p class='text-[10px] text-slate-500 mt-2 uppercase tracking-wide'>Last completed score</p>
      </div>
      <div class='bg-slate-900 border border-slate-800 rounded-xl p-4 shadow-lg shadow-black/10 hover:border-slate-700 transition-colors'>
        <p class='text-[10px] uppercase tracking-widest text-slate-500 font-semibold'>Refresh Rate</p>
        <p class='mt-2 text-3xl font-bold text-slate-300 font-mono'>12s</p>
        <p class='text-[10px] text-slate-500 mt-2 uppercase tracking-wide'>Auto-refresh enabled</p>
      </div>
    </section>

    <main class='grid grid-cols-1 xl:grid-cols-12 gap-5'>
      <section class='xl:col-span-8 bg-slate-900 border border-slate-800 rounded-xl shadow-lg shadow-black/20 flex flex-col h-[760px]'>
        
        <div class='p-4 border-b border-slate-800 space-y-3 bg-slate-900 rounded-t-xl z-10'>
          <div class='grid grid-cols-1 lg:grid-cols-12 gap-3'>
            <input id='fQuery' type='text' class='lg:col-span-5 block w-full rounded bg-slate-950 border border-slate-800 px-3 py-2 text-sm text-slate-200 focus:border-blue-500 focus:ring-1 focus:ring-blue-500 placeholder-slate-600 font-mono transition-colors' placeholder='Search runId / repo / path...'>
            <select id='fStatus' class='lg:col-span-2 block w-full rounded bg-slate-950 border border-slate-800 px-3 py-2 text-sm text-slate-300 focus:border-blue-500 focus:ring-1 focus:ring-blue-500 font-mono transition-colors'>
              <option value='all'>Status: All</option><option value='ok'>OK</option><option value='error'>Error</option><option value='unknown'>Unknown</option>
            </select>
            <select id='fReco' class='lg:col-span-2 block w-full rounded bg-slate-950 border border-slate-800 px-3 py-2 text-sm text-slate-300 focus:border-blue-500 focus:ring-1 focus:ring-blue-500 font-mono transition-colors'>
              <option value='all'>Valid: All</option><option value='GO_DRY_RUN'>GO_DRY_RUN</option><option value='NEEDS_MORE_ITERATION'>NEEDS_MORE</option><option value='N/A'>N/A</option>
            </select>
            <select id='fSort' class='lg:col-span-3 block w-full rounded bg-slate-950 border border-slate-800 px-3 py-2 text-sm text-slate-300 focus:border-blue-500 focus:ring-1 focus:ring-blue-500 font-mono transition-colors'>
              <option value='time_desc'>Time (Newest)</option><option value='time_asc'>Time (Oldest)</option><option value='score_desc'>Score (High)</option><option value='score_asc'>Score (Low)</option>
            </select>
          </div>
          <div class='flex flex-wrap items-center gap-5 text-xs text-slate-400 font-mono'>
            <label class='inline-flex items-center gap-2 cursor-pointer hover:text-slate-200 transition-colors'>
              <input id='fImp' type='checkbox' class='h-4 w-4 rounded bg-slate-950 border-slate-700 text-blue-500 focus:ring-blue-500 focus:ring-offset-slate-900'> Only Improved
            </label>
            <label class='inline-flex items-center gap-2 cursor-pointer hover:text-slate-200 transition-colors'>
              <input id='fAuto' type='checkbox' class='h-4 w-4 rounded bg-slate-950 border-slate-700 text-blue-500 focus:ring-blue-500 focus:ring-offset-slate-900' checked> Auto Refresh
            </label>
            <span id='rowHint' class='text-slate-500 ml-auto'>-</span>
          </div>
        </div>

        <div class='flex-1 overflow-auto p-1'>
          <table class='min-w-[1280px] w-full text-left text-xs whitespace-nowrap'>
            <thead class='sticky top-0 z-20'>
              <tr class='bg-slate-800/95 backdrop-blur-sm text-slate-400 uppercase tracking-wider text-[10px]'>
                <th class='px-4 py-3 font-semibold rounded-tl'>runId</th>
                <th class='px-3 py-3 font-semibold'>Status</th>
                <th class='px-3 py-3 font-semibold'>Source</th>
                <th class='px-3 py-3 font-semibold text-right'>Score</th>
                <th class='px-3 py-3 font-semibold text-center'>Imp</th>
                <th class='px-3 py-3 font-semibold'>Validation</th>
                <th class='px-3 py-3 font-semibold'>Seed Repo</th>
                <th class='px-3 py-3 font-semibold'>Seed Path</th>
                <th class='px-3 py-3 font-semibold text-center'>Pro</th>
                <th class='px-3 py-3 font-semibold text-center'>Dep</th>
                <th class='px-4 py-3 font-semibold rounded-tr text-right'>Finished At</th>
              </tr>
            </thead>
            <tbody id='runTable' class='font-mono text-[11px] divide-y divide-slate-800/50'></tbody>
          </table>
        </div>
      </section>

      <aside class='xl:col-span-4 space-y-4 h-[760px] overflow-y-auto pr-1'>
        
        <section class='bg-slate-900 border border-slate-800 rounded-xl p-4 shadow-lg shadow-black/10'>
          <h3 class='text-[10px] uppercase tracking-widest text-slate-500 font-semibold mb-3 flex items-center gap-2'><span class="w-1.5 h-1.5 rounded-full bg-blue-500"></span> Cycle Compare (Last 8)</h3>
          <div id='cycleCompare' class='space-y-2'></div>
        </section>

        <section class='bg-slate-900 border border-slate-800 rounded-xl p-4 shadow-lg shadow-black/10'>
          <h3 class='text-[10px] uppercase tracking-widest text-slate-500 font-semibold mb-3 flex items-center gap-2'><span class="w-1.5 h-1.5 rounded-full bg-orange-500"></span> Gates Heatmap (Last 12)</h3>
          <div id='gatesHeat' class='space-y-1 text-[11px]'></div>
        </section>

        <section class='bg-slate-900 border border-slate-800 rounded-xl p-4 shadow-lg shadow-black/10'>
          <h3 class='text-[10px] uppercase tracking-widest text-slate-500 font-semibold mb-3 flex items-center gap-2'><span class="w-1.5 h-1.5 rounded-full bg-purple-500"></span> Run Diff (Selected vs Prev)</h3>
          <pre id='runDiff' class='rounded-lg bg-slate-950 border border-slate-800 p-3 text-[11px] font-mono text-slate-300 max-h-48 overflow-auto leading-relaxed'>Select a run on the left</pre>
        </section>

        <section class='bg-slate-900 border border-slate-800 rounded-xl p-4 shadow-lg shadow-black/10 flex flex-col'>
          <div class='flex items-center justify-between mb-3'>
            <h3 class='text-[10px] uppercase tracking-widest text-slate-500 font-semibold flex items-center gap-2'><span class="w-1.5 h-1.5 rounded-full bg-emerald-500"></span> Run Details</h3>
            <div class='inline-flex rounded bg-slate-950 p-1 border border-slate-800'>
              <button class='tabBtn rounded px-3 py-1 text-[10px] uppercase tracking-wide font-medium bg-slate-800 text-white shadow-sm transition-colors' data-tab='meta'>Meta</button>
              <button class='tabBtn rounded px-3 py-1 text-[10px] uppercase tracking-wide font-medium text-slate-400 hover:text-slate-200 transition-colors' data-tab='json'>JSON</button>
            </div>
          </div>
          <pre id='boxMeta' class='rounded-lg bg-slate-950 border border-slate-800 p-3 text-[11px] font-mono text-slate-300 h-56 overflow-auto leading-relaxed'>Select a run on the left</pre>
          <pre id='boxJson' class='hidden rounded-lg bg-slate-950 border border-slate-800 p-3 text-[11px] font-mono text-slate-300 h-56 overflow-auto leading-relaxed'></pre>
        </section>

        <section class='bg-slate-900 border border-slate-800 rounded-xl p-4 shadow-lg shadow-black/10 flex flex-col'>
          <div class='flex flex-wrap items-center justify-between mb-3 gap-2'>
            <h3 class='text-[10px] uppercase tracking-widest text-slate-500 font-semibold flex items-center gap-2'><span class="w-1.5 h-1.5 rounded-full bg-slate-400"></span> Logs Preview</h3>
            <div class='inline-flex rounded bg-slate-950 p-1 border border-slate-800'>
              <button class='logBtn rounded px-3 py-1 text-[10px] uppercase tracking-wide font-medium bg-slate-800 text-white shadow-sm transition-colors' data-kind='iterate'>Iterate</button>
              <button class='logBtn rounded px-3 py-1 text-[10px] uppercase tracking-wide font-medium text-slate-400 hover:text-slate-200 transition-colors' data-kind='bridge'>Bridge</button>
              <button class='logBtn rounded px-3 py-1 text-[10px] uppercase tracking-wide font-medium text-slate-400 hover:text-slate-200 transition-colors' data-kind='validation'>Validation</button>
            </div>
          </div>
          <pre id='boxLog' class='rounded-lg bg-slate-950 border border-slate-800 p-3 text-[10px] font-mono text-slate-400 h-56 overflow-auto leading-relaxed'>Click a button above to load</pre>
        </section>

        <section class='bg-slate-900 border border-slate-800 rounded-xl p-4 shadow-lg shadow-black/10'>
          <h3 class='text-[10px] uppercase tracking-widest text-slate-500 font-semibold mb-3 flex items-center gap-2'><span class="w-1.5 h-1.5 rounded-full bg-rose-500"></span> Scout Top</h3>
          <pre id='boxScout' class='rounded-lg bg-slate-950 border border-slate-800 p-3 text-[10px] font-mono text-slate-400 max-h-48 overflow-auto leading-relaxed'>Loading...</pre>
        </section>

        <section class='bg-slate-900 border border-slate-800 rounded-xl p-4 shadow-lg shadow-black/10'>
          <h3 class='text-[10px] uppercase tracking-widest text-slate-500 font-semibold mb-3 flex items-center gap-2'><span class="w-1.5 h-1.5 rounded-full bg-yellow-500"></span> Service Journal</h3>
          <pre id='boxJournal' class='rounded-lg bg-slate-950 border border-slate-800 p-3 text-[10px] font-mono text-slate-400 h-64 overflow-auto leading-relaxed'>Loading...</pre>
        </section>
      </aside>
    </main>
  </div>

<script>
(function(){
  var RUNS = [];
  var FILTERED = [];
  var SELECTED = null;
  var TIMER = null;

  function $(id){ return document.getElementById(id); }
  function esc(s){
    return String(s == null ? '' : s)
      .replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;')
      .replace(/"/g,'&quot;').replace(/'/g,'&#39;');
  }
  function num(v){
    if(v === null || v === undefined || v === '') return '-';
    var n = Number(v);
    if (isNaN(n)) return String(v);
    if (Math.abs(n) >= 1000) return n.toFixed(2);
    if (Math.abs(n) >= 1) return n.toFixed(4);
    return n.toPrecision(6);
  }
  function n(v){ var x = Number(v); return isNaN(x) ? null : x; }
  function shortRun(id){ return (id || '-').slice(-6); }
  function delta(v){
    if(v === null || v === undefined || isNaN(v)) return '-';
    var s = v > 0 ? '+' : '';
    return s + num(v);
  }
  
  // 颜色系统：绿涨红跌
  function dcls(v){
    if(v === null || v === undefined || isNaN(v)) return 'text-slate-500';
    return v >= 0 ? 'text-emerald-400' : 'text-rose-400';
  }
  function badge(text, cls){ return '<span class="inline-flex items-center rounded border px-1.5 py-0.5 text-[10px] uppercase tracking-widest font-semibold '+cls+'">'+esc(text)+'</span>'; }
  function gateBadge(v){
    if(v === true) return badge('PASS','border-emerald-500/30 bg-emerald-500/10 text-emerald-400');
    if(v === false) return badge('FAIL','border-rose-500/30 bg-rose-500/10 text-rose-400');
    return badge('N/A','border-slate-700 bg-slate-800 text-slate-400');
  }
  
  // 暗黑热力图色块
  function heatClass(v, minv, maxv){
    var x = n(v);
    if(x === null) return 'bg-slate-950 text-slate-600 border-slate-800';
    var span = (maxv - minv) || 1;
    var t = (x - minv) / span;
    if(t < 0.2) return 'bg-rose-500/10 text-rose-400 border-rose-500/20';
    if(t < 0.4) return 'bg-orange-500/10 text-orange-400 border-orange-500/20';
    if(t < 0.6) return 'bg-yellow-500/10 text-yellow-400 border-yellow-500/20';
    if(t < 0.8) return 'bg-lime-500/10 text-lime-400 border-lime-500/20';
    return 'bg-emerald-500/10 text-emerald-400 border-emerald-500/20';
  }

  function showErr(msg){ $('errorBox').classList.remove('hidden'); $('errorBox').textContent = msg; }
  function clearErr(){ $('errorBox').classList.add('hidden'); $('errorBox').textContent = ''; }

  async function fetchJSON(url){
    var r = await fetch(url, {cache: 'no-store'});
    var t = await r.text();
    try { return JSON.parse(t); }
    catch(e){ throw new Error('JSON Parsing Failed: ' + e.message + ' @ ' + url + '\\n' + t.slice(0,220)); }
  }

  function sortedRuns(arr){
    return (arr || []).slice().sort(function(a,b){
      var ta = Date.parse(a.finishedAt || a.startedAt || '1970-01-01') || 0;
      var tb = Date.parse(b.finishedAt || b.startedAt || '1970-01-01') || 0;
      return tb - ta;
    });
  }

  function renderStatus(s){
    $('badgeTime').textContent = 'UPDATED ' + ((s.time || '-').split('T')[1]?.split('.')[0] || '-');

    var live = s.live || {};
    $('liveRun').textContent = live.runId || '-';
    $('liveIter').textContent = (live.currentIter || 0) + '/' + (live.totalIter || 0);
    $('liveDone').textContent = String(live.doneIter || 0);
    $('liveStage').textContent = live.stage || '-';
    $('liveLine').textContent = live.lastLine || '-';
    $('liveScore').textContent = num(live.lastScore);

    if (live.active) {
      $('liveBadge').textContent = 'running';
      $('liveBadge').className = 'inline-flex items-center rounded border px-2 py-0.5 text-[10px] uppercase tracking-widest font-mono border-emerald-500/30 bg-emerald-500/10 text-emerald-400 shadow-[0_0_10px_rgba(16,185,129,0.2)]';
    } else {
      $('liveBadge').textContent = 'idle';
      $('liveBadge').className = 'inline-flex items-center rounded border px-2 py-0.5 text-[10px] uppercase tracking-widest font-mono border-slate-700 bg-slate-800 text-slate-500';
    }

    var svc = ((s.services||{}).rd_optimize_qlib)||{};
    var ok = svc.ActiveState === 'active' || (svc.ActiveState === 'inactive' && svc.Result === 'success');
    $('badgeSvc').textContent = 'RD-LOOP: ' + (ok ? 'OK' : 'ERR');
    $('badgeSvc').className = 'inline-flex items-center rounded border px-3 py-1 text-xs font-mono ' + (ok
      ? 'bg-emerald-500/10 text-emerald-400 border-emerald-500/30'
      : 'bg-rose-500/10 text-rose-400 border-rose-500/30');

    var agg = (((s.continuous||{}).aggregates)||{});
    var st = (((s.continuous||{}).state)||{});
    var ls = (((s.continuous||{}).lastSummary)||{});
    var scores = ls.scores || {};

    $('kRuns').textContent = agg.count || 0;
    $('kRunsSub').textContent = 'IMPROVED: ' + (agg.improved_count || 0);
    $('kBest').textContent = num(agg.best_candidate_score);
    $('kBestRun').textContent = agg.best_run_id || '-';
    $('kLast').textContent = num(scores.currentCandidate);
    $('kLastSub').textContent = 'SRC: ' + (scores.source || '-') + ' | BEST: ' + num(st.bestScore);

    var reco = agg.validation_reco_count || {};
    var recos = [];
    for (var k in reco){ recos.push(k + ':' + reco[k]); }
    $('kReco').textContent = recos.join('  |  ') || '-';

    var topSeed = (agg.seed_repo_top || [])[0];
    $('kSeed').textContent = topSeed ? (topSeed[0] + ' (' + topSeed[1] + ')') : '-';

    var p = s.progress || {};
    var cur = p.current_cycle || 0;
    var done = p.completed_cycle || 0;
    var maxc = p.max_cycle || Math.max(cur, done, 1);
    $('cycleText').textContent = cur + '/' + maxc;
    $('cycleDone').textContent = String(done);
    $('cycleState').textContent = p.finished ? 'STATUS: COMPLETED' : 'STATUS: RUNNING';
    $('cycleBar').style.width = Math.max(0, Math.min(100, Math.round(done / Math.max(1,maxc) * 100))) + '%';

    var scout = ((s.scout||{}).topCandidates)||[];
    if(!scout.length) $('boxScout').textContent = 'No scout data available.';
    else {
      var lines = [];
      for(var i=0;i<Math.min(12, scout.length);i++){
        var x = scout[i];
        lines.push((i+1)+'. ['+ x.score +']  ' + x.repo + ' :: ' + x.path);
      }
      $('boxScout').textContent = lines.join('\\n');
    }
  }

  function applyFilters(){
    var q = $('fQuery').value.trim().toLowerCase();
    var st = $('fStatus').value;
    var reco = $('fReco').value;
    var imp = $('fImp').checked;
    var sortBy = $('fSort').value;

    FILTERED = RUNS.filter(function(r){
      if(st !== 'all' && (r.status||'') !== st) return false;
      if(reco !== 'all' && (r.validationReco || 'N/A') !== reco) return false;
      if(imp && r.improved !== true) return false;
      if(q){
        var bag = [r.runId, r.seedRepo, r.seedPath, r.validationReco, r.scoreSource, r.candidateScore].join(' ').toLowerCase();
        if(bag.indexOf(q) === -1) return false;
      }
      return true;
    });

    FILTERED.sort(function(a,b){
      var ta = Date.parse(a.finishedAt || a.startedAt || '1970-01-01') || 0;
      var tb = Date.parse(b.finishedAt || b.startedAt || '1970-01-01') || 0;
      var sa = Number(a.candidateScore || -1e18);
      var sb = Number(b.candidateScore || -1e18);
      if(sortBy === 'time_desc') return tb - ta;
      if(sortBy === 'time_asc') return ta - tb;
      if(sortBy === 'score_desc') return sb - sa;
      if(sortBy === 'score_asc') return sa - sb;
      return tb - ta;
    });

    $('rowHint').textContent = 'Showing ' + FILTERED.length + ' / ' + RUNS.length;
    renderRunTable();
    renderCycleCompare();
    renderGatesHeat();
    renderRunDiff();
  }

  function renderRunTable(){
    var html = '';
    for(var i=0;i<FILTERED.length;i++){
      var r = FILTERED[i];
      var active = SELECTED === r.runId ? 'bg-blue-500/10 border-l-2 border-l-blue-500' : 'hover:bg-slate-800/50 border-l-2 border-l-transparent cursor-pointer';
      
      var stBadge = r.status === 'ok'
        ? badge('OK','border-emerald-500/30 bg-emerald-500/10 text-emerald-400')
        : badge(r.status || 'UNK','border-rose-500/30 bg-rose-500/10 text-rose-400');
      
      var vr = r.validationReco || 'N/A';
      var vrBadge = vr === 'GO_DRY_RUN'
        ? badge(vr,'border-emerald-500/30 bg-emerald-500/10 text-emerald-400')
        : (vr === 'NEEDS_MORE_ITERATION'
            ? badge('NEEDS_MORE','border-amber-500/30 bg-amber-500/10 text-amber-400')
            : badge(vr,'border-slate-700 bg-slate-800 text-slate-400'));

      html += '<tr class="transition-colors group '+active+'" data-run="'+esc(r.runId)+'">'
        + '<td class="px-4 py-2.5 text-slate-300">'+esc(shortRun(r.runId))+'</td>'
        + '<td class="px-3 py-2.5">'+stBadge+'</td>'
        + '<td class="px-3 py-2.5 text-slate-400 truncate max-w-[80px]">'+esc(r.scoreSource || '-')+'</td>'
        + '<td class="px-3 py-2.5 text-right font-bold '+(r.candidateScore>0?'text-emerald-400':'text-slate-300')+'">'+esc(num(r.candidateScore))+'</td>'
        + '<td class="px-3 py-2.5 text-center">'+(r.improved===true?'<span class="text-emerald-400">●</span>':'<span class="text-slate-600">○</span>')+'</td>'
        + '<td class="px-3 py-2.5">'+vrBadge+'</td>'
        + '<td class="px-3 py-2.5 text-slate-300 truncate max-w-[120px] group-hover:text-white" title="'+esc(r.seedRepo)+'">'+esc(r.seedRepo || '-')+'</td>'
        + '<td class="px-3 py-2.5 text-slate-400 truncate max-w-[100px]" title="'+esc(r.seedPath)+'">'+esc(r.seedPath || '-')+'</td>'
        + '<td class="px-3 py-2.5 text-center">'+(r.promoted===true?'<span class="text-emerald-400">Y</span>':'<span class="text-slate-600">-</span>')+'</td>'
        + '<td class="px-3 py-2.5 text-center">'+(r.deployed===true?'<span class="text-blue-400">Y</span>':'<span class="text-slate-600">-</span>')+'</td>'
        + '<td class="px-4 py-2.5 text-right text-slate-500 text-[10px]">'+(esc(r.finishedAt || '-').split('T')[1]?.split('.')[0] || '-')+'</td>'
        + '</tr>';
    }
    if(!html){
      html = '<tr><td colspan="11" class="px-4 py-12 text-slate-500 text-center uppercase tracking-widest text-xs">No matching runs found</td></tr>';
    }
    $('runTable').innerHTML = html;

    var rows = document.querySelectorAll('#runTable tr[data-run]');
    for(var j=0;j<rows.length;j++){
      rows[j].addEventListener('click', function(){ pickRun(this.getAttribute('data-run')); });
    }
  }

  function renderCycleCompare(){
    var items = FILTERED.slice(0, 8);
    if(!items.length){ $('cycleCompare').innerHTML = '<div class="text-xs text-slate-500 font-mono">No data</div>'; return; }

    var maxAbs = 1;
    for(var i=0;i<items.length;i++){
      var cv = Math.abs(n(items[i].candidateScore) || 0);
      if(cv > maxAbs) maxAbs = cv;
    }

    var html = '';
    for(var k=0;k<items.length;k++){
      var r = items[k];
      var prev = items[k+1] || null;
      var c = n(r.candidateScore);
      var pc = prev ? n(prev.candidateScore) : null;
      var d = (c!==null && pc!==null) ? (c - pc) : null;
      var gates = r.validationGates || {};
      var w = Math.max(4, Math.round((Math.abs(c||0) / maxAbs) * 100));

      html += '<div class="rounded-lg border border-slate-800/60 bg-slate-950 p-3 hover:border-slate-700 transition-colors">'
        + '<div class="flex items-center justify-between text-[11px] font-mono">'
        + '<span class="text-slate-400">#'+esc(shortRun(r.runId))+'</span>'
        + '<span class="'+dcls(d)+'">Δ '+esc(delta(d))+'</span>'
        + '</div>'
        + '<div class="mt-2 flex items-center justify-between text-xs font-mono">'
        + '<span class="text-slate-200">cand: '+esc(num(c))+'</span>'
        + '<span class="text-slate-500">qlib: '+esc(num(r.qlibScore))+' · pa: '+esc(num(r.priceactionScore))+'</span>'
        + '</div>'
        + '<div class="mt-2 h-1.5 w-full rounded-full bg-slate-800 overflow-hidden"><div class="h-1.5 rounded-full bg-blue-500/80" style="width:'+w+'%"></div></div>'
        + '<div class="mt-3 flex gap-2">'+gateBadge(gates.qlib)+' '+gateBadge(gates.pa_quality)+'</div>'
        + '</div>';
    }
    $('cycleCompare').innerHTML = html;
  }

  function renderGatesHeat(){
    var rows = FILTERED.slice(0, 12);
    if(!rows.length){ $('gatesHeat').innerHTML = '<div class="text-xs text-slate-500 font-mono">No data</div>'; return; }

    var vals = rows.map(function(r){ return n(r.candidateScore); }).filter(function(x){ return x !== null; });
    var minv = vals.length ? Math.min.apply(null, vals) : 0;
    var maxv = vals.length ? Math.max.apply(null, vals) : 1;

    var html = '<div class="grid grid-cols-[60px_1fr_45px_45px] gap-1.5 text-slate-500 font-semibold uppercase tracking-widest text-[9px] mb-2 px-1">'
      + '<div>RUN</div><div>CANDIDATE</div><div class="text-center">QLIB</div><div class="text-center">PA</div></div>';

    for(var i=0;i<rows.length;i++){
      var r = rows[i];
      var g = r.validationGates || {};
      var qcls = g.qlib === true ? 'bg-emerald-500/10 border-emerald-500/30 text-emerald-400' : (g.qlib === false ? 'bg-rose-500/10 border-rose-500/30 text-rose-400' : 'bg-slate-800 border-slate-700 text-slate-500');
      var pcls = g.pa_quality === true ? 'bg-emerald-500/10 border-emerald-500/30 text-emerald-400' : (g.pa_quality === false ? 'bg-rose-500/10 border-rose-500/30 text-rose-400' : 'bg-slate-800 border-slate-700 text-slate-500');
      var hcls = heatClass(r.candidateScore, minv, maxv);
      
      html += '<div class="grid grid-cols-[60px_1fr_45px_45px] gap-1.5 font-mono text-[10px]">'
        + '<div class="px-1.5 py-1 rounded bg-slate-950 border border-slate-800 text-slate-400 truncate">'+esc(shortRun(r.runId))+'</div>'
        + '<div class="px-2 py-1 rounded border '+hcls+' text-right font-bold">'+esc(num(r.candidateScore))+'</div>'
        + '<div class="px-1 py-1 rounded border text-center '+qcls+'">'+(g.qlib===true?'✓':(g.qlib===false?'✕':'·'))+'</div>'
        + '<div class="px-1 py-1 rounded border text-center '+pcls+'">'+(g.pa_quality===true?'✓':(g.pa_quality===false?'✕':'·'))+'</div>'
        + '</div>';
    }
    $('gatesHeat').innerHTML = html;
  }

  function renderRunDiff(){
    if(!SELECTED){ $('runDiff').textContent = 'Select a run from the list to view difference.'; return; }
    var arr = sortedRuns(FILTERED.length ? FILTERED : RUNS);
    var idx = -1;
    for(var i=0;i<arr.length;i++) if(arr[i].runId === SELECTED) { idx = i; break; }
    if(idx < 0){ $('runDiff').textContent = 'Selected run not found in current filter.'; return; }

    var cur = arr[idx];
    var prev = arr[idx+1] || null;
    if(!prev){ $('runDiff').textContent = 'No previous run to compare against.'; return; }

    var dc = (n(cur.candidateScore)!==null && n(prev.candidateScore)!==null) ? (n(cur.candidateScore)-n(prev.candidateScore)) : null;
    var dq = (n(cur.qlibScore)!==null && n(prev.qlibScore)!==null) ? (n(cur.qlibScore)-n(prev.qlibScore)) : null;
    var dp = (n(cur.priceactionScore)!==null && n(prev.priceactionScore)!==null) ? (n(cur.priceactionScore)-n(prev.priceactionScore)) : null;

    var lines = [];
    lines.push('<span class="text-blue-400">CUR:</span> ' + (cur.runId || '-'));
    lines.push('<span class="text-slate-500">PRV:</span> ' + (prev.runId || '-'));
    lines.push('');
    lines.push('CANDIDATE Δ: <span class="'+dcls(dc)+'">'+delta(dc)+'</span>');
    lines.push('QLIB      Δ: <span class="'+dcls(dq)+'">'+delta(dq)+'</span>');
    lines.push('PA        Δ: <span class="'+dcls(dp)+'">'+delta(dp)+'</span>');
    lines.push('');
    lines.push('VALIDATION:');
    lines.push('  ' + (cur.validationReco || 'N/A') + ' <span class="text-slate-500">&lt;-</span> ' + (prev.validationReco || 'N/A'));
    lines.push('');
    var cg = cur.validationGates || {};
    var pg = prev.validationGates || {};
    lines.push('GATES:');
    lines.push('  qlib:       ' + String(cg.qlib) + ' <span class="text-slate-500">&lt;-</span> ' + String(pg.qlib));
    lines.push('  pa_quality: ' + String(cg.pa_quality) + ' <span class="text-slate-500">&lt;-</span> ' + String(pg.pa_quality));
    lines.push('');
    lines.push('SEED:');
    lines.push('  ' + (cur.seedRepo || '-') + ' <span class="text-slate-500">&lt;-</span> ' + (prev.seedRepo || '-'));
    lines.push('  ' + (cur.seedPath || '-'));

    $('runDiff').innerHTML = lines.join('\\n');
  }

  function metaFromRun(r){
    var s = (r && r.scores) || {};
    var v = (r && r.validation) || {};
    var e = (v && v.evaluation) || {};
    var seed = (r && r.seed) || {};
    var c = (seed && seed.candidate) || {};

    return [
      'runId:      ' + (r && r.runId || '-'),
      'status:     ' + (r && r.status || '-'),
      'source:     ' + (s.source || '-'),
      'candidate:  ' + num(s.currentCandidate),
      'prevBest:   ' + num(s.previousBest),
      'improved:   ' + (s.improved === true),
      'validation: ' + (e.recommendation || '-'),
      'gates:      ' + JSON.stringify(e.gates || {}),
      'seedMethod: ' + (seed.method || '-'),
      'seedRepo:   ' + (c.repo || '-'),
      'seedPath:   ' + (c.path || '-'),
      'promoted:   ' + !!(r && r.promotion && r.promotion.promoted),
      'deployed:   ' + !!(r && r.deploy && r.deploy.active),
      'startedAt:  ' + (r && r.startedAt || '-'),
      'finishedAt: ' + (r && r.finishedAt || '-')
    ].join('\\n');
  }

  async function pickRun(runId){
    SELECTED = runId;
    renderRunTable();
    renderRunDiff();
    try {
      var d = await fetchJSON('/api/run?runId=' + encodeURIComponent(runId));
      var r = d.run || {};
      $('boxMeta').textContent = metaFromRun(r);
      // JSON 语法高亮化处理
      $('boxJson').innerHTML = JSON.stringify(r, null, 2).replace(/"(.*?)":/g, '<span class="text-blue-400">"$1"</span>:').replace(/: "(.*?)"/g, ': <span class="text-emerald-400">"$1"</span>');
      $('boxLog').textContent = 'Select log type above to load...';
    } catch (e) {
      showErr('Failed to load run details: ' + e.message);
    }
  }

  async function loadLog(kind){
    if(!SELECTED) return;
    try {
      var d = await fetchJSON('/api/log?runId=' + encodeURIComponent(SELECTED) + '&kind=' + encodeURIComponent(kind) + '&tail=220');
      $('boxLog').textContent = d.text || '(empty)';
    } catch (e) {
      showErr('Log load failed: ' + e.message);
    }
  }

  async function refreshAll(){
    try {
      var d = await fetchJSON('/api/bootstrap?limit=300');
      renderStatus(d.status || {});
      RUNS = d.runs || [];
      applyFilters();
      if((!SELECTED || !RUNS.find(function(x){ return x.runId === SELECTED; })) && FILTERED.length){
        await pickRun(FILTERED[0].runId);
      }
      var j = await fetchJSON('/api/journal?lines=200');
      $('boxJournal').textContent = j.text || '(empty)';
      clearErr();
    } catch (e) {
      showErr('Fetch failed: ' + e.message);
    }
  }

  async function refreshStatus(){
    try {
      var s = await fetchJSON('/api/status?limit=300');
      renderStatus(s);
      var r = await fetchJSON('/api/runs?limit=300');
      RUNS = r.runs || RUNS;
      applyFilters();
      var j = await fetchJSON('/api/journal?lines=120');
      $('boxJournal').textContent = j.text || '(empty)';
      clearErr();
    } catch(e){
      showErr('Auto-refresh failed: ' + e.message);
    }
  }

  function bind(){
    $('btnRefresh').addEventListener('click', refreshAll);
    $('fQuery').addEventListener('input', applyFilters);
    $('fStatus').addEventListener('change', applyFilters);
    $('fReco').addEventListener('change', applyFilters);
    $('fSort').addEventListener('change', applyFilters);
    $('fImp').addEventListener('change', applyFilters);

    var tabs = document.querySelectorAll('.tabBtn');
    for(var i=0;i<tabs.length;i++){
      tabs[i].addEventListener('click', function(){
        for(var j=0;j<tabs.length;j++){
          tabs[j].className = 'tabBtn rounded px-3 py-1 text-[10px] uppercase tracking-wide font-medium text-slate-400 hover:text-slate-200 transition-colors';
        }
        this.className = 'tabBtn rounded px-3 py-1 text-[10px] uppercase tracking-wide font-medium bg-slate-800 text-white shadow-sm transition-colors';
        
        var tab = this.getAttribute('data-tab');
        if(tab === 'meta'){
          $('boxMeta').classList.remove('hidden');
          $('boxJson').classList.add('hidden');
        } else {
          $('boxJson').classList.remove('hidden');
          $('boxMeta').classList.add('hidden');
        }
      });
    }

    var logs = document.querySelectorAll('.logBtn');
    for(var m=0;m<logs.length;m++){
      logs[m].addEventListener('click', function(){
        for(var nidx=0;nidx<logs.length;nidx++){
          logs[nidx].className = 'logBtn rounded px-3 py-1 text-[10px] uppercase tracking-wide font-medium text-slate-400 hover:text-slate-200 transition-colors';
        }
        this.className = 'logBtn rounded px-3 py-1 text-[10px] uppercase tracking-wide font-medium bg-slate-800 text-white shadow-sm transition-colors';
        loadLog(this.getAttribute('data-kind'));
      });
    }

    $('fAuto').addEventListener('change', function(){
      if(TIMER){ clearInterval(TIMER); TIMER = null; }
      if(this.checked){ TIMER = setInterval(refreshStatus, 12000); }
    });
  }

  bind();
  refreshAll();
  TIMER = setInterval(refreshStatus, 12000);
})();
</script>
</body>
</html>
"""


class Handler(BaseHTTPRequestHandler):
    def _send_json(self, obj: Any, code: int = 200):
        safe = sanitize_json_obj(obj)
        body = json.dumps(safe, ensure_ascii=False, allow_nan=False).encode('utf-8')
        self.send_response(code)
        self.send_header('Content-Type', 'application/json; charset=utf-8')
        self.send_header('Cache-Control', 'no-store')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _send_html(self, html: str, code: int = 200):
        body = html.encode('utf-8')
        self.send_response(code)
        self.send_header('Content-Type', 'text/html; charset=utf-8')
        self.send_header('Cache-Control', 'no-store')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        u = urlparse(self.path)
        path = u.path
        q = parse_qs(u.query)

        if path in ('/', '/index.html'):
            return self._send_html(HTML)

        if path == '/api/status':
            limit = int((q.get('limit') or ['300'])[0])
            return self._send_json(build_status(limit=limit))

        if path == '/api/runs':
            limit = int((q.get('limit') or ['300'])[0])
            runs = list_runs(limit=limit)
            return self._send_json({'time': now_iso(), 'runs': runs, 'count': len(runs)})

        if path == '/api/bootstrap':
            limit = int((q.get('limit') or ['300'])[0])
            return self._send_json({
                'time': now_iso(),
                'status': build_status(limit=limit),
                'runs': list_runs(limit=limit),
            })

        if path == '/api/run':
            run_id = (q.get('runId') or [''])[0]
            run_obj = get_run(run_id)
            if run_obj is None:
                return self._send_json({'error': 'run not found', 'runId': run_id}, code=404)
            return self._send_json({'runId': run_id, 'run': run_obj})

        if path == '/api/log':
            run_id = (q.get('runId') or [''])[0]
            kind = (q.get('kind') or ['iterate'])[0]
            tail = int((q.get('tail') or ['220'])[0])
            if kind not in ('iterate', 'bridge', 'validation'):
                kind = 'iterate'
            fname = {
                'iterate': 'iterate.log',
                'bridge': 'export_bridge.log',
                'validation': 'validation.log',
            }[kind]
            p = CONT_DIR / run_id / fname
            return self._send_json({'runId': run_id, 'kind': kind, 'path': str(p), 'text': tail_text(p, max_lines=tail)})

        if path == '/api/journal':
            lines = int((q.get('lines') or ['180'])[0])
            return self._send_json({'unit': SERVICE_RD_LOOP, 'text': service_journal(SERVICE_RD_LOOP, lines=lines)})

        self.send_response(404)
        self.end_headers()

    def log_message(self, fmt: str, *args: Any) -> None:
        return


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--host', default='127.0.0.1')
    ap.add_argument('--port', type=int, default=19910)
    args = ap.parse_args()

    srv = ThreadingHTTPServer((args.host, args.port), Handler)
    print(f'listening on http://{args.host}:{args.port}')
    try:
        srv.serve_forever(poll_interval=0.5)
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
