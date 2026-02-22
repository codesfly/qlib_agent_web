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

    # 仅解析“最近一次启动”后的日志，避免历史轮次干扰。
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
</head>
<body class='bg-stone-100 text-zinc-800 min-h-screen'>
  <div class='max-w-[1800px] mx-auto p-4 md:p-6 space-y-4'>
    <header class='bg-stone-50 border border-stone-200 rounded-xl p-4 shadow-sm'>
      <div class='flex flex-col lg:flex-row lg:items-center lg:justify-between gap-3'>
        <div>
          <h1 class='text-2xl md:text-3xl font-bold tracking-tight'>RD Pipeline Dashboard</h1>
          <p class='text-sm text-zinc-500 mt-1'>Light Theme · Tailwind 官方风格组件</p>
        </div>
        <div class='flex flex-wrap items-center gap-2'>
          <span id='badgeTime' class='inline-flex items-center rounded-md bg-stone-100 px-3 py-1 text-xs font-medium text-zinc-700'>更新时间 -</span>
          <span id='badgeSvc' class='inline-flex items-center rounded-md bg-stone-100 px-3 py-1 text-xs font-medium text-zinc-700'>服务 -</span>
          <button id='btnRefresh' type='button' class='rounded-md bg-zinc-700 px-3 py-1.5 text-sm font-semibold text-white hover:bg-zinc-600'>刷新</button>
        </div>
      </div>
    </header>

    <div id='errorBox' class='hidden rounded-md border border-rose-200 bg-rose-50 px-4 py-3 text-sm text-rose-700'></div>

    <section class='grid grid-cols-2 md:grid-cols-3 xl:grid-cols-6 gap-3'>
      <div class='bg-stone-50 border border-stone-200 rounded-xl p-3 shadow-sm'>
        <p class='text-xs text-zinc-500'>总运行数</p>
        <p id='kRuns' class='mt-1 text-2xl font-bold'>-</p>
        <p id='kRunsSub' class='text-xs text-zinc-500 mt-1'>-</p>
      </div>
      <div class='bg-stone-50 border border-stone-200 rounded-xl p-3 shadow-sm'>
        <p class='text-xs text-zinc-500'>历史最佳 Candidate</p>
        <p id='kBest' class='mt-1 text-2xl font-bold font-mono'>-</p>
        <p id='kBestRun' class='text-xs text-zinc-500 mt-1 truncate'>-</p>
      </div>
      <div class='bg-stone-50 border border-stone-200 rounded-xl p-3 shadow-sm'>
        <p class='text-xs text-zinc-500'>最近 Candidate</p>
        <p id='kLast' class='mt-1 text-2xl font-bold font-mono'>-</p>
        <p id='kLastSub' class='text-xs text-zinc-500 mt-1 truncate'>-</p>
      </div>
      <div class='bg-stone-50 border border-stone-200 rounded-xl p-3 shadow-sm'>
        <p class='text-xs text-zinc-500'>Validation 分布</p>
        <p id='kReco' class='text-xs mt-2 leading-5 text-zinc-700'>-</p>
      </div>
      <div class='bg-stone-50 border border-stone-200 rounded-xl p-3 shadow-sm'>
        <p class='text-xs text-zinc-500'>Seed Repo Top1</p>
        <p id='kSeed' class='text-xs mt-2 leading-5 text-zinc-700 break-all'>-</p>
      </div>
      <div class='bg-stone-50 border border-stone-200 rounded-xl p-3 shadow-sm'>
        <p class='text-xs text-zinc-500'>Cycle 进度</p>
        <p class='mt-2 text-sm'><span id='cycleText'>-/-</span> · 完成 <span id='cycleDone'>-</span></p>
        <div class='mt-2 h-2.5 w-full rounded-full bg-stone-200 overflow-hidden'>
          <div id='cycleBar' class='h-2.5 rounded-full bg-zinc-600' style='width:0%'></div>
        </div>
        <p id='cycleState' class='text-xs text-zinc-500 mt-2'>-</p>
      </div>
    </section>

    <section class='grid grid-cols-1 md:grid-cols-4 gap-3'>
      <div class='bg-white border border-stone-200 rounded-xl p-3 shadow-sm md:col-span-2'>
        <div class='flex items-center justify-between'>
          <p class='text-xs text-zinc-500'>当前活跃迭代</p>
          <span id='liveBadge' class='inline-flex items-center rounded-full border px-2 py-0.5 text-[11px] font-medium border-stone-200 bg-stone-100 text-zinc-700'>idle</span>
        </div>
        <p class='mt-1 text-lg font-semibold font-mono' id='liveRun'>-</p>
        <p class='text-sm mt-1'>Iter: <span id='liveIter'>-/-</span> · Done: <span id='liveDone'>-</span> · stage: <span id='liveStage'>-</span></p>
        <p class='text-xs text-zinc-500 mt-2 break-all' id='liveLine'>-</p>
      </div>
      <div class='bg-white border border-stone-200 rounded-xl p-3 shadow-sm'>
        <p class='text-xs text-zinc-500'>本轮分数趋势</p>
        <p class='mt-1 text-2xl font-bold font-mono' id='liveScore'>-</p>
        <p class='text-xs text-zinc-500 mt-1'>最近完成迭代 score</p>
      </div>
      <div class='bg-white border border-stone-200 rounded-xl p-3 shadow-sm'>
        <p class='text-xs text-zinc-500'>刷新节奏</p>
        <p class='mt-1 text-2xl font-bold font-mono'>12s</p>
        <p class='text-xs text-zinc-500 mt-1'>自动刷新开启时</p>
      </div>
    </section>

    <main class='grid grid-cols-1 xl:grid-cols-12 gap-4'>
      <section class='xl:col-span-8 bg-white border border-stone-200 rounded-xl shadow-sm'>
        <div class='p-3 border-b border-stone-200 space-y-2'>
          <div class='grid grid-cols-1 lg:grid-cols-12 gap-2'>
            <input id='fQuery' type='text' class='lg:col-span-5 block w-full rounded-md border-stone-300 shadow-sm text-sm focus:focus:border-zinc-500 focus:ring-zinc-500' placeholder='搜索 runId / seedRepo / seedPath / validation'>
            <select id='fStatus' class='lg:col-span-2 block w-full rounded-md border-stone-300 shadow-sm text-sm focus:focus:border-zinc-500 focus:ring-zinc-500'>
              <option value='all'>状态: 全部</option><option value='ok'>ok</option><option value='error'>error</option><option value='unknown'>unknown</option>
            </select>
            <select id='fReco' class='lg:col-span-2 block w-full rounded-md border-stone-300 shadow-sm text-sm focus:focus:border-zinc-500 focus:ring-zinc-500'>
              <option value='all'>验证: 全部</option><option value='GO_DRY_RUN'>GO_DRY_RUN</option><option value='NEEDS_MORE_ITERATION'>NEEDS_MORE_ITERATION</option><option value='N/A'>N/A</option>
            </select>
            <select id='fSort' class='lg:col-span-3 block w-full rounded-md border-stone-300 shadow-sm text-sm focus:focus:border-zinc-500 focus:ring-zinc-500'>
              <option value='time_desc'>时间 ↓</option><option value='time_asc'>时间 ↑</option><option value='score_desc'>分数 ↓</option><option value='score_asc'>分数 ↑</option>
            </select>
          </div>
          <div class='flex flex-wrap items-center gap-4 text-xs text-zinc-600'>
            <label class='inline-flex items-center gap-2'><input id='fImp' type='checkbox' class='h-4 w-4 rounded border-stone-300 text-zinc-700 focus:ring-zinc-500'>仅 improved=true</label>
            <label class='inline-flex items-center gap-2'><input id='fAuto' type='checkbox' class='h-4 w-4 rounded border-stone-300 text-zinc-700 focus:ring-zinc-500' checked>自动刷新</label>
            <span id='rowHint' class='text-zinc-500'>-</span>
          </div>
        </div>

        <div class='overflow-auto max-h-[680px]'>
          <table class='min-w-[1280px] w-full divide-y divide-stone-200 text-xs'>
            <thead class='bg-stone-100 sticky top-0'>
              <tr class='[&>th]:px-3 [&>th]:py-2 [&>th]:text-left [&>th]:font-semibold [&>th]:text-zinc-600'>
                <th>runId</th><th>status</th><th>source</th><th>candidate</th><th>improved</th><th>validation</th><th>seedRepo</th><th>seedPath</th><th>promote</th><th>deploy</th><th>finishedAt</th>
              </tr>
            </thead>
            <tbody id='runTable' class='divide-y divide-stone-100 bg-white [&>tr>td]:px-3 [&>tr>td]:py-2'></tbody>
          </table>
        </div>
      </section>

      <aside class='xl:col-span-4 space-y-4'>
        <section class='bg-stone-50 border border-stone-200 rounded-xl p-3 shadow-sm'>
          <h3 class='text-sm font-semibold text-zinc-800 mb-2'>Cycle 对比（最近 8 条）</h3>
          <div id='cycleCompare' class='space-y-2'></div>
        </section>

        <section class='bg-stone-50 border border-stone-200 rounded-xl p-3 shadow-sm'>
          <h3 class='text-sm font-semibold text-zinc-800 mb-2'>Gates 热力色块（最近 12 条）</h3>
          <div id='gatesHeat' class='space-y-1 text-[11px]'></div>
        </section>

        <section class='bg-stone-50 border border-stone-200 rounded-xl p-3 shadow-sm'>
          <h3 class='text-sm font-semibold text-zinc-800 mb-2'>Run Diff（当前 vs 上一条）</h3>
          <pre id='runDiff' class='rounded-md bg-stone-100 border border-stone-200 p-2 text-[11px] max-h-44 overflow-auto'>请选择左侧 run</pre>
        </section>

        <section class='bg-stone-50 border border-stone-200 rounded-xl p-3 shadow-sm'>
          <div class='flex items-center justify-between mb-2'>
            <h3 class='text-sm font-semibold text-zinc-800'>Run 详情</h3>
            <div class='inline-flex rounded-md shadow-sm'>
              <button class='tabBtn relative inline-flex items-center rounded-l-md px-2 py-1 text-xs font-medium bg-zinc-700 text-white' data-tab='meta'>摘要</button>
              <button class='tabBtn relative -ml-px inline-flex items-center rounded-r-md px-2 py-1 text-xs font-medium bg-white border border-stone-300 text-zinc-700' data-tab='json'>JSON</button>
            </div>
          </div>
          <pre id='boxMeta' class='rounded-md bg-stone-100 border border-stone-200 p-2 text-[11px] max-h-56 overflow-auto'>请选择左侧 run</pre>
          <pre id='boxJson' class='hidden rounded-md bg-stone-100 border border-stone-200 p-2 text-[11px] max-h-56 overflow-auto'></pre>
        </section>

        <section class='bg-stone-50 border border-stone-200 rounded-xl p-3 shadow-sm'>
          <div class='flex items-center justify-between mb-2'>
            <h3 class='text-sm font-semibold text-zinc-800'>日志预览</h3>
            <div class='inline-flex rounded-md shadow-sm'>
              <button class='logBtn relative inline-flex items-center rounded-l-md px-2 py-1 text-xs font-medium bg-white border border-stone-300 text-zinc-700' data-kind='iterate'>iterate</button>
              <button class='logBtn relative -ml-px inline-flex items-center px-2 py-1 text-xs font-medium bg-white border border-stone-300 text-zinc-700' data-kind='bridge'>bridge</button>
              <button class='logBtn relative -ml-px inline-flex items-center rounded-r-md px-2 py-1 text-xs font-medium bg-white border border-stone-300 text-zinc-700' data-kind='validation'>validation</button>
            </div>
          </div>
          <pre id='boxLog' class='rounded-md bg-stone-100 border border-stone-200 p-2 text-[11px] max-h-56 overflow-auto'>点击上方按钮加载</pre>
        </section>

        <section class='bg-stone-50 border border-stone-200 rounded-xl p-3 shadow-sm'>
          <h3 class='text-sm font-semibold text-zinc-800 mb-2'>Scout Top</h3>
          <pre id='boxScout' class='rounded-md bg-stone-100 border border-stone-200 p-2 text-[11px] max-h-48 overflow-auto'>loading...</pre>
        </section>

        <section class='bg-stone-50 border border-stone-200 rounded-xl p-3 shadow-sm'>
          <h3 class='text-sm font-semibold text-zinc-800 mb-2'>Service Journal</h3>
          <pre id='boxJournal' class='rounded-md bg-stone-100 border border-stone-200 p-2 text-[11px] max-h-64 overflow-auto'>loading...</pre>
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
  function dcls(v){
    if(v === null || v === undefined || isNaN(v)) return 'text-zinc-500';
    return v >= 0 ? 'text-emerald-600' : 'text-rose-600';
  }
  function badge(text, cls){ return '<span class="inline-flex items-center rounded-full border px-2 py-0.5 text-[11px] font-medium '+cls+'">'+esc(text)+'</span>'; }
  function gateBadge(v){
    if(v === true) return badge('PASS','border-emerald-200 bg-emerald-50 text-emerald-700');
    if(v === false) return badge('FAIL','border-rose-200 bg-rose-50 text-rose-700');
    return badge('N/A','border-stone-200 bg-stone-100 text-zinc-600');
  }
  function heatClass(v, minv, maxv){
    var x = n(v);
    if(x === null) return 'bg-stone-100 text-zinc-700';
    var span = (maxv - minv) || 1;
    var t = (x - minv) / span;
    if(t < 0.2) return 'bg-rose-100 text-rose-700';
    if(t < 0.4) return 'bg-amber-100 text-amber-700';
    if(t < 0.6) return 'bg-yellow-100 text-yellow-700';
    if(t < 0.8) return 'bg-lime-100 text-lime-700';
    return 'bg-emerald-100 text-emerald-700';
  }

  function showErr(msg){ $('errorBox').classList.remove('hidden'); $('errorBox').textContent = msg; }
  function clearErr(){ $('errorBox').classList.add('hidden'); $('errorBox').textContent = ''; }

  async function fetchJSON(url){
    var r = await fetch(url, {cache: 'no-store'});
    var t = await r.text();
    try { return JSON.parse(t); }
    catch(e){ throw new Error('JSON 解析失败: ' + e.message + ' @ ' + url + '\\n' + t.slice(0,220)); }
  }

  function sortedRuns(arr){
    return (arr || []).slice().sort(function(a,b){
      var ta = Date.parse(a.finishedAt || a.startedAt || '1970-01-01') || 0;
      var tb = Date.parse(b.finishedAt || b.startedAt || '1970-01-01') || 0;
      return tb - ta;
    });
  }

  function renderStatus(s){
    $('badgeTime').textContent = '更新时间 ' + (s.time || '-');

    var live = s.live || {};
    $('liveRun').textContent = live.runId || '-';
    $('liveIter').textContent = (live.currentIter || 0) + '/' + (live.totalIter || 0);
    $('liveDone').textContent = String(live.doneIter || 0);
    $('liveStage').textContent = live.stage || '-';
    $('liveLine').textContent = live.lastLine || '-';
    $('liveScore').textContent = num(live.lastScore);

    if (live.active) {
      $('liveBadge').textContent = 'running';
      $('liveBadge').className = 'inline-flex items-center rounded-full border px-2 py-0.5 text-[11px] font-medium border-emerald-200 bg-emerald-50 text-emerald-700';
    } else {
      $('liveBadge').textContent = 'idle';
      $('liveBadge').className = 'inline-flex items-center rounded-full border px-2 py-0.5 text-[11px] font-medium border-stone-200 bg-stone-100 text-zinc-700';
    }

    var svc = ((s.services||{}).rd_optimize_qlib)||{};
    var ok = svc.ActiveState === 'active' || (svc.ActiveState === 'inactive' && svc.Result === 'success');
    $('badgeSvc').textContent = 'rd-optimize-qlib ' + (ok ? '正常' : '异常');
    $('badgeSvc').className = 'inline-flex items-center rounded-md px-3 py-1 text-xs font-medium ' + (ok
      ? 'bg-emerald-50 text-emerald-700 border border-emerald-200'
      : 'bg-rose-50 text-rose-700 border border-rose-200');

    var agg = (((s.continuous||{}).aggregates)||{});
    var st = (((s.continuous||{}).state)||{});
    var ls = (((s.continuous||{}).lastSummary)||{});
    var scores = ls.scores || {};

    $('kRuns').textContent = agg.count || 0;
    $('kRunsSub').textContent = 'improved: ' + (agg.improved_count || 0);
    $('kBest').textContent = num(agg.best_candidate_score);
    $('kBestRun').textContent = agg.best_run_id || '-';
    $('kLast').textContent = num(scores.currentCandidate);
    $('kLastSub').textContent = 'source=' + (scores.source || '-') + ' | state.best=' + num(st.bestScore);

    var reco = agg.validation_reco_count || {};
    var recos = [];
    for (var k in reco){ recos.push(k + ':' + reco[k]); }
    $('kReco').textContent = recos.join(' | ') || '-';

    var topSeed = (agg.seed_repo_top || [])[0];
    $('kSeed').textContent = topSeed ? (topSeed[0] + ' (' + topSeed[1] + ')') : '-';

    var p = s.progress || {};
    var cur = p.current_cycle || 0;
    var done = p.completed_cycle || 0;
    var maxc = p.max_cycle || Math.max(cur, done, 1);
    $('cycleText').textContent = cur + '/' + maxc;
    $('cycleDone').textContent = String(done);
    $('cycleState').textContent = p.finished ? '状态: 已完成' : '状态: 运行中';
    $('cycleBar').style.width = Math.max(0, Math.min(100, Math.round(done / Math.max(1,maxc) * 100))) + '%';

    var scout = ((s.scout||{}).topCandidates)||[];
    if(!scout.length) $('boxScout').textContent = '暂无 scout 数据';
    else {
      var lines = [];
      for(var i=0;i<Math.min(12, scout.length);i++){
        var x = scout[i];
        lines.push((i+1)+'. score=' + x.score + ' | ' + x.repo + ' :: ' + x.path);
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

    $('rowHint').textContent = '显示 ' + FILTERED.length + ' / ' + RUNS.length + ' 条';
    renderRunTable();
    renderCycleCompare();
    renderGatesHeat();
    renderRunDiff();
  }

  function renderRunTable(){
    var html = '';
    for(var i=0;i<FILTERED.length;i++){
      var r = FILTERED[i];
      var active = SELECTED === r.runId ? 'bg-stone-200' : 'hover:bg-stone-100';
      var stBadge = r.status === 'ok'
        ? badge('ok','border-emerald-200 bg-emerald-50 text-emerald-700')
        : badge(r.status || 'unknown','border-rose-200 bg-rose-50 text-rose-700');
      var vr = r.validationReco || 'N/A';
      var vrBadge = vr === 'GO_DRY_RUN'
        ? badge(vr,'border-emerald-200 bg-emerald-50 text-emerald-700')
        : (vr === 'NEEDS_MORE_ITERATION'
            ? badge(vr,'border-amber-200 bg-amber-50 text-amber-700')
            : badge(vr,'border-stone-200 bg-stone-100 text-zinc-700'));

      html += '<tr class="'+active+'" data-run="'+esc(r.runId)+'">'
        + '<td class="font-mono text-[11px]">'+esc(r.runId)+'</td>'
        + '<td>'+stBadge+'</td>'
        + '<td>'+esc(r.scoreSource || '-')+'</td>'
        + '<td class="font-mono">'+esc(num(r.candidateScore))+'</td>'
        + '<td>'+(r.improved===true?badge('Yes','border-emerald-200 bg-emerald-50 text-emerald-700'):badge('No','border-rose-200 bg-rose-50 text-rose-700'))+'</td>'
        + '<td>'+vrBadge+'</td>'
        + '<td class="font-mono">'+esc(r.seedRepo || '-')+'</td>'
        + '<td class="font-mono">'+esc(r.seedPath || '-')+'</td>'
        + '<td>'+(r.promoted===true?'Yes':'No')+'</td>'
        + '<td>'+(r.deployed===true?'Yes':'No')+'</td>'
        + '<td class="font-mono text-[11px]">'+esc(r.finishedAt || '-')+'</td>'
        + '</tr>';
    }
    if(!html){
      html = '<tr><td colspan="11" class="px-3 py-8 text-zinc-500 text-center">无匹配数据（请调整筛选条件）</td></tr>';
    }
    $('runTable').innerHTML = html;

    var rows = document.querySelectorAll('#runTable tr[data-run]');
    for(var j=0;j<rows.length;j++){
      rows[j].addEventListener('click', function(){ pickRun(this.getAttribute('data-run')); });
    }
  }

  function renderCycleCompare(){
    var items = FILTERED.slice(0, 8);
    if(!items.length){ $('cycleCompare').innerHTML = '<div class="text-xs text-zinc-500">暂无数据</div>'; return; }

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

      html += '<div class="rounded-lg border border-stone-200 bg-stone-100 p-2">'
        + '<div class="flex items-center justify-between text-[11px]">'
        + '<span class="font-mono text-zinc-700">#'+esc(shortRun(r.runId))+'</span>'
        + '<span class="font-mono '+dcls(d)+'">Δ '+esc(delta(d))+'</span>'
        + '</div>'
        + '<div class="mt-1 flex items-center justify-between text-xs">'
        + '<span class="font-mono">cand '+esc(num(c))+'</span>'
        + '<span class="font-mono text-zinc-500">qlib '+esc(num(r.qlibScore))+' · pa '+esc(num(r.priceactionScore))+'</span>'
        + '</div>'
        + '<div class="mt-1 h-2 w-full rounded-full bg-stone-200 overflow-hidden"><div class="h-2 rounded-full bg-zinc-700" style="width:'+w+'%"></div></div>'
        + '<div class="mt-2 flex gap-1">'+gateBadge(gates.qlib)+' '+gateBadge(gates.pa_quality)+'</div>'
        + '</div>';
    }
    $('cycleCompare').innerHTML = html;
  }

  function renderGatesHeat(){
    var rows = FILTERED.slice(0, 12);
    if(!rows.length){ $('gatesHeat').innerHTML = '<div class="text-xs text-zinc-500">暂无数据</div>'; return; }

    var vals = rows.map(function(r){ return n(r.candidateScore); }).filter(function(x){ return x !== null; });
    var minv = vals.length ? Math.min.apply(null, vals) : 0;
    var maxv = vals.length ? Math.max.apply(null, vals) : 1;

    var html = '<div class="grid grid-cols-[80px_1fr_62px_62px] gap-1 text-zinc-600 mb-1">'
      + '<div class="px-2 py-1">run</div><div class="px-2 py-1">candidate</div><div class="px-2 py-1">qlib</div><div class="px-2 py-1">pa</div></div>';

    for(var i=0;i<rows.length;i++){
      var r = rows[i];
      var g = r.validationGates || {};
      var qcls = g.qlib === true ? 'bg-emerald-50 border-emerald-200 text-emerald-700' : (g.qlib === false ? 'bg-rose-50 border-rose-200 text-rose-700' : 'bg-stone-100 border-stone-200 text-zinc-600');
      var pcls = g.pa_quality === true ? 'bg-emerald-50 border-emerald-200 text-emerald-700' : (g.pa_quality === false ? 'bg-rose-50 border-rose-200 text-rose-700' : 'bg-stone-100 border-stone-200 text-zinc-600');
      var hcls = heatClass(r.candidateScore, minv, maxv);
      html += '<div class="grid grid-cols-[80px_1fr_62px_62px] gap-1">'
        + '<div class="px-2 py-1 rounded-md bg-stone-100 border border-stone-200 font-mono">'+esc(shortRun(r.runId))+'</div>'
        + '<div class="px-2 py-1 rounded-md border border-stone-200 font-mono '+hcls+'">'+esc(num(r.candidateScore))+'</div>'
        + '<div class="px-2 py-1 rounded-md border text-center '+qcls+'">'+(g.qlib===true?'✓':(g.qlib===false?'✕':'·'))+'</div>'
        + '<div class="px-2 py-1 rounded-md border text-center '+pcls+'">'+(g.pa_quality===true?'✓':(g.pa_quality===false?'✕':'·'))+'</div>'
        + '</div>';
    }
    $('gatesHeat').innerHTML = html;
  }

  function renderRunDiff(){
    if(!SELECTED){ $('runDiff').textContent = '请选择左侧 run'; return; }
    var arr = sortedRuns(FILTERED.length ? FILTERED : RUNS);
    var idx = -1;
    for(var i=0;i<arr.length;i++) if(arr[i].runId === SELECTED) { idx = i; break; }
    if(idx < 0){ $('runDiff').textContent = '当前选择不在列表中'; return; }

    var cur = arr[idx];
    var prev = arr[idx+1] || null;
    if(!prev){ $('runDiff').textContent = '没有上一条可对比'; return; }

    var dc = (n(cur.candidateScore)!==null && n(prev.candidateScore)!==null) ? (n(cur.candidateScore)-n(prev.candidateScore)) : null;
    var dq = (n(cur.qlibScore)!==null && n(prev.qlibScore)!==null) ? (n(cur.qlibScore)-n(prev.qlibScore)) : null;
    var dp = (n(cur.priceactionScore)!==null && n(prev.priceactionScore)!==null) ? (n(cur.priceactionScore)-n(prev.priceactionScore)) : null;

    var lines = [];
    lines.push('current:  ' + (cur.runId || '-'));
    lines.push('baseline: ' + (prev.runId || '-'));
    lines.push('');
    lines.push('candidate Δ: ' + delta(dc));
    lines.push('qlib      Δ: ' + delta(dq));
    lines.push('pa        Δ: ' + delta(dp));
    lines.push('');
    lines.push('validation: ' + (cur.validationReco || 'N/A') + '  <-  ' + (prev.validationReco || 'N/A'));

    var cg = cur.validationGates || {};
    var pg = prev.validationGates || {};
    lines.push('gates.qlib: ' + String(cg.qlib) + ' <- ' + String(pg.qlib));
    lines.push('gates.pa_quality: ' + String(cg.pa_quality) + ' <- ' + String(pg.pa_quality));
    lines.push('');
    lines.push('seedRepo:');
    lines.push('  ' + (cur.seedRepo || '-'));
    lines.push('  <- ' + (prev.seedRepo || '-'));
    lines.push('seedPath:');
    lines.push('  ' + (cur.seedPath || '-'));
    lines.push('  <- ' + (prev.seedPath || '-'));

    $('runDiff').textContent = lines.join('\\n');
  }

  function metaFromRun(r){
    var s = (r && r.scores) || {};
    var v = (r && r.validation) || {};
    var e = (v && v.evaluation) || {};
    var seed = (r && r.seed) || {};
    var c = (seed && seed.candidate) || {};

    return [
      'runId: ' + (r && r.runId || '-'),
      'status: ' + (r && r.status || '-'),
      'scoreSource: ' + (s.source || '-'),
      'candidate: ' + num(s.currentCandidate),
      'previousBest: ' + num(s.previousBest),
      'improved: ' + (s.improved === true),
      'validation: ' + (e.recommendation || '-'),
      'gates: ' + JSON.stringify(e.gates || {}),
      'seedMethod: ' + (seed.method || '-'),
      'seedRepo: ' + (c.repo || '-'),
      'seedPath: ' + (c.path || '-'),
      'promoted: ' + !!(r && r.promotion && r.promotion.promoted),
      'deployed: ' + !!(r && r.deploy && r.deploy.active),
      'startedAt: ' + (r && r.startedAt || '-'),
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
      $('boxJson').textContent = JSON.stringify(r, null, 2);
      $('boxLog').textContent = '点击上方按钮加载';
    } catch (e) {
      showErr('加载 run 详情失败: ' + e.message);
    }
  }

  async function loadLog(kind){
    if(!SELECTED) return;
    try {
      var d = await fetchJSON('/api/log?runId=' + encodeURIComponent(SELECTED) + '&kind=' + encodeURIComponent(kind) + '&tail=220');
      $('boxLog').textContent = d.text || '(empty)';
    } catch (e) {
      showErr('日志加载失败: ' + e.message);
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
      showErr('加载失败: ' + e.message);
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
      showErr('自动刷新失败: ' + e.message);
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
          tabs[j].className = 'tabBtn relative inline-flex items-center px-2 py-1 text-xs font-medium bg-white border border-stone-300 text-zinc-700';
        }
        var isFirst = this.getAttribute('data-tab') === 'meta';
        this.className = 'tabBtn relative inline-flex items-center px-2 py-1 text-xs font-medium bg-zinc-700 text-white';
        if(isFirst){
          this.classList.add('rounded-l-md');
          tabs[1].classList.add('rounded-r-md');
        } else {
          this.classList.add('rounded-r-md');
          tabs[0].classList.add('rounded-l-md');
        }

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
        for(var nidx=0;nidx<logs.length;nidx++) logs[nidx].className = logs[nidx].className.replace(' bg-zinc-700 text-white',' bg-white border border-stone-300 text-zinc-700');
        this.className = this.className.replace(' bg-white border border-stone-300 text-zinc-700',' bg-zinc-700 text-white');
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
