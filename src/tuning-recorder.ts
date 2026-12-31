/**
 * DSH 插件：dsh-local-llm-monitor v0.3.2
 *
 * 监听 agent/pre-step 与 agent/request-finish：
 * - pre-step 时同步取配置指纹快照（实验分界的起点）并采样显存基线；
 * - request-finish 时入口同步拷贝白名单原始值，先 next() 放行，
 *   记录经有界串行队列异步落盘，绝不拖慢请求完成路径。
 *
 * 记录追加到 ~/.dsh-local-llm-monitor/records.jsonl，不注册工具，零 token 开销。
 * 指标口径：duration 为端到端耗时（含排队/prefill），不命名为 decode 速度；
 * 缓存命中率在 usage 字段语义确认前只记录原始计数，不计算比率。
 */
import type { Context } from '@deepseek-ai/cordis'
import { execFile } from 'node:child_process'
import { appendFileSync, closeSync, existsSync, lstatSync, mkdirSync, openSync, readFileSync, readSync, renameSync, statSync, writeFileSync } from 'node:fs'
import { homedir } from 'node:os'
import { join } from 'node:path'
import { createHash, randomUUID } from 'node:crypto'

export const name = 'local-llm-monitor'

const SCHEMA_VERSION = 2
const DATA_DIR = join(homedir(), '.dsh-local-llm-monitor')
const LOG_FILE = join(DATA_DIR, 'records.jsonl')
const VRAM_WARN_FREE_MIB = 512 // 瓶颈是几百 MiB 量级，阈值与之匹配
const QUEUE_MAX = 100
const RUN_ID = randomUUID()

let seq = 0
let dropped = 0
let lastFingerprint: string | null = null
let queue: Promise<void> = Promise.resolve()
let pending = 0

interface VramInfo {
  gpu_index: number
  used_mib: number
  free_mib: number
  total_mib: number
  sampled_at: number
  query_ms: number
  processes: { name: string; mib: number }[] | null // null = 查询失败，区别于空名单
}

const NVIDIA_SMI =
  process.platform === 'win32' && process.env.SystemRoot
    ? join(process.env.SystemRoot, 'System32', 'nvidia-smi.exe')
    : 'nvidia-smi'
function execNvidia(args: string[]): Promise<string | null> {
  return new Promise((resolve) => {
    execFile(
      NVIDIA_SMI,
      args,
      { timeout: 2000, maxBuffer: 1024 * 1024, windowsHide: true },
      (err, stdout) => resolve(err ? null : stdout),
    )
  })
}

async function queryVram(): Promise<VramInfo | null> {
  const started = Date.now()
  // 两查询并行，同一时刻快照；free 直接查 memory.free，不推导
  const [gpuOut, procOut] = await Promise.all([
    execNvidia([
      '--query-gpu=index,memory.used,memory.free,memory.total',
      '--format=csv,noheader,nounits',
    ]),
    execNvidia([
      '--query-compute-apps=process_name,used_memory',
      '--format=csv,noheader,nounits',
    ]),
  ])
  if (gpuOut === null) return null
  const firstLine = gpuOut.trim().split('\n')[0] // 单卡环境取第一块，记录 index
  const nums = firstLine.split(',').map((s) => parseInt(s.trim(), 10))
  if (nums.length < 4 || nums.some((n) => Number.isNaN(n) || n < 0)) return null
  const processes =
    procOut === null
      ? null
      : procOut
          .trim()
          .split('\n')
          .filter(Boolean)
          .map((line) => {
            const idx = line.lastIndexOf(',')
            return {
              name: line.slice(0, idx).trim().split(/[\\/]/).pop() ?? '',
              mib: parseInt(line.slice(idx + 1).trim(), 10),
            }
          })
          .filter((p) => Number.isInteger(p.mib) && p.mib >= 0 && p.name.length > 0)
          .map((p) => ({ name: p.name.replace(/[\u0000-\u001f\u007f]/g, '').slice(0, 100), mib: p.mib }))
  return {
    gpu_index: nums[0],
    used_mib: nums[1],
    free_mib: nums[2],
    total_mib: nums[3],
    sampled_at: started,
    query_ms: Date.now() - started,
    processes,
  }
}

interface ConfigSnapshot {
  path: string
  fingerprint: string
}

/** 只读文件算指纹，不保留 content；记录来源路径以便分辨跟踪的是哪个文件。 */
function llamaConfigSnapshot(): ConfigSnapshot | null {
  const candidates = [join(homedir(), '.llama', 'models.user.ini')]
  const lad = process.env.LOCALAPPDATA
  if (lad && /^[A-Za-z]:\\/.test(lad)) {
    candidates.push(join(lad, 'Llama', 'models.user.ini'))
  }
  for (const path of candidates) {
    try {
      if (existsSync(path)) {
        const st = statSync(path)
        if (!st.isFile() || st.size > 1024 * 1024) continue
        const content = readFileSync(path)
        return {
          path,
          fingerprint:
            'sha256:' + createHash('sha256').update(content).digest('hex').slice(0, 16),
        }
      }
    } catch (err) {
      console.log(`[local-llm-monitor] 读取配置失败 ${path}:`, err)
    }
  }
  return null
}

/** usage 数值白名单 + 类型校验，畸形值记 null 而非 NaN/0。 */
function sanitizeUsage(usage: unknown): Record<string, number | null> | null {
  if (typeof usage !== 'object' || usage === null) return null
  const src = usage as Record<string, unknown>
  const out: Record<string, number | null> = {}
  for (const key of [
    'inputTokens',
    'outputTokens',
    'totalTokens',
    'cacheReadTokens',
    'cacheWriteTokens',
    'reasoningTokens',
  ]) {
    const v = src[key]
    out[key] = typeof v === 'number' && Number.isFinite(v) && v >= 0 ? v : null
  }
  return out
}

const REASON_KINDS = new Set(['stop', 'length', 'tool_calls', 'error', 'aborted', 'unknown'])
function sanitizeReason(reason: unknown): string {
  const kind =
    typeof reason === 'object' && reason !== null
      ? (reason as { kind?: unknown }).kind
      : reason
  return typeof kind === 'string' && REASON_KINDS.has(kind) ? kind : 'unknown'
}


// ---- 全局共享周期采样器（R1/R8）----
// 仅在有活跃请求时每 2 秒采一次 memory.free，多个并发请求共享同一采样流，
// 避免每步多次 spawn；记录请求窗口内最小 free，捕捉中途尖峰抢占。
const SAMPLE_INTERVAL_MS = 2000
let activeRequests = 0
let samplerTimer: ReturnType<typeof setInterval> | null = null
let sampleWindow: { at: number; free_mib: number }[] = []

let sampling = false
async function sampleFreeOnce() {
  if (sampling) return // 单飞：慢查询不堆叠
  sampling = true
  const startedAt = Date.now()
  try {
  const out = await execNvidia([
    '--query-gpu=memory.free',
    '--format=csv,noheader,nounits',
  ])
  if (out === null) return
  const free = parseInt(out.trim().split('\n')[0].trim(), 10)
  if (Number.isNaN(free) || free < 0) return
  sampleWindow.push({ at: startedAt, free_mib: free })
  // 只保留最近 10 分钟样本
  const cutoff = Date.now() - 600_000
  sampleWindow = sampleWindow.filter((s) => s.at >= cutoff)
  } finally {
    sampling = false
  }
}

function samplerAcquire() {
  activeRequests++
  if (samplerTimer === null) {
    void sampleFreeOnce()
    samplerTimer = setInterval(() => void sampleFreeOnce(), SAMPLE_INTERVAL_MS)
    samplerTimer.unref?.()
  }
}

function samplerRelease() {
  activeRequests = Math.max(0, activeRequests - 1)
  if (activeRequests === 0 && samplerTimer !== null) {
    clearInterval(samplerTimer)
    samplerTimer = null
  }
}

function minFreeInWindow(start: number, end: number) {
  const inWindow = sampleWindow.filter((s) => s.at >= start && s.at <= end)
  if (inWindow.length === 0) return null
  return {
    min_free_mib: Math.min(...inWindow.map((s) => s.free_mib)),
    sample_count: inWindow.length,
    interval_ms: SAMPLE_INTERVAL_MS,
  }
}

// pre-step 快照：turn/step → {指纹, 路径, 显存基线}

// ---- 本地 HTML 报表 ----
// 节流生成 ~/.dsh-local-llm-monitor/report.html：显存余量曲线、端到端吞吐、
// 按配置指纹分组对比。纯内嵌数据与 canvas，无外部依赖，不上传。
function buildReportHtml(data: string): string {
  return `<!DOCTYPE html><html lang="zh"><head><meta charset="utf-8">
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'">
<title>dsh-local-llm-monitor 报表</title>
<style>body{background:#050807;color:#c8ffd8;font-family:ui-monospace,Consolas,monospace;margin:24px}h1{color:#00ff88;font-size:20px}h2{color:#00e5ff;font-size:15px;margin-top:28px}canvas{width:100%;height:220px;background:#0a120d;border:1px solid #1d3a28}table{border-collapse:collapse;font-size:13px}td,th{border:1px solid #1d3a28;padding:4px 10px;text-align:right}th{color:#00e5ff}.warn{color:#ffb300}</style></head><body>
<h1>> dsh-local-llm-monitor</h1><p id="meta"></p>
<h2>## 显存余量 (MiB，窗口最小 free)</h2><canvas id="vram"></canvas>
<h2>## 端到端吞吐 (tok/s，含 prefill)</h2><canvas id="tps"></canvas>
<h2>## 按配置指纹 + 模型分组（ambiguous 轮次单独列出）</h2><div id="groups"></div>
<script>
const R = ${data};
document.getElementById('meta').textContent = '记录 ' + R.length + ' 条 · 生成于 ' + new Date().toLocaleString();
function line(id, pts, color, warnBelow) {
  const c = document.getElementById(id), x = c.getContext('2d');
  c.width = c.clientWidth * 2; c.height = 440;
  const vals = pts.filter(v => v != null);
  if (!vals.length) { x.fillStyle = '#5a7a63'; x.font = '28px monospace'; x.fillText('暂无数据', 20, 60); return; }
  const max = Math.max(...vals) * 1.1, min = Math.min(0, ...vals);
  const px = i => 20 + i * (c.width - 40) / Math.max(1, pts.length - 1);
  const py = v => c.height - 30 - (v - min) / (max - min) * (c.height - 60);
  if (warnBelow != null) { x.strokeStyle = '#ffb300'; x.setLineDash([6,6]); x.beginPath(); x.moveTo(0, py(warnBelow)); x.lineTo(c.width, py(warnBelow)); x.stroke(); x.setLineDash([]); }
  x.strokeStyle = color; x.lineWidth = 2.5; x.beginPath(); let started = false;
  pts.forEach((v, i) => { if (v == null) { started = false; return; } const X = px(i), Y = py(v); started ? x.lineTo(X, Y) : x.moveTo(X, Y); started = true; });
  x.stroke();
  x.fillStyle = '#5a7a63'; x.font = '24px monospace'; x.fillText('max ' + Math.round(Math.max(...vals)), 20, 34);
}
line('vram', R.map(r => r.vram_min_free), '#00ff88', 512);
line('tps', R.map(r => r.end_to_end_output_tok_s), '#00e5ff', null);
const G = {};
for (const r of R) {
  const k = (r.config_ambiguous ? '(ambiguous) ' : '') + (r.config_fingerprint ?? '(无配置)') + ' · ' + (r.model ?? '(未知模型)');
  (G[k] ??= []).push(r);
}
const table = document.createElement('table');
const head = document.createElement('tr');
for (const h of ['配置指纹 · 模型','轮次','平均 tok/s','平均耗时 s','最小显存余量 MiB','显存风险轮次']) {
  const th = document.createElement('th'); th.textContent = h; head.appendChild(th);
}
table.appendChild(head);
const avg = a => a.length ? (a.reduce((s, v) => s + v, 0) / a.length).toFixed(1) : '-';
for (const [k, rs] of Object.entries(G)) {
  const tps = rs.map(r => r.end_to_end_output_tok_s).filter(v => v != null);
  const dur = rs.map(r => r.duration_ms).filter(v => v != null);
  const free = rs.map(r => r.vram_min_free).filter(v => v != null);
  const tr = document.createElement('tr');
  const cells = [k, String(rs.length), avg(tps), dur.length ? (avg(dur)/1000).toFixed(1) : '-', free.length ? String(Math.min(...free)) : '-', String(rs.filter(r => r.vram_risk).length)];
  cells.forEach((v, i) => {
    const td = document.createElement('td'); td.textContent = v;
    if (i === 4 && free.length && Math.min(...free) < 512) td.className = 'warn';
    tr.appendChild(td);
  });
  table.appendChild(tr);
}
document.getElementById('groups').appendChild(table);
<\/script></body></html>`
}

const REPORT_FILE = join(DATA_DIR, 'report.html')
let lastReportAt = 0
function maybeWriteReport() {
  const now = Date.now()
  if (now - lastReportAt < 30_000) return
  lastReportAt = now
  try {
    const size = statSync(LOG_FILE).size
    const tail = Math.min(size, 2 * 1024 * 1024)
    const buf = Buffer.alloc(tail)
    const fd = openSync(LOG_FILE, 'r')
    readSync(fd, buf, 0, tail, size - tail)
    closeSync(fd)
    const lines = buf.toString('utf-8').split('\n').filter(Boolean).slice(-500)
    const records = lines
      .map((l) => { try { return JSON.parse(l) } catch { return null } })
      .filter(Boolean)
      .map((r: any) => ({
        duration_ms: r.duration_ms ?? null,
        end_to_end_output_tok_s: r.end_to_end_output_tok_s ?? null,
        vram_min_free: r.vram_window_min_free?.min_free_mib ?? r.vram_after?.free_mib ?? null,
        vram_risk: !!r.vram_risk,
        config_fingerprint: typeof r.config_fingerprint === 'string' ? r.config_fingerprint : null,
        config_ambiguous: !!r.config_ambiguous,
        model: typeof r.model === 'string' ? r.model.slice(0, 100) : null,
      }))
    const data = JSON.stringify(records).replace(/</g, '\\u003c')
    const html = buildReportHtml(data)
    const tmp = REPORT_FILE + '.' + process.pid + '.tmp'
    writeFileSync(tmp, html, 'utf-8')
    renameSync(tmp, REPORT_FILE)
  } catch (err) {
    console.log('[local-llm-monitor] 报表生成失败（不影响记录）:', err)
  }
}

const stepSnapshots = new Map<string, { snapshot: ConfigSnapshot | null; vram: VramInfo | null; at: number }>()
setInterval(() => {
  const cutoff = Date.now() - 30 * 60_000
  for (const [k, v] of stepSnapshots) {
    if (v.at < cutoff) { stepSnapshots.delete(k); samplerRelease() }
  }
}, 60_000).unref?.()<string, { snapshot: ConfigSnapshot | null; vram: VramInfo | null }>()

export function apply(ctx: Context) {
  mkdirSync(DATA_DIR, { recursive: true, mode: 0o700 })
  if (lstatSync(DATA_DIR).isSymbolicLink()) {
    console.log('[local-llm-monitor] 数据目录是符号链接，拒绝启用')
    return
  }
  console.log('[local-llm-monitor] 已启用（v0.3.2）')

  ctx.on('agent/pre-step', async (payload, next) => {
    const snapshot = llamaConfigSnapshot()
    samplerAcquire()
    const key = `${payload.turn}/${payload.step}`
    // 显存基线异步采样，不阻塞步骤；采样时刻随记录保存以便对齐审计
    stepSnapshots.set(key, { snapshot, vram: null, at: Date.now() })
    void queryVram().then((vram) => {
      const entry = stepSnapshots.get(key)
      if (entry && entry.snapshot === snapshot) entry.vram = vram // finish 已删除则忽略迟到结果
    })
    return next()
  })

  ctx.on('agent/request-finish', async (payload, next) => {
    // 入口同步拷贝白名单原始值，避免 next() 后读到下游改动
    const clean = (v: unknown) =>
      typeof v === 'string' ? v.replace(/[\u0000-\u001f\u007f]/g, '').slice(0, 200) : null
    const copied = {
      turn: payload.turn,
      step: payload.step,
      provider: clean(payload.config?.provider),
      model: clean(payload.config?.model),
      maxTokens:
        typeof payload.config?.maxTokens === 'number' && Number.isFinite(payload.config.maxTokens)
          ? payload.config.maxTokens
          : null,
      reasonKind: sanitizeReason(payload.reason),
      usage: sanitizeUsage(payload.usage),
      startTime: payload.startTime,
      endTime: payload.endTime,
    }
    const postSnapshotAtFinish = llamaConfigSnapshot()
    const mySeq = ++seq
    const action = next()

    const task = async () => {
      try {
        const key = `${copied.turn}/${copied.step}`
        const pre = stepSnapshots.get(key)
        stepSnapshots.delete(key)
        const postSnapshot = postSnapshotAtFinish
        const preFp = pre?.snapshot?.fingerprint ?? null
        const postFp = postSnapshot?.fingerprint ?? null
        // 步骤内配置变化 → ambiguous，不冒充分界点
        const ambiguous = preFp !== null && postFp !== null && preFp !== postFp
        const configChanged =
          !ambiguous && postFp !== null && lastFingerprint !== null && postFp !== lastFingerprint
        const vramAfter = await queryVram()
        const windowMinFree = minFreeInWindow(copied.startTime, copied.endTime)
        const durationMs = copied.endTime - copied.startTime
        const record = {
          schema_version: SCHEMA_VERSION,
          run_id: RUN_ID,
          seq: mySeq,
          recorded_at: Date.now(),
          turn: copied.turn,
          step: copied.step,
          provider: copied.provider,
          model: copied.model,
          max_tokens: copied.maxTokens,
          reason_kind: copied.reasonKind,
          usage: copied.usage,
          start_time: copied.startTime,
          end_time: copied.endTime,
          duration_ms: durationMs,
          // 端到端吞吐（含排队/prefill），非 decode 速度；分层比较时用
          end_to_end_output_tok_s:
            copied.usage?.outputTokens != null && durationMs > 0
              ? Math.round((copied.usage.outputTokens / (durationMs / 1000)) * 10) / 10
              : null,
          vram_before: pre?.vram ?? null,
          vram_after: vramAfter,
          vram_window_min_free: windowMinFree,
          vram_risk: vramAfter !== null && vramAfter.free_mib < VRAM_WARN_FREE_MIB,
          config_path: postSnapshot?.path ?? pre?.snapshot?.path ?? null,
          config_fingerprint: postFp,
          config_changed: configChanged,
          config_ambiguous: ambiguous,
          dropped_records: dropped,
        }
        appendFileSync(LOG_FILE, JSON.stringify(record) + '\n', 'utf-8')
        maybeWriteReport()
        // append 成功后才更新指纹，写失败不丢分界点
        if (postFp !== null && !ambiguous) lastFingerprint = postFp
        if (configChanged) console.log('[local-llm-monitor] 配置变化，实验分界点已记录')
        if (ambiguous) console.log('[local-llm-monitor] 步骤内配置变化，该轮标记 ambiguous')
        if (record.vram_risk) {
          console.log(`[local-llm-monitor] 显存风险：余量仅 ${vramAfter?.free_mib} MiB`)
        }
      } catch (err) {
        console.log('[local-llm-monitor] 记录失败（不影响请求）:', err)
      } finally {
        samplerRelease() // 配对释放，异常也不泄漏计数
      }
    }

    // 有界串行队列：保序、防积压，超限丢弃并计数
    if (pending >= QUEUE_MAX) {
      dropped++
      samplerRelease() // 记录被丢弃也要释放采样计数
      stepSnapshots.delete(`${copied.turn}/${copied.step}`)
    } else {
      pending++
      queue = queue.then(task, task).finally(() => pending--)
    }
    return action
  })
}
