/**
 * DSH 插件：调参实验记录器（Tuning Recorder）v2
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
import { appendFileSync, existsSync, mkdirSync, readFileSync } from 'node:fs'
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

function execNvidia(args: string[]): Promise<string | null> {
  return new Promise((resolve) => {
    execFile('nvidia-smi', args, { timeout: 2000 }, (err, stdout) => {
      resolve(err ? null : stdout)
    })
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
          .filter((p) => !Number.isNaN(p.mib))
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
  if (process.env.LOCALAPPDATA) {
    candidates.push(join(process.env.LOCALAPPDATA, 'Llama', 'models.user.ini'))
  }
  for (const path of candidates) {
    try {
      if (existsSync(path)) {
        const content = readFileSync(path, 'utf-8')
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
const stepSnapshots = new Map<string, { snapshot: ConfigSnapshot | null; vram: VramInfo | null }>()

export function apply(ctx: Context) {
  mkdirSync(DATA_DIR, { recursive: true })
  console.log('[local-llm-monitor] 已启用（v2）')

  ctx.on('agent/pre-step', async (payload, next) => {
    const snapshot = llamaConfigSnapshot()
    samplerAcquire()
    const key = `${payload.turn}/${payload.step}`
    // 显存基线异步采样，不阻塞步骤；采样时刻随记录保存以便对齐审计
    stepSnapshots.set(key, { snapshot, vram: null })
    void queryVram().then((vram) => {
      const entry = stepSnapshots.get(key)
      if (entry && entry.snapshot === snapshot) entry.vram = vram // finish 已删除则忽略迟到结果
    })
    return next()
  })

  ctx.on('agent/request-finish', async (payload, next) => {
    // 入口同步拷贝白名单原始值，避免 next() 后读到下游改动
    const copied = {
      turn: payload.turn,
      step: payload.step,
      provider: payload.config.provider,
      model: payload.config.model,
      maxTokens: payload.config.maxTokens ?? null,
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
