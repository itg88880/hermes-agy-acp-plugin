import React from 'react'
import { jsx, jsxs } from 'react/jsx-runtime'
import * as sdk from '@hermes/plugin-sdk'
const {
  atom, Badge, Button, host, Popover, PopoverContent, PopoverTrigger,
  profileColor, relativeTime, Separator, StatusDot, STATUSBAR_AREAS,
  Tip, useMutation, useQuery, useQueryClient, useValue, fmtDateTime,
  PALETTE_AREA
} = sdk

const FIVE_MIN = 300_000
const LOGIN_POLL_MS = 2_000
// The login attempt survives a close so reopening the popover resumes the SAME
// attempt instead of starting a second one. Keyed by (connection, profile).
const attempts = new Map()
let activeChipOpener = null

// Stock does not expose focusedProvider. Track the latest owner-qualified
// session.info projection; never infer a provider from the model's name.
const $sessionModelInfo = atom(null)

const DONE = new Set(['verified'])
const FAILED = new Set(['failed', 'error', 'expired', 'cancelled'])
const LOGIN_DETAIL = {
  duplicate_identity_existing_kept: '已保留原账号的登录状态',
  staging_cleanup_failed: '已保留原账号，但本次登录的暂存目录未能清理',
  cancelled_by_operator: '已由用户取消',
  cancelled_during_verify: '取消请求到达前已完成验证并登记账号。',
  cancelling: '正在向后端确认取消…',
  identity_mismatch: '登录账号与额度回执不一致',
  identity_unreadable: '未读取到已登录的 Google 账号',
  launch_failed: '无法打开终端登录窗口',
  register_failed: '账号登记失败',
  sign_in_failed: '终端登录未成功退出',
  timed_out: '登录超时',
  usage_unverified: '额度验证未通过'
}
const loginDetailText = detail => (detail ? LOGIN_DETAIL[detail] || String(detail) : '')
const loginAttemptId = res => {
  const raw = res?.id
  return typeof raw === 'string' && raw ? raw : null
}
const windowLabel = w => ({ '5h': '5h', daily: '日', '24h': '24h', weekly: '周' })[w] || w
const groupLabel = name => name === 'Gemini Models' ? 'Gemini' : name === 'Claude and GPT models' ? 'Claude/GPT' : name
const POOL_LABELS = {gemini: 'Gemini', claude: 'Claude/GPT', argon: 'Argon'}
const isAgyProvider = provider => provider === 'agy-acp' || provider === 'antigravity-native'
// A real 0.4% must not read as "0%": only a true zero says zero.
const percent = w => {
  if (w.disabled === true) return '暂停'
  if (typeof w.remaining !== 'number' || !Number.isFinite(w.remaining)) return '未知'
  if (w.remaining <= 0) return '0%'
  const rounded = Math.round(100 * w.remaining)
  return rounded < 1 ? '<1%' : `${rounded}%`
}
const windowsOf = g => (Array.isArray(g?.windows) ? g.windows : [])
const sortWindows = g => [...windowsOf(g)].sort((a, b) => Number(a.window === 'weekly') - Number(b.window === 'weekly'))
const scopeKey = (connection, profile) => `${connection}\u0000${profile}`
const errorText = e => String(e?.message || e || '请求失败').replace(/^Error:\s*/, '')
const parseErrorDetail = e => {
  if (e?.detail && typeof e.detail === 'object') return e.detail
  const unwrap = obj => (obj && typeof obj === 'object' && !Array.isArray(obj)
    ? (obj.detail && typeof obj.detail === 'object' && !Array.isArray(obj.detail) ? obj.detail : obj)
    : null)
  const rawBody = typeof e?.body === 'string' ? e.body.trim() : ''
  if (rawBody && rawBody[0] === '{') {
    try { return unwrap(JSON.parse(rawBody)) } catch {}
  }
  const msg = typeof e?.message === 'string' ? e.message : (typeof e === 'string' ? e : '')
  for (let i = msg.indexOf('{'); i >= 0; i = msg.indexOf('{', i + 1)) {
    try {
      const hit = unwrap(JSON.parse(msg.slice(i)))
      if (hit) return hit
    } catch {}
  }
  return null
}
const conflictOf = e => /\b409\b|conflict|revision|stale/i.test(`${e?.message || e}`)
const STATUS = {
  ok: ['正常', 'good'], active: ['正常', 'good'], ready: ['正常', 'good'],
  pending: ['读取中', 'muted'], stale: ['待更新', 'muted'],
  expired: ['已过期', 'warn'], needs_login: ['需登录', 'warn'], signed_out: ['未登录', 'warn'],
  error: ['异常', 'bad'], unavailable: ['不可用', 'bad'], failed: ['异常', 'bad'],
  disabled: ['已停用', 'muted']
}
const statusOf = s => STATUS[s] || [s ? String(s) : '状态未知', 'muted']
const quotaText = groups => {
  if (!groups?.length) return '额度未知'
  return groups.map(g => {
    const items = sortWindows(g)
    return `${groupLabel(g.name)} ${items.length ? items.map(w => `${windowLabel(w.window)} ${percent(w)}`).join(' · ') : '额度未知'}`
  }).join('；')
}
const isPendingStatus = s => !!s && !DONE.has(s) && !FAILED.has(s)
// "用完" is a display hint only: the route never moves on its own when a window hits zero.
// An empty bucket list is unknown, never exhausted: require at least one valid zero window.
const exhausted = groups => {
  const active = (groups || []).flatMap(windowsOf).filter(w => w?.disabled !== true)
  return active.length > 0 && active.every(w => w?.remaining === 0)
}
export const panelQuotaGroup = (groups, name, focusedName) =>
  Array.isArray(groups) ? groups.find(g => g.name === name) || groups.find(g => g.name === focusedName) || groups[0] : undefined

export const quotaChipView = (receipt, scope, nowMs = Date.now()) => {
  if (!receipt || ['model', 'session_id', 'account_id'].some(key => receipt[key] !== scope[key])) return null
  const focus = receipt.focus
  if (focus?.status === 'not_entitled') return { text: '当前账号未开通该模型', group: null, shortage: false }
  if (!['ok', 'stale'].includes(focus?.status) || !focus.group) return { text: '当前模型额度未知', group: null, shortage: false }
  const group = focus.group
  const pool = POOL_LABELS[focus.pool] || groupLabel(group.name)
  const label = focus.family === 'argon' && focus.pool === 'gemini' ? `${pool}（与 Argon 共用）` : pool
  const parts = sortWindows(group).map(w => {
    const reset = w.disabled === true ? '' : fmtReset(w.reset_at, nowMs)
    return `${windowLabel(w.window)} ${percent(w)}${reset ? ` (${reset.replace(/后$/, '')})` : ''}`
  })
  return { text: `${label} ${parts.join(' · ')}`, group, stale: focus.status === 'stale',
    shortage: focus.status === 'ok' && exhausted([group]) }
}

// The compact composer picker ignores the provider warning; its SDK row
// slot receives only {provider, model, label}, not session/account context.
export const pickerQuotaBadge = (row, currentModel, focus) => {
  if (!currentModel || row.model !== currentModel || !isAgyProvider(row.provider) || !focus) return null
  if (focus.status === 'not_entitled') return {badge: '未开通'}
  if (focus.status === 'unknown') return {badge: '额度未知'}
  const pool = POOL_LABELS[focus.pool]
  if (!pool) return null
  return {badge: focus.family === 'argon' && focus.pool === 'gemini' ? '与 Gemini 共用额度' : `${pool} 额度池`}
}
// The native picker still needs to refresh default, unbound, and handoff choices after a switch.
const invalidateDefaultModelOptions = (queryClient, vars, {includeDefault = true, includeHandoff = true} = {}) => {
  const profileKey = String(vars.profile || '').trim() || 'default'
  const connKey = String(vars.connection || '').trim()
  const targets = new Set()
  if (includeDefault) {
    targets.add('global')
    for (const id of vars.unboundSessionIds || []) {
      if (id) targets.add(id)
    }
  }
  if (includeHandoff && vars.handoffRuntimeId) {
    targets.add(vars.handoffRuntimeId)
  }
  if (!targets.size) return
  queryClient.invalidateQueries({
    predicate: query => {
      const key = query?.queryKey
      if (!Array.isArray(key) || key[0] !== 'model-options') return false
      if (key.length === 2) {
        return targets.has('global') && key[1] === 'global' && profileKey === 'default' && (!connKey || connKey === 'local')
      }
      if (key.length < 3 || key[1] !== profileKey) return false
      const matchesConn = key[3] === 'owner'
        ? key[4] === connKey
        : key.length === 3 && (!connKey || connKey === 'local')
      if (!matchesConn) return false
      return typeof key[2] === 'string' && targets.has(key[2])
    }
  })
}
const MISSING_LABEL = '账号已移除'

// Theme-adaptive palette: follows the active Hermes theme and light/dark mode.
const AGY_ACCENT = 'var(--ui-accent-secondary, var(--ui-accent, #c96442))'
const AGY_OK = 'var(--ui-green, #10b981)'
const AGY_WARN = 'var(--ui-status-warning, #f59e0b)'
const AGY_BAD = 'var(--ui-red, #ef4444)'
const agyTint = (c, p) => `color-mix(in srgb, ${c} ${p}%, transparent)`
const TIER_ORDER = ['', 'ultra', 'pro', 'free']
const nextTierOf = t => TIER_ORDER[(TIER_ORDER.indexOf(String(t || '').toLowerCase()) + 1) % TIER_ORDER.length]
const TIER_META = {
  ultra: {
    label: 'Ultra',
    color: AGY_ACCENT,
    bg: agyTint(AGY_ACCENT, 16),
    border: agyTint(AGY_ACCENT, 48)
  },
  pro: {
    label: 'Pro',
    color: `color-mix(in srgb, ${AGY_ACCENT} 62%, var(--ui-text-secondary, #888))`,
    bg: agyTint(AGY_ACCENT, 8),
    border: agyTint(AGY_ACCENT, 28)
  },
  free: {
    label: 'Free',
    color: 'var(--ui-text-tertiary)',
    bg: 'var(--ui-bg-quaternary)',
    border: 'var(--ui-stroke-secondary)'
  }
}
const tierMetaOf = t => TIER_META[String(t || '').toLowerCase()] || null
const shortAccountTag = (email, label) => {
  const raw = String(email || label || '').trim()
  if (!raw || raw === MISSING_LABEL || raw === '系统默认 (agy)' || raw === '系统默认（agy）') return ''
  const head = raw.includes('@') ? raw.split('@')[0] : raw
  return head.length > 8 ? `${head.slice(0, 7)}…` : head
}

const POLL_BACKOFF_MS = [1_500, 3_000, 6_000, 12_000, 30_000]
const MAX_FAST_POLLS = 12
const MAX_LOGIN_POLL_ERRORS = 10
const MAX_RESET_WAIT_MS = 6 * 60 * 60_000
const pollState = new WeakMap()
const liveQuotaScopes = new Set()
const liveRosterScopes = new Set()
const markLiveQuota = (connection, profile) => liveQuotaScopes.add(scopeKey(connection, profile))
const markLiveRoster = (connection, profile) => liveRosterScopes.add(scopeKey(connection, profile))

const nextResetDelayMs = (groups, nowMs = Date.now()) => {
  if (!Array.isArray(groups) || !groups.length) return false
  let earliest = Infinity
  for (const g of groups) {
    for (const w of g?.windows || []) {
      if (!w || w.disabled === true || (typeof w.remaining === 'number' && w.remaining >= 1)) continue
      const t = w.reset_at ? Date.parse(w.reset_at) : NaN
      if (Number.isFinite(t) && t < earliest) earliest = t
    }
  }
  if (!Number.isFinite(earliest)) return false
  const delta = earliest - nowMs + 3_000
  return Math.max(5_000, Math.min(MAX_RESET_WAIT_MS, delta))
}

const pendingBackoffInterval = (query, isPendingData, normalInterval = false) => {
  if (!isPendingData) {
    pollState.delete(query)
    return normalInterval
  }
  let entry = pollState.get(query)
  const stampKey = `${query?.state?.dataUpdatedAt}:${query?.state?.errorUpdatedAt}:${query?.state?.fetchStatus}`
  if (!entry) {
    entry = {polls: 0, lastStamp: stampKey}
    pollState.set(query, entry)
  } else if (entry.lastStamp !== stampKey && query?.state?.fetchStatus === 'idle') {
    entry.polls += 1
    entry.lastStamp = stampKey
  }
  if (entry.polls >= MAX_FAST_POLLS) return normalInterval
  return POLL_BACKOFF_MS[Math.min(entry.polls, POLL_BACKOFF_MS.length - 1)]
}

const rosterQueryOptions = (ctx, connection, profile, enabled = true) => {
  const scope = scopeKey(connection, profile)
  return {
    queryKey: ['agy-acp-spike', 'accounts', connection, profile],
    queryFn: () => {
      const live = liveRosterScopes.delete(scope)
      return ctx.rest(live ? '/accounts' : '/accounts?cached=1', {timeoutMs: 25_000})
    },
    enabled,
    staleTime: Infinity,
    gcTime: FIVE_MIN,
    refetchInterval: q => {
      const list = q.state.data?.accounts
      const pending = Array.isArray(list) && list.some(a => a.status === 'pending' || a.status === 'stale')
      return pendingBackoffInterval(q, pending, false)
    },
    refetchIntervalInBackground: false,
    retry: false,
    refetchOnWindowFocus: false
  }
}

const isClientHttpError = error => {
  const status = Number(error?.status ?? error?.statusCode ?? error?.response?.status)
  if (Number.isFinite(status) && status >= 400 && status < 500) return true
  return /\b4\d{2}\b/.test(String(error?.message || ''))
}

const stamp = value => {
  const n = Number(value)
  if (!Number.isFinite(n) || n <= 0) return ''
  return ` · 更新于 ${new Date(n * (n > 1e12 ? 1 : 1000)).toLocaleTimeString()}`
}

const fmtHeatCountdown = remMs => {
  const secs = Math.max(0, Math.ceil(remMs / 1000))
  const m = Math.floor(secs / 60)
  const s = secs % 60
  return `${m}:${String(s).padStart(2, '0')}`
}

const heatFetchedAt = new WeakMap()

const heatClockSkewMs = (heat, fetchedAtMs = null) => {
  const serverNow = Number(heat?.server_now_ms)
  if (!Number.isFinite(serverNow) || serverNow <= 0) return 0
  let receivedAt = Number(fetchedAtMs ?? heat?.fetched_at_ms ?? heat?.fetchedAtMs)
  if (!Number.isFinite(receivedAt) || receivedAt <= 0) {
    if (heat && typeof heat === 'object') {
      receivedAt = heatFetchedAt.get(heat)
      if (!receivedAt) {
        receivedAt = Date.now()
        heatFetchedAt.set(heat, receivedAt)
      }
    } else {
      receivedAt = Date.now()
    }
  }
  return receivedAt - serverNow
}

function CacheHeatCountdown({heat, fetchedAtMs = null, mode = 'chip'}) {
  const ts = Number(heat?.last_step_ts_ms)
  const ttlMs = Number(heat?.ttl_ms) || FIVE_MIN
  const valid = Number.isFinite(ts) && ts > 0
  const skewMs = React.useMemo(
    () => heatClockSkewMs(heat, fetchedAtMs),
    [heat?.last_step_ts_ms, heat?.server_now_ms, heat?.fetched_at_ms, heat?.fetchedAtMs, fetchedAtMs]
  )
  const adjustedTs = valid ? (ts + skewMs) : 0
  const [now, setNow] = React.useState(() => Date.now())

  React.useEffect(() => {
    if (!valid) return
    let id = null
    const stop = () => {
      if (id !== null) {
        clearInterval(id)
        id = null
      }
    }
    const start = () => {
      stop()
      const hidden = typeof document !== 'undefined' && document.hidden
      if (hidden) return
      const t = Date.now()
      setNow(t)
      if (adjustedTs + ttlMs - t <= 0) return
      id = setInterval(() => {
        if (typeof document !== 'undefined' && document.hidden) {
          stop()
          return
        }
        const cur = Date.now()
        setNow(cur)
        if (adjustedTs + ttlMs - cur <= 0) stop()
      }, 1000)
    }
    const onVisibility = () => {
      if (typeof document !== 'undefined' && document.hidden) stop()
      else start()
    }
    start()
    if (typeof document !== 'undefined' && typeof document.addEventListener === 'function') {
      document.addEventListener('visibilitychange', onVisibility)
    }
    return () => {
      stop()
      if (typeof document !== 'undefined' && typeof document.removeEventListener === 'function') {
        document.removeEventListener('visibilitychange', onVisibility)
      }
    }
  }, [valid, adjustedTs, ttlMs])

  if (!valid) return null
  const remMs = Math.max(0, adjustedTs + ttlMs - now)
  const phase = remMs > 90_000 ? 'hot' : remMs > 0 ? 'warm' : 'cold'
  const color = phase === 'hot' ? AGY_OK : phase === 'warm' ? AGY_WARN : 'var(--ui-text-quaternary)'
  const countdown = remMs > 0 ? fmtHeatCountdown(remMs) : ''
  const lastHit = typeof heat?.last_hit_pct === 'number' ? heat.last_hit_pct : null
  const cumHit = typeof heat?.cum_hit_pct === 'number' ? heat.cum_hit_pct : null
  const hitSummary = [lastHit !== null ? `上步 ${lastHit}%` : '', cumHit !== null ? `累计 ${cumHit}%` : ''].filter(Boolean).join(' · ')

  if (mode === 'chip') {
    return jsxs('span', {
      'data-agy-cache-heat': phase,
      style: {display: 'inline-flex', alignItems: 'center', gap: '3px'},
      children: [
        jsx('span', {
          'aria-hidden': 'true',
          style: {
            width: '5px', height: '5px', borderRadius: '999px',
            background: color,
            boxShadow: phase === 'hot' ? `0 0 4px ${agyTint(AGY_OK, 70)}` : undefined
          }
        }, 'hdot'),
        countdown && jsx('span', {style: {color, fontSize: '10px'}, children: countdown}, 'hcd')
      ]
    })
  }
  if (mode === 'tip') {
    return jsxs('div', {
      style: {display: 'flex', alignItems: 'baseline', justifyContent: 'space-between', gap: '12px', lineHeight: '1.45'},
      children: [
        jsxs('span', {
          style: {display: 'inline-flex', alignItems: 'center', gap: '5px', color: 'var(--ui-text-tertiary)', whiteSpace: 'nowrap', flexShrink: 0},
          children: [
            jsx('span', {style: {width: '6px', height: '6px', borderRadius: '999px', background: color}}, 'cd'),
            jsx('span', {children: remMs > 0 ? `缓存热窗 ${countdown}` : '本会话缓存已冷'}, 'cl')
          ]
        }, 'ck'),
        jsx('span', {
          style: {color: 'var(--ui-text-primary)', fontVariantNumeric: 'tabular-nums', whiteSpace: 'nowrap', textAlign: 'right'},
          children: hitSummary
        }, 'cv')
      ]
    })
  }
  return jsxs('div', {
    'data-agy-session-heat': phase,
    style: {
      display: 'flex', alignItems: 'center', justifyContent: 'space-between', gap: '8px',
      fontSize: '10.5px', fontVariantNumeric: 'tabular-nums',
      padding: '4px 8px', margin: '0 10px 6px', borderRadius: '4px',
      background: 'var(--ui-bg-quaternary)', color: 'var(--ui-text-secondary)'
    },
    children: [
      jsxs('span', {style: {display: 'inline-flex', alignItems: 'center', gap: '5px'}, children: [
        jsx('span', {style: {width: '6px', height: '6px', borderRadius: '999px', background: color}}, 'dot'),
        jsx('span', {children: remMs > 0 ? `本会话缓存热窗 ${countdown}` : '本会话缓存已冷却'}, 'lbl')
      ]}, 'left'),
      jsx('span', {style: {color: 'var(--ui-text-tertiary)'}, children: hitSummary}, 'right')
    ]
  })
}

const compactTok = value => {
  if (typeof value !== 'number' || !Number.isFinite(value) || value < 0) return '—'
  if (value >= 1_000_000) {
    const m = value / 1_000_000
    return `${Number.isInteger(m) ? m : m.toFixed(1).replace(/\.0$/, '')}M`
  }
  if (value >= 1_000) return `${(value / 1_000).toFixed(1).replace(/\.0$/, '')}k`
  return String(Math.round(value))
}

const fmtUsd = value => {
  if (typeof value !== 'number' || !Number.isFinite(value) || value < 0) return '—'
  if (value === 0) return '$0'
  if (value < 0.01) return '<$0.01'
  return value >= 100 ? `$${value.toFixed(1)}` : `$${value.toFixed(2)}`
}

const fmtUsageCost = bucket => {
  const usd = bucket?.cost_usd
  const unpriced = Number(bucket?.unpriced_requests) || 0
  if (unpriced > 0) {
    if (typeof usd === 'number' && Number.isFinite(usd) && usd > 0) {
      return `已估 ${fmtUsd(usd)} + ${unpriced}次未定价`
    }
    return `含${unpriced}次未定价请求`
  }
  return fmtUsd(usd)
}

const fmtCny = value => {
  if (typeof value !== 'number' || !Number.isFinite(value) || value <= 0) return ''
  return value >= 100 ? `¥${Math.round(value)}` : `¥${value.toFixed(1)}`
}

const fmtReset = (resetAt, nowMs = Date.now()) => {
  const at = resetAt ? Date.parse(resetAt) : NaN
  if (!Number.isFinite(at)) return ''
  const diffMs = at - nowMs
  if (diffMs <= 0) return ''
  const mins = Math.max(1, Math.round(diffMs / 60_000))
  if (mins < 60) return `${mins}m后`
  const hours = Math.floor(mins / 60)
  const remMins = mins % 60
  if (hours < 24) return `${hours}h${remMins ? `${remMins}m` : ''}后`
  const days = Math.floor(hours / 24)
  const remHours = hours % 24
  return `${days}d${remHours ? `${remHours}h` : ''}后`
}

const quotaBarColor = remaining => {
  if (typeof remaining !== 'number' || !Number.isFinite(remaining)) return 'var(--ui-stroke-secondary)'
  if (remaining <= 0.15) return AGY_BAD
  if (remaining <= 0.4) return AGY_WARN
  return AGY_OK
}

const shortModelName = raw => {
  const s = String(raw || '').trim()
  if (!s) return ''
  return s
    .replace(/^gemini-/, 'Gemini ')
    .replace(/^claude-/, 'Claude ')
    .replace(/-/g, ' ')
    .replace(/\b([a-z])/g, m => m.toUpperCase())
}

const compactModelName = raw => {
  const s = String(raw || '').trim().toLowerCase()
  if (!s) return ''
  const g4 = s.match(/^gemini-4-(neon|carbon|argon|hydrogen)/)
  if (g4) return g4[1][0].toUpperCase() + g4[1].slice(1)
  const gFlash = s.match(/^gemini-([\d.]+)-flash(?:-lite)?/)
  if (gFlash) return s.includes('lite') ? `${gFlash[1]} Lite` : `${gFlash[1]} Flash`
  const cl = s.match(/^claude-(opus|sonnet|haiku)-(\d+)[-.](\d+)/)
  if (cl) return `${cl[1][0].toUpperCase() + cl[1].slice(1)} ${cl[2]}.${cl[3]}`
  if (s.startsWith('gpt-oss')) return 'GPT-OSS'
  return shortModelName(raw)
}

const USAGE_SCOPES = [
  ['cycle', '本周期'],
  ['today', '今日'],
  ['week', '7天'],
  ['all', '累计']
]
const VALID_USAGE_SCOPES = new Set(USAGE_SCOPES.map(([k]) => k))

const fmtCycleStamp = ms => {
  const n = Number(ms)
  if (!Number.isFinite(n) || n <= 0) return ''
  const d = new Date(n)
  const mm = String(d.getMonth() + 1).padStart(2, '0')
  const dd = String(d.getDate()).padStart(2, '0')
  const hh = String(d.getHours()).padStart(2, '0')
  const mi = String(d.getMinutes()).padStart(2, '0')
  return `${mm}/${dd} ${hh}:${mi}`
}

const cycleRangeNote = bucket => {
  if (!bucket || typeof bucket !== 'object') return ''
  const st = bucket.cycle_status
  const approx = bucket.cycle_approximate ? '（部分用量为估算）' : ''
  if (bucket.cycle_multiple_pools) return `本周期：各模型按所属额度池计入${approx}`
  const startStr = fmtCycleStamp(bucket.cycle_start_ms)
  const resetStr = fmtCycleStamp(bucket.cycle_reset_ms)
  if (st === 'active' && startStr && resetStr) return `本周期：${startStr} ~ ${resetStr} 重置${approx}`
  if (st === 'expired' && startStr) return `本周期：自 ${startStr} 重置后${approx}`
  if (st === 'unstarted') return `本周期：已知额度池满额，尚未开始${approx}`
  if (st === 'fallback') return '本周期：暂无周重置时间，暂按近 7 天统计'
  return ''
}

const minRemainingOf = groups => {
  let best = null
  for (const g of Array.isArray(groups) ? groups : []) {
    for (const w of windowsOf(g)) {
      if (w?.disabled !== true && typeof w?.remaining === 'number' && Number.isFinite(w.remaining)) {
        best = best === null ? w.remaining : Math.min(best, w.remaining)
      }
    }
  }
  return best
}

const NULL_ATOM = atom(null)
const EMPTY_STR_ATOM = atom('')
const DEFAULT_PROFILE_ATOM = atom('default')
const IDLE_GATEWAY_ATOM = atom('idle')

const runtimeModelKey = (connection, profile, runtimeId, sessionId, draftModel) =>
  ['agy-acp-spike', 'runtime-model', connection, profile, runtimeId, sessionId, draftModel]

export const quotaModelOf = (runtimeId, draftModel, info, options) => {
  const model = runtimeId ? (info?.model || options?.model) : (draftModel || options?.model)
  return typeof model === 'string' && model.trim() ? model.trim() : null
}

export const resolveDraftProvider = (model, optionsData, explicitSelection = null) => {
  const explicitProvider = typeof explicitSelection === 'string'
    ? explicitSelection.trim()
    : (typeof explicitSelection?.provider === 'string' ? explicitSelection.provider.trim() : '')
  if (explicitProvider) return explicitProvider
  if (!optionsData || typeof optionsData !== 'object') return null
  const providers = Array.isArray(optionsData.providers) ? optionsData.providers : []
  if (providers.length > 0 && model) {
    const owners = providers.filter(row => Array.isArray(row?.models) && row.models.includes(model))
    // Without an explicit host draft provider signal, fail closed whenever a model ID is shared
    // across multiple providers (e.g. `agy-acp` and official `google-ai-ultra`).
    return owners.length === 1 ? (owners[0].slug || null) : null
  }
  if (!model || optionsData.model === model) return optionsData.provider || null
  return null
}

function useAgyScope() {
  const owner = useValue(host.state?.focusedSessionOwner || NULL_ATOM)
  const connection = useValue(host.state?.connectionId || NULL_ATOM)
  const profile = useValue(host.state?.profile || DEFAULT_PROFILE_ATOM)
  const gateway = useValue(host.state?.gateway || IDLE_GATEWAY_ATOM)
  const sessionId = useValue(host.state?.focusedStoredSessionId || NULL_ATOM)
  const runtimeId = useValue(host.state?.focusedSessionId || host.state?.activeSessionId || NULL_ATOM)
  const hostModel = useValue(host.state?.model || EMPTY_STR_ATOM)
  const draftSelection = useValue(host.state?.draftSelection || NULL_ATOM)
  const directProvider = useValue(host.state?.focusedProvider || NULL_ATOM)
  const lastInfo = useValue($sessionModelInfo)

  const explicitDraftModel = !runtimeId && typeof draftSelection?.model === 'string' && draftSelection.model.trim()
    ? draftSelection.model.trim() : null
  const explicitDraftProvider = !runtimeId
    ? (directProvider || (typeof draftSelection?.provider === 'string' && draftSelection.provider.trim() ? draftSelection.provider.trim() : null))
    : null
  const effectiveHostModel = explicitDraftModel || hostModel

  const owned = gateway === 'open' && !!connection && owner?.connectionId === connection && owner.profile === profile
  const info = !!runtimeId && lastInfo?.runtimeId === runtimeId && lastInfo?.connectionId === connection && lastInfo?.profile === profile
    ? lastInfo : null
  const options = useQuery({
    queryKey: runtimeModelKey(connection, profile, runtimeId, sessionId, effectiveHostModel),
    queryFn: () => runtimeId ? host.request('session.info', {session_id: runtimeId})
      : host.request('model.options', {explicit_only: true, profile}),
    enabled: owned && (!!runtimeId || !sessionId) &&
      (runtimeId ? !info?.model || !(directProvider || info?.provider) : !explicitDraftProvider || !effectiveHostModel) &&
      typeof host.request === 'function',
    staleTime: 60_000, retry: false, refetchOnWindowFocus: false
  })
  const model = sessionId && !runtimeId ? null : quotaModelOf(runtimeId, effectiveHostModel, info, options.data)
  const draftProvider = !runtimeId ? resolveDraftProvider(model, options.data, explicitDraftProvider) : null
  const provider = runtimeId
    ? (directProvider || info?.provider || options.data?.provider)
    : draftProvider
  return {active: owned && isAgyProvider(provider), connection, profile, sessionId, runtimeId, model}
}

function FocusedChip({ctx}) {
  const { active, connection, profile, sessionId, runtimeId, model } = useAgyScope()
  if (!active) return null
  return jsx(Chip, {ctx, connection, profile, sessionId, runtimeId, model}, scopeKey(connection, profile))
}

function Chip({ctx, connection, profile, sessionId, runtimeId, model}) {
  const queryClient = useQueryClient()
  const contentRef = React.useRef(null)
  const triggerRef = React.useRef(null)
  const [open, setOpen] = React.useState(false)
  const [notice, setNotice] = React.useState(null)
  const [conflictLock, setConflictLock] = React.useState(null)
  const [selected, select] = React.useState(() => ctx.storage.get('quotaGroup', null))
  const [usageScope, setUsageScope] = React.useState(() => {
    const saved = ctx.storage.get('usageScope', 'cycle')
    return VALID_USAGE_SCOPES.has(saved) ? saved : 'cycle'
  })
  const titleId = React.useId()
  const scope = scopeKey(connection, profile)
  const query = useQuery({
    queryKey: ['agy-acp-spike', 'plan-quota', connection, profile],
    queryFn: () => {
      const live = liveQuotaScopes.delete(scope)
      return ctx.rest(live ? '/quota' : '/quota?cached=1', {timeoutMs: 20_000})
    },
    staleTime: Infinity,
    refetchInterval: q => {
      const st = q.state.data?.status
      if (st === 'pending' || st === 'stale') return pendingBackoffInterval(q, true, false)
      pollState.delete(q)
      return nextResetDelayMs(q.state.data?.groups)
    },
    refetchIntervalInBackground: false,
    retry: false, refetchOnWindowFocus: false
  })
  // The default route answers /quota. A conversation that already ran on an
  // account keeps it, so the chip's numbers must come from the binding below.
  const sessionBusy = !!useValue(host.state?.busy || NULL_ATOM)
  const bindingKey = React.useMemo(() => ['agy-acp-spike', 'session-account', connection, profile, sessionId],
    [connection, profile, sessionId])
  const binding = useQuery({
    queryKey: bindingKey,
    queryFn: async () => {
      const res = await ctx.rest(`/accounts/session?session_id=${encodeURIComponent(sessionId)}`, {timeoutMs: 10_000})
      const fetchedAtMs = Date.now()
      if (res && typeof res === 'object' && res.cache_heat && typeof res.cache_heat === 'object') {
        return {...res, cache_heat: {...res.cache_heat, fetched_at_ms: fetchedAtMs}}
      }
      return res
    },
    // A negative read may predate the first turn. Revisiting that chat should
    // recheck it, including if its first turn finished in the background.
    // While a turn is actively running, poll locally every 10s so the 5-min
    // KV-cache countdown and step hit rate keep up with live PLANNER_RESPONSE steps.
    enabled: !!sessionId,
    staleTime: query => sessionBusy ? 0 : (query.state.data?.bound ? FIVE_MIN : 30_000),
    refetchInterval: query => (sessionBusy && query.state.data?.bound ? 10_000 : false),
    refetchIntervalInBackground: false,
    retry: false, refetchOnWindowFocus: true
  })
  React.useEffect(() => {
    setNotice(null)
  }, [sessionId, runtimeId])
  React.useLayoutEffect(() => {
    if (!sessionId) return
    const state = host.state
    if (!state?.busy?.listen) return
    const matches = () => state.focusedStoredSessionId?.get?.() === sessionId &&
      state.connectionId?.get?.() === connection && state.profile?.get?.() === profile &&
      state.focusedSessionOwner?.get?.()?.connectionId === connection && state.focusedSessionOwner?.get?.()?.profile === profile
    let live = true
    // Subscribe to the store edge instead of rendering a previous `busy`
    // value: React may batch a short turn's updates into one paint.
    const off = state.busy.listen((busy, wasBusy) => {
      if (busy || !wasBusy || !matches()) return
      // Refresh per-account usage counters and this session's binding + cache heat after every turn.
      markLiveRoster(connection, profile)
      markLiveQuota(connection, profile)
      queryClient.invalidateQueries({queryKey: ['agy-acp-spike', 'accounts', connection, profile], exact: true})
      queryClient.invalidateQueries({queryKey: ['agy-acp-spike', 'plan-quota', connection, profile], exact: true})
      const filter = {queryKey: bindingKey, exact: true}
      void queryClient.cancelQueries(filter).then(() => {
        if (live && matches()) return queryClient.invalidateQueries(filter)
      })
    })
    return () => { live = false; off() }
  }, [bindingKey, connection, profile, queryClient, sessionId])
  const bound = !!sessionId && binding.data?.status === 'ok' && binding.data.bound
  const boundId = bound ? binding.data.account_id : null
  const roster = useQuery(rosterQueryOptions(ctx, connection, profile, bound))
  const boundRow = boundId ? roster.data?.accounts?.find(a => a.id === boundId) : null
  const boundLabel = bound ? (binding.data.label || MISSING_LABEL) : null
  const bindingUnknown = !!sessionId && (binding.isError || binding.data?.known === false)
  const bindingKnown = !sessionId || (binding.data?.status === 'ok' && binding.data?.known !== false)
  const defaultGroups = (query.data?.status === 'ok' || query.data?.status === 'stale') && Array.isArray(query.data.groups)
    ? query.data.groups : []
  const sameAsActive = !!boundId && boundId === query.data?.active_id
  const boundGroups = boundRow?.groups?.length
    ? boundRow.groups
    : (sameAsActive && defaultGroups.length ? defaultGroups : [])
  const displayGroups = bound ? boundGroups : defaultGroups
  const focusedAccount = bindingKnown ? (bound ? boundId : query.data?.active_id) : null
  const sourceRead = bound && (boundRow?.groups?.length || !sameAsActive) ? roster : query
  const focusScope = {model, session_id: sessionId || null, account_id: focusedAccount}
  const focusQuery = useQuery({
    queryKey: ['agy-acp-spike', 'quota-focus', connection, profile, runtimeId, sessionId, focusedAccount, model, sourceRead.dataUpdatedAt],
    queryFn: () => {
      const params = new URLSearchParams({model})
      if (sessionId) params.set('session_id', sessionId)
      return ctx.rest(`/quota/focus?${params}`, {timeoutMs: 10_000})
    },
    enabled: !!(model && focusedAccount && sourceRead.dataUpdatedAt && !binding.data?.missing),
    staleTime: 30_000, gcTime: FIVE_MIN, retry: false, refetchOnWindowFocus: false
  })
  const focusView = quotaChipView(focusQuery.data, focusScope)
  const pickerFocus = focusView && !binding.data?.missing ? focusQuery.data.focus : null
  const pickerStatus = pickerFocus?.status
  const pickerFamily = pickerFocus?.family
  const pickerPool = pickerFocus?.pool
  React.useLayoutEffect(() => {
    if (!model || !pickerStatus || !focusedAccount) return
    const dispose = ctx.register({id: 'focused-quota-note', area: 'modelMenu.row', data: {
      decorate: row => pickerQuotaBadge(row, model, {status: pickerStatus, family: pickerFamily, pool: pickerPool})
    }})
    return typeof dispose === 'function' ? dispose : undefined
  }, [ctx, model, pickerStatus, pickerFamily, pickerPool, focusedAccount, sessionId, runtimeId])
  const boundPending = bound && !boundGroups.length && (
    roster.isPending ||
    boundRow?.status === 'pending' ||
    (sameAsActive && (query.isPending || query.data?.status === 'pending'))
  )
  const defaultPending = !bound && !defaultGroups.length && (query.isPending || query.data?.status === 'pending')
  const activeStatus = bound ? (boundRow?.status || (sameAsActive ? query.data?.status : null)) : query.data?.status
  const isFailureStatus = st => st === 'unavailable' || st === 'error' || st === 'failed'
  const quotaReadFailed = bound
    ? (!boundGroups.length && (roster.isError || isFailureStatus(boundRow?.status) || (sameAsActive && (query.isError || isFailureStatus(query.data?.status)))))
    : (!defaultGroups.length && (query.isError || isFailureStatus(query.data?.status)))
  const effectiveAccount = !bindingKnown ? null : bound
    ? (boundRow || {id: boundId, email: null, label: boundLabel, tier: '', system: boundId === 'system'})
    : (query.data?.account || {id: query.data?.active_id, email: null, label: query.data?.label, tier: query.data?.tier || '', system: !!query.data?.system})
  const effectiveTier = tierMetaOf(effectiveAccount?.tier)
  const effectiveEmail = effectiveAccount?.email || effectiveAccount?.system_actual_email || (bindingKnown && !bound ? query.data?.system_actual_email : null)
  const effectiveShort = shortAccountTag(effectiveEmail, effectiveAccount?.label)
  const multiCount = Math.max(
    Number(query.data?.account_count) || 0,
    Array.isArray(roster.data?.accounts) ? roster.data.accounts.length : 0
  )
  const showChipAccount = multiCount > 1 || !!effectiveTier || (bound && !sameAsActive)
  let quotaTail
  if (bound && binding.data?.missing) {
    quotaTail = MISSING_LABEL
  } else if (!bindingKnown) quotaTail = binding.isPending ? '读取中…' : '会话账号未知'
  else if (!model) quotaTail = '当前模型未知'
  else if (focusView?.text && (focusView.group || focusQuery.data?.focus?.status === 'not_entitled')) quotaTail = focusView.text
  else if (quotaReadFailed || focusQuery.isError) quotaTail = '额度读取失败'
  else if (boundPending || defaultPending || (focusedAccount && focusQuery.isFetching)) quotaTail = '读取中…'
  else quotaTail = focusView?.text || '当前模型额度未知'
  const text = `AGY ${quotaTail}`
  const stale = focusView?.group && (focusView.stale || sourceRead.isError || activeStatus === 'stale' || isFailureStatus(activeStatus)) ? ' · 上次' : ''
  const shortage = !stale && focusView?.shortage ? ' · 额度不足' : ''
  const boundChecked = stamp(boundRow?.checked_at)
  const tipGroups = focusView?.group ? [focusView.group] : []
  const tipUsage = bindingKnown ? (bound ? boundRow?.usage : query.data?.usage) || (sameAsActive ? query.data?.usage : null) : null
  const defaultTierMeta = tierMetaOf(query.data?.tier || query.data?.account?.tier)
  const rawHeat = bound ? binding.data?.cache_heat : null
  const heatFetchedAtMs = binding.dataUpdatedAt || rawHeat?.fetched_at_ms || null
  const hasHeat = Number.isFinite(Number(rawHeat?.last_step_ts_ms)) && Number(rawHeat?.last_step_ts_ms) > 0
  const auditHealth = bound ? binding.data?.audit_health : null
  const showAuditWarn = Boolean(auditHealth?.overheated && Number(auditHealth?.severe_calls) >= 3)
  const relay = roster.data?.relay ?? query.data?.relay ?? null
  const showRelayTip = !!relay?.relay_online
  const relayTipText = (() => {
    if (!showRelayTip) return ''
    const parts = []
    const ratio = relay.latest_cache_hit_ratio
    if (typeof ratio === 'number' && Number.isFinite(ratio)) {
      parts.push(`中继缓存命中 ${Math.round(Math.max(0, Math.min(1, ratio)) * 100)}%`)
    } else {
      parts.push('中继在线')
    }
    const c429 = Number(relay.recent_429_count || 0)
    const c403 = Number(relay.recent_403_count || 0)
    parts.push(`429:${c429} / 403:${c403}`)
    const breakers = Number(relay.recent_breaker_count || 0)
    if (breakers > 0) parts.push(`熔断 ${breakers}`)
    return parts.join(' · ')
  })()
  const boundDisp = boundRow?.email || boundRow?.system_actual_email || boundLabel
  const defaultDisp = query.data?.account?.email || query.data?.system_actual_email || query.data?.label || (query.data?.managed_only ? '未选默认账号' : '读取中')
  const showSeparateDefault = !!sessionId && ((bound && !sameAsActive) || !bound)
  const tipDivider = {borderTop: '1px solid var(--ui-stroke-tertiary)', margin: '5px 0'}
  const tipRow = {display: 'flex', alignItems: 'baseline', justifyContent: 'space-between', gap: '12px', lineHeight: '1.45'}
  const tipMuted = {color: 'var(--ui-text-tertiary)', whiteSpace: 'nowrap', flexShrink: 0}
  const tipVal = {color: 'var(--ui-text-primary)', fontVariantNumeric: 'tabular-nums', whiteSpace: 'nowrap', textAlign: 'right'}
  const checkedAt = bound ? (boundRow?.checked_at || (sameAsActive ? query.data?.checked_at : null)) : query.data?.checked_at
  const checkedStamp = stamp(checkedAt)
  const quotaErr = focusQuery.isError ? focusQuery.error : (sourceRead.isError ? sourceRead.error : null)
  const quotaUnavailable = !quotaErr && isFailureStatus(activeStatus) && !(bound && binding.data?.missing)

  const tipContent = jsxs('div', {
    style: {minWidth: '256px', maxWidth: '312px', fontSize: '11.5px', lineHeight: '1.45', fontWeight: 400, color: 'var(--ui-text-primary)', fontVariantNumeric: 'tabular-nums'},
    children: [
      jsxs('div', {style: tipRow, children: [
        jsx('span', {style: {fontWeight: 600, color: 'var(--ui-text-primary)', overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap'}, children: bound ? boundDisp : defaultDisp}, 'acct-main'),
        jsxs('span', {style: {display: 'inline-flex', alignItems: 'center', gap: '4px', flexShrink: 0, fontSize: '10.5px', color: 'var(--ui-text-tertiary)'}, children: [
          effectiveTier && jsx('span', {
            style: {
              fontSize: '9.5px', lineHeight: '14px', fontWeight: 600,
              padding: '0 4px', borderRadius: '3px',
              color: effectiveTier.color, background: effectiveTier.bg, border: `1px solid ${effectiveTier.border}`
            },
            children: effectiveTier.label
          }, 'acct-tier'),
          jsx('span', {children: bound ? (effectiveAccount?.system ? '本机' : '沙箱') : '默认'}, 'acct-iso')
        ]}, 'acct-tag')
      ]}, 'r-acct'),
      showSeparateDefault && jsxs('div', {style: {...tipRow, fontSize: '10.5px', marginTop: '2px'}, children: [
        jsx('span', {style: tipMuted, children: bound ? '新会话默认' : '本会话未绑定'}, 'def-k'),
        jsx('span', {style: {color: 'var(--ui-text-secondary)', overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap'}, children: `${defaultDisp}${defaultTierMeta ? ` [${defaultTierMeta.label}]` : ''}`}, 'def-v')
      ]}, 'r-def'),
      bindingUnknown && jsx('div', {style: {fontSize: '10.5px', color: 'var(--ui-text-tertiary)', marginTop: '2px'}, children: '会话归属读取失败，暂显示默认账号'}, 'r-unk'),
      (quotaErr || quotaUnavailable) && jsxs('div', {
        style: {display: 'flex', alignItems: 'center', justifyContent: 'space-between', gap: '8px', fontSize: '10.5px', color: AGY_BAD, marginTop: '3px'},
        children: [
          jsx('span', {
            style: {minWidth: 0, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap'},
            children: quotaErr ? `AGY 额度读取失败：${errorText(quotaErr)}` : `AGY 额度状态：${statusOf(activeStatus)[0]}`
          }, 'qerr-t'),
          jsx('button', {
            type: 'button',
            'data-agy-quota-retry': '',
            onClick: e => {
              e.stopPropagation()
              markLiveQuota(connection, profile)
              query.refetch()
              if (bound) {
                markLiveRoster(connection, profile)
                roster.refetch()
              }
              if (focusQuery.isError && model && focusedAccount) focusQuery.refetch()
            },
            style: {flexShrink: 0, textDecoration: 'underline', cursor: 'pointer', color: 'var(--ui-text-primary)', background: 'transparent', border: 'none', padding: 0, fontSize: '10.5px'},
            children: '重试'
          }, 'qerr-r')
        ]
      }, 'r-qerr'),
      (tipGroups.length > 0 || bound) && jsx('div', {style: tipDivider}, 'd1'),
      ...(tipGroups.length > 0
        ? tipGroups.map(g => {
            const items = sortWindows(g)
            const summary = items.length ? items.map(w => {
              const cd = w.disabled === true ? '' : fmtReset(w.reset_at)
              return `${windowLabel(w.window)} ${percent(w)}${cd ? ` (${cd.replace(/后$/, '')})` : ''}`
            }).join(' · ') : '额度未知'
            return jsxs('div', {style: tipRow, children: [
              jsx('span', {style: tipMuted, children: groupLabel(g.name)}, 'gk'),
              jsx('span', {style: tipVal, children: summary}, 'gv')
            ]}, `g-${g.name}`)
          })
        : (bound ? [jsxs('div', {style: tipRow, children: [
            jsx('span', {style: tipMuted, children: '账号额度'}, 'gk'),
            jsx('span', {style: tipVal, children: quotaTail}, 'gv')
          ]}, 'g-bound-empty')] : [])),
      (hasHeat || showAuditWarn || showRelayTip || (tipUsage?.all && (tipUsage.all.requests > 0 || tipUsage.all.total_tokens > 0))) && jsx('div', {style: tipDivider}, 'd2'),
      hasHeat && jsx(CacheHeatCountdown, {heat: rawHeat, fetchedAtMs: heatFetchedAtMs, mode: 'tip'}, 'r-heat'),
      query.data?.system_drifted && (!bound || boundId === 'system') && jsxs('div', {
        style: {...tipRow, marginTop: '2px'},
        title: '本机共享钥匙串已被 Antigravity 桌面端切号，已拦截静默沿用；请点开账号面板切换或确认',
        children: [
          jsx('span', {style: tipMuted, children: '桌面切号'}, 'dk'),
          jsx('span', {
            style: {...tipVal, color: AGY_WARN},
            children: `原 ${shortAccountTag(query.data.system_pinned_email) || query.data.system_pinned_email} → 已拦截`
          }, 'dv')
        ]
      }, 'r-drift'),
      showAuditWarn && jsxs('div', {
        style: {...tipRow, marginTop: '2px'},
        title: '长对话高频终端/运维命令会触发官方后台安全复审，建议执行 /compress 或切换 Hermes 子代理分流',
        children: [
          jsx('span', {style: tipMuted, children: '后台复审'}, 'ak'),
          jsx('span', {
            style: {...tipVal, color: AGY_WARN},
            children: `已触发 ${auditHealth.severe_calls}次${auditHealth.severe_chars >= 10000 ? ` (~${(auditHealth.severe_chars / 10000).toFixed(0)}万字)` : ''} · 建议 /compress`
          }, 'av')
        ]
      }, 'r-audit'),
      showRelayTip && jsxs('div', {
        'data-agy-relay-tip': '',
        style: {...tipRow, marginTop: '2px'},
        title: '本地 AGY 中继实时状态（真实 KV 缓存命中与近期限流/熔断统计）',
        children: [
          jsx('span', {style: tipMuted, children: '本地中继'}, 'rl-k'),
          jsx('span', {
            style: {
              ...tipVal,
              color: (Number(relay.recent_breaker_count || 0) > 0 || Number(relay.recent_429_count || 0) > 0 || Number(relay.recent_403_count || 0) > 0)
                ? AGY_WARN
                : 'var(--ui-text-primary)'
            },
            children: relayTipText
          }, 'rl-v')
        ]
      }, 'r-relay'),
      tipUsage?.all && (tipUsage.all.requests > 0 || tipUsage.all.total_tokens > 0) && (() => {
        const a = tipUsage.all
        const c = tipUsage.cycle
        const t = tipUsage.today
        const cny = fmtCny(a.cost_cny)
        const cCny = c ? fmtCny(c.cost_cny) : ''
        const cycleLabel = c?.cycle_status === 'fallback' ? '本周期(7d)' : '本周期'
        return jsxs(React.Fragment, {children: [
          c && jsxs('div', {style: tipRow, title: cycleRangeNote(c) || undefined, children: [
            jsx('span', {style: tipMuted, children: cycleLabel}, 'ck'),
            jsx('span', {style: tipVal, children: `${c.requests}次 · ${compactTok(c.total_tokens)} · ${fmtUsageCost(c)}${cCny ? ` (${cCny})` : ''}`}, 'cv')
          ]}, 'r-ucycle'),
          t && t.requests > 0 && jsxs('div', {style: tipRow, children: [
            jsx('span', {style: tipMuted, children: '今日消耗'}, 'tk'),
            jsx('span', {style: tipVal, children: `${t.requests}次 · ${compactTok(t.total_tokens)} · ${fmtUsageCost(t)}`}, 'tv')
          ]}, 'r-utoday'),
          jsxs('div', {style: tipRow, children: [
            jsx('span', {style: tipMuted, children: '账号累计'}, 'uk'),
            jsx('span', {style: tipVal, children: `${a.requests}次 · ${compactTok(a.total_tokens)} · ${fmtUsageCost(a)}${cny ? ` (${cny})` : ''}`}, 'uv')
          ]}, 'r-uall'),
          typeof a.cache_hit_pct === 'number' && jsxs('div', {style: tipRow, children: [
            jsx('span', {style: tipMuted, children: '账号缓存'}, 'mk'),
            jsx('span', {style: tipVal, children: `命中 ${a.cache_hit_pct}%${a.cache_saved_usd > 0 ? ` · 省 ${fmtUsd(a.cache_saved_usd)}` : ''}`}, 'mv')
          ]}, 'r-ucache')
        ]})
      })(),
      jsx('div', {style: tipDivider}, 'd3'),
      jsxs('div', {style: {...tipRow, fontSize: '10.5px', color: 'var(--ui-text-quaternary)'}, children: [
        jsx('span', {children: checkedStamp ? `${checkedStamp.slice(3)} 检查` : '等待检查'}, 'ft-l'),
        jsx('span', {children: '点击管理账号与设置'}, 'ft-r')
      ]}, 'r-foot')
    ]
  })
  const invalidateQuota = () => {
    markLiveQuota(connection, profile)
    return queryClient.invalidateQueries({queryKey: ['agy-acp-spike', 'plan-quota', connection, profile]})
  }
  const scoped = vars =>
    host.state?.connectionId?.get?.() === vars.connection &&
    host.state?.profile?.get?.() === vars.profile &&
    (!('expectedSessionId' in vars) || host.state?.focusedStoredSessionId?.get?.() === vars.expectedSessionId)
  // Owned by the CHIP, not the popover: a confirm followed by an immediate
  // dismiss must still settle. Cache writes ride mutationFn, so they land even
  // if the chip unmounts on a connection/profile switch.
  const applyBoundAccountCache = (vars, nextAccountId, nextLabel) => {
    if (!vars.handoffSessionId) return
    const key = ['agy-acp-spike', 'session-account', vars.connection, vars.profile, vars.handoffSessionId]
    queryClient.setQueryData(key, prev => {
      if (!prev || typeof prev !== 'object') return prev
      return {...prev, bound: true, account_id: nextAccountId, label: nextLabel, missing: false}
    })
    queryClient.invalidateQueries({queryKey: key, exact: true})
  }
  const selectAccount = useMutation({
    mutationFn: async vars => {
      const body = {account_id: vars.accountId, expected_revision: vars.revision, confirmed: true}
      if (vars.handoffSessionId) body.handoff_session_id = vars.handoffSessionId
      const data = await ctx.rest('/accounts/select', {
        method: 'POST', timeoutMs: 25_000, body
      })
      // The gateway returns the CAS receipt, not a replacement quota roster.
      // Patch active_id/revision immediately so the new default pins to top without closing the popover.
      const nextActiveId = data?.active_id ?? vars.accountId
      const nextRevision = typeof data?.revision === 'number' ? data.revision : undefined
      queryClient.setQueryData(['agy-acp-spike', 'accounts', vars.connection, vars.profile], prev => {
        if (!prev || typeof prev !== 'object') return prev
        const nextAccounts = Array.isArray(prev.accounts)
          ? prev.accounts.map(a => ({
              ...a,
              active: a.id === nextActiveId,
              ...(a.system && nextActiveId === 'system' ? {system_drifted: false} : {})
            }))
          : prev.accounts
        return {
          ...prev,
          active_id: nextActiveId,
          ...(nextRevision !== undefined ? {revision: nextRevision} : {}),
          accounts: nextAccounts
        }
      })
      markLiveRoster(vars.connection, vars.profile)
      markLiveQuota(vars.connection, vars.profile)
      queryClient.invalidateQueries({queryKey: ['agy-acp-spike', 'accounts', vars.connection, vars.profile]})
      queryClient.invalidateQueries({queryKey: ['agy-acp-spike', 'plan-quota', vars.connection, vars.profile]})
      if (data?.handoff?.changed) applyBoundAccountCache(vars, data.handoff.account_id || vars.accountId, data.handoff.label || vars.label)
      const defaultChanged = data?.changed !== false
      const handoffChanged = !!data?.handoff?.changed
      if (defaultChanged || handoffChanged) {
        invalidateDefaultModelOptions(queryClient, vars, {
          includeDefault: defaultChanged,
          includeHandoff: handoffChanged
        })
      }
      return data
    },
    onSuccess: (data, vars) => {
      setConflictLock(null)
      if (!scoped(vars)) return
      if (data?.handoff?.changed) {
        setNotice({kind: 'success', text: `已切至 ${vars.label} 并接力本会话（原轨迹无损迁移，热窗内可续吃缓存）。`})
        return
      }
      const stays = vars.boundId
        ? vars.boundId === vars.accountId
          ? '本会话一致'
          : `本会话仍留在 ${shortAccountTag(vars.boundLabel) || vars.boundLabel}`
        : ''
      setNotice({kind: 'success', text: `默认已切至 ${vars.label}${stays ? `（${stays}）` : ''}，新会话生效。`})
    },
    onError: (error, vars) => {
      if (!scoped(vars)) return
      const detail = parseErrorDetail(error)
      const targetSid = vars.handoffSessionId || vars.expectedSessionId
      if (detail?.error === 'handoff_failed_after_select' || detail?.select?.applied === true) {
        setConflictLock(null)
        markLiveRoster(vars.connection, vars.profile)
        markLiveQuota(vars.connection, vars.profile)
        queryClient.invalidateQueries({queryKey: ['agy-acp-spike', 'accounts', vars.connection, vars.profile]})
        queryClient.invalidateQueries({queryKey: ['agy-acp-spike', 'plan-quota', vars.connection, vars.profile]})
        if (targetSid) {
          queryClient.invalidateQueries({
            queryKey: ['agy-acp-spike', 'session-account', vars.connection, vars.profile, targetSid],
            exact: true
          })
        }
        invalidateDefaultModelOptions(queryClient, vars, {
          includeDefault: detail?.select?.changed !== false,
          includeHandoff: !!detail?.handoff?.applied
        })
        const msg = detail?.message || errorText(error)
        setNotice({
          kind: 'error',
          text: detail?.handoff?.applied
            ? `默认已切至 ${vars.label}，本会话已迁入但账本记录失败：${msg}`
            : `默认账号已切至 ${vars.label}（新会话生效），但本会话接力失败：${msg}。已刷新最新状态，可点击「迁至默认」重试接力。`
        })
        return
      }
      if (conflictOf(error)) {
        setConflictLock({connection: vars.connection, profile: vars.profile, revision: vars.revision})
        markLiveRoster(vars.connection, vars.profile)
        markLiveQuota(vars.connection, vars.profile)
        queryClient.invalidateQueries({queryKey: ['agy-acp-spike', 'accounts', vars.connection, vars.profile]})
        queryClient.invalidateQueries({queryKey: ['agy-acp-spike', 'plan-quota', vars.connection, vars.profile]})
        if (targetSid) {
          queryClient.invalidateQueries({
            queryKey: ['agy-acp-spike', 'session-account', vars.connection, vars.profile, targetSid],
            exact: true
          })
        }
        if (vars.handoffSessionId && vars.handoffRuntimeId) {
          invalidateDefaultModelOptions(queryClient, vars, {includeDefault: false, includeHandoff: true})
        }
        setNotice({
          kind: 'conflict',
          text: vars.handoffSessionId
            ? '账号列表版本已变化（409），已同步刷新列表与本会话当前归属；请核对最新状态后再确认。'
            : '账号列表已变化（版本不一致），已重新读取，请再次确认。'
        })
      } else {
        setNotice({kind: 'error', text: `切换失败：${errorText(error)}。选择已保留，可重试。`})
      }
    }
  })
  const handoffAccount = useMutation({
    mutationFn: async vars => {
      const data = await ctx.rest('/accounts/handoff', {
        method: 'POST', timeoutMs: 25_000,
        body: {session_id: vars.handoffSessionId, account_id: vars.accountId}
      })
      if (data?.changed) applyBoundAccountCache(vars, data.account_id || vars.accountId, data.label || vars.label)
      markLiveRoster(vars.connection, vars.profile)
      markLiveQuota(vars.connection, vars.profile)
      queryClient.invalidateQueries({queryKey: ['agy-acp-spike', 'accounts', vars.connection, vars.profile]})
      queryClient.invalidateQueries({queryKey: ['agy-acp-spike', 'plan-quota', vars.connection, vars.profile]})
      if (data?.changed) invalidateDefaultModelOptions(queryClient, vars)
      return data
    },
    onSuccess: (data, vars) => {
      if (!scoped(vars)) return
      setNotice({
        kind: 'success',
        text: data?.changed
          ? `本会话已无损迁至 ${vars.label}，下轮对话直接续聊（热窗内可续吃缓存）。`
          : `本会话当前已在 ${vars.label}。`
      })
    },
    onError: (error, vars) => {
      if (!scoped(vars)) return
      const detail = parseErrorDetail(error)
      if (detail?.applied === true) {
        if (vars.handoffSessionId) {
          applyBoundAccountCache(vars, detail.account_id || vars.accountId, vars.label)
        }
        markLiveRoster(vars.connection, vars.profile)
        markLiveQuota(vars.connection, vars.profile)
        queryClient.invalidateQueries({queryKey: ['agy-acp-spike', 'accounts', vars.connection, vars.profile]})
        queryClient.invalidateQueries({queryKey: ['agy-acp-spike', 'plan-quota', vars.connection, vars.profile]})
        invalidateDefaultModelOptions(queryClient, vars)
        setNotice({kind: 'error', text: `本会话已迁至 ${vars.label}，但账本记录失败：${detail.message || errorText(error)}`})
        return
      }
      setNotice({kind: 'error', text: `本会话接力失败：${errorText(error)}`})
    }
  })
  const changeOpen = next => { setOpen(next); if (next) setNotice(null) }
  React.useEffect(() => {
    activeChipOpener = () => {
      setNotice(null)
      setOpen(true)
    }
    return () => { activeChipOpener = null }
  }, [])
  const tipStyle = {
    '--foreground': 'var(--ui-bg-elevated)',
    background: 'var(--ui-bg-elevated)',
    color: 'var(--ui-text-primary)',
    border: '1px solid var(--ui-stroke-secondary)',
    borderRadius: '8px',
    padding: '8px 10px',
    boxShadow: '0 8px 24px rgba(0, 0, 0, 0.42)'
  }
  return jsxs(Popover, {open, onOpenChange: changeOpen, children: [
    jsx(Tip, {label: tipContent, style: tipStyle, children: jsx(PopoverTrigger, {asChild: true, children:
      jsxs('button', {
        type: 'button', ref: triggerRef, 'data-agy-quota-chip': '', 'aria-haspopup': 'dialog', 'aria-expanded': open,
        'aria-label': `${text}${effectiveShort ? ` · ${effectiveShort}` : ''}${effectiveTier ? ` ${effectiveTier.label}` : ''}${shortage}${stale}${bound ? boundChecked : stamp(query.data?.checked_at)}；打开账号与额度面板`,
        style: {whiteSpace: 'nowrap', fontVariantNumeric: 'tabular-nums', fontSize: '11px'},
        className: 'flex items-center gap-1 rounded-[3px] px-1 text-(--ui-text-secondary) hover:bg-(--chrome-action-hover) hover:text-(--ui-text-primary) aria-expanded:bg-(--chrome-action-hover)',
        children: [
          jsx('span', {children: 'AGY'}, 'pfx'),
          showChipAccount && effectiveShort && jsx('span', {
            style: {color: 'var(--ui-text-primary)', fontWeight: 500},
            children: effectiveShort
          }, 'acct'),
          effectiveTier && jsx('span', {
            style: {
              fontSize: '9px', lineHeight: '13px', fontWeight: 600,
              padding: '0 4px', borderRadius: '3px',
              color: effectiveTier.color, background: effectiveTier.bg,
              border: `1px solid ${effectiveTier.border}`
            },
            children: effectiveTier.label
          }, 'tier'),
          hasHeat && jsx(CacheHeatCountdown, {heat: rawHeat, fetchedAtMs: heatFetchedAtMs, mode: 'chip'}, 'heat'),
          jsx('span', {children: `${quotaTail}${shortage}${stale}`}, 'q')
        ]
      })})
    }, 'tip'),
    jsx(PopoverContent, {align: 'end', side: 'top', collisionPadding: 12, 'aria-labelledby': titleId,
      ref: contentRef, tabIndex: -1,
      style: {width: '356px', maxWidth: 'calc(100vw - 24px)', boxSizing: 'border-box'},
      className: 'p-0 outline-none',
      // Radix focuses the first tabbable; the panel itself is the stable landing point, and the
      // trigger (never a row) takes focus back on every close — Escape included.
      onOpenAutoFocus: event => { event.preventDefault(); contentRef.current?.focus() },
      onCloseAutoFocus: event => { event.preventDefault(); triggerRef.current?.focus() },
      children: jsx(AccountPopover, {
        ctx, connection, profile, titleId, groups: displayGroups,
        selected: panelQuotaGroup(displayGroups, selected, focusView?.group?.name)?.name,
        onPickGroup: name => { select(name); ctx.storage.set('quotaGroup', name) },
        usageScope, onPickUsageScope: s => { setUsageScope(s); ctx.storage.set('usageScope', s) },
        activeFallback: Object.prototype.hasOwnProperty.call(query.data || {}, 'active_id') ? query.data.active_id : null,
        quotaLabel: query.data?.label || null, queryManagedOnly: !!query.data?.managed_only,
        onChanged: invalidateQuota, select: selectAccount, handoff: handoffAccount, sessionBusy,
        notice, setNotice, conflictLock, onClearConflictLock: () => setConflictLock(null), scoped,
        binding: binding.data || null, boundId, boundLabel, boundRow, bindingKnown, bindingUnknown,
        rawHeat, heatFetchedAtMs, hasHeat, sessionId, runtimeId, contentRef
      })}, 'content')
  ]})
}

function AccountPopover({ctx, connection, profile, titleId, groups, selected, onPickGroup, usageScope, onPickUsageScope, activeFallback, quotaLabel, queryManagedOnly, onChanged, select, handoff, sessionBusy, notice, setNotice, conflictLock, onClearConflictLock, scoped, binding, boundId, boundLabel, boundRow, bindingKnown, bindingUnknown, rawHeat, heatFetchedAtMs, hasHeat, sessionId, runtimeId, contentRef}) {
  const hasSession = !!sessionId
  const scope = scopeKey(connection, profile)
  const [stagedId, setStagedId] = React.useState(null)
  const [attempt, setAttemptState] = React.useState(() => attempts.get(scope) || null)
  const [loginPending, setLoginPending] = React.useState(false)
  const [cancelPending, setCancelPending] = React.useState(false)
  const [refreshPending, setRefreshPending] = React.useState(false)
  const [recheckingId, setRecheckingId] = React.useState(null)
  const [loginError, setLoginError] = React.useState(null)
  const attemptRef = React.useRef(attempt)
  attemptRef.current = attempt
  const sent = React.useRef(false)
  const rosterListRef = React.useRef(null)
  const prevActiveIdRef = React.useRef(undefined)
  React.useEffect(() => { if (!select.isPending && !handoff.isPending) sent.current = false })
  React.useEffect(() => { if (notice?.kind === 'success') setStagedId(null) }, [notice])
  React.useEffect(() => {
    setStagedId(null)
    setNotice(null)
  }, [sessionId, runtimeId])
  const setAttempt = value => {
    attemptRef.current = value
    if (value) attempts.set(scope, value)
    else attempts.delete(scope)
    setAttemptState(value)
  }

  const queryClient = useQueryClient()
  const roster = useQuery(rosterQueryOptions(ctx, connection, profile, true))
  const refreshAll = async () => {
    if (refreshPending) return
    setRefreshPending(true)
    try {
      await ctx.rest('/accounts/refresh', {method: 'POST', body: {}, timeoutMs: 25_000})
      markLiveRoster(connection, profile)
      markLiveQuota(connection, profile)
      await Promise.allSettled([roster.refetch(), onChanged()])
    } catch (error) {
      setNotice({kind: 'error', text: `刷新失败：${errorText(error)}`})
    } finally {
      setRefreshPending(false)
    }
  }
  const recheckAccount = async target => {
    const aid = target?.id
    if (!aid || recheckingId) return
    setRecheckingId(aid)
    setNotice(null)
    try {
      const res = await ctx.rest('/accounts/recheck', {
        method: 'POST', timeoutMs: 25_000, body: {account_id: aid}
      })
      markLiveRoster(connection, profile)
      markLiveQuota(connection, profile)
      await Promise.allSettled([roster.refetch(), onChanged()])
      const label = target.email || target.label || aid
      if (res?.verified) {
        setNotice({kind: 'success', text: `${label} 复检通过，已恢复可用。`})
      } else {
        setNotice({
          kind: 'error',
          text: `${label} 仍需验证或未就绪${res?.reason ? `（${res.reason}）` : ''}。`
        })
      }
    } catch (error) {
      setNotice({kind: 'error', text: `复检失败：${errorText(error)}`})
    } finally {
      setRecheckingId(null)
    }
  }
  const subagentMode = roster.data?.subagent_mode === 'hermes' ? 'hermes' : 'acp'
  const switchSubagentMode = useMutation({
    mutationFn: async nextMode => ctx.rest('/settings', {
      method: 'POST', timeoutMs: 10_000, body: {subagent_mode: nextMode}
    }),
    onSuccess: (data, nextMode) => {
      const saved = data?.subagent_mode === 'hermes' ? 'hermes' : nextMode
      queryClient.setQueryData(['agy-acp-spike', 'accounts', connection, profile], prev =>
        prev && typeof prev === 'object' ? {...prev, subagent_mode: saved} : prev
      )
      setNotice({
        kind: 'success',
        text: saved === 'hermes'
          ? '已切至 Hermes 子代理（走 Hermes delegation 模型，下轮生效）。'
          : '已切至 ACP 子代理（走 AGY 内置子代理，下轮生效）。'
      })
    },
    onError: error => {
      setNotice({kind: 'error', text: `切换子代理模式失败：${errorText(error)}`})
    }
  })
  const switchManagedOnly = useMutation({
    mutationFn: async nextIso => ctx.rest('/settings', {
      method: 'POST', timeoutMs: 10_000, body: {managed_only: !!nextIso}
    }),
    onSuccess: (data, nextIso) => {
      const enabled = typeof data?.managed_only === 'boolean' ? data.managed_only : !!nextIso
      setStagedId(null)
      markLiveRoster(connection, profile)
      markLiveQuota(connection, profile)
      queryClient.invalidateQueries({queryKey: ['agy-acp-spike', 'accounts', connection, profile]})
      queryClient.invalidateQueries({queryKey: ['agy-acp-spike', 'plan-quota', connection, profile]})
      setNotice({
        kind: 'success',
        text: enabled
          ? '已开启桌面端隔离：仅使用独立沙箱账号，Antigravity 桌面端切号不再同步或覆盖 Hermes 默认账号。'
          : '已关闭桌面端隔离：重新显示本机钥匙串共享槽位。'
      })
    },
    onError: error => {
      setNotice({kind: 'error', text: `切换桌面隔离失败：${errorText(error)}`})
    }
  })
  const applyTierToCache = (accountId, nextTier, tiersMap = null) => {
    queryClient.setQueryData(['agy-acp-spike', 'accounts', connection, profile], prev => {
      if (!prev || typeof prev !== 'object' || !Array.isArray(prev.accounts)) return prev
      return {
        ...prev,
        account_tiers: tiersMap || prev.account_tiers,
        accounts: prev.accounts.map(a => (a.id === accountId ? {...a, tier: nextTier} : a))
      }
    })
    queryClient.setQueryData(['agy-acp-spike', 'plan-quota', connection, profile], prev => {
      if (!prev || typeof prev !== 'object') return prev
      if (prev.active_id !== accountId) return prev
      return {
        ...prev,
        tier: nextTier,
        account: prev.account ? {...prev.account, tier: nextTier} : prev.account
      }
    })
  }
  const setAccountTier = useMutation({
    mutationFn: async ({accountId, tier}) => ctx.rest('/settings', {
      method: 'POST', timeoutMs: 10_000, body: {account_tier: {account_id: accountId, tier}}
    }),
    onMutate: ({accountId, tier, prevTier}) => {
      applyTierToCache(accountId, tier)
      return {accountId, prevTier: prevTier || ''}
    },
    onSuccess: (data, {accountId, tier}) => {
      const tiers = (data && typeof data.account_tiers === 'object' && data.account_tiers) || null
      const savedTier = tiers ? (tiers[accountId] || '') : tier
      applyTierToCache(accountId, savedTier, tiers)
    },
    onError: (error, _vars, rollback) => {
      if (rollback) applyTierToCache(rollback.accountId, rollback.prevTier)
      setNotice({kind: 'error', text: `保存会员标识失败：${errorText(error)}`})
    }
  })
  const accounts = Array.isArray(roster.data?.accounts) ? roster.data.accounts : []
  const revision = roster.data?.revision
  const managedOnly = roster.data ? !!roster.data.managed_only : !!queryManagedOnly
  const hasExplicitActiveId = !!roster.data && Object.prototype.hasOwnProperty.call(roster.data, 'active_id')
  const activeId = hasExplicitActiveId ? roster.data.active_id : activeFallback
  const active = accounts.find(a => a.id === activeId)
  const orderedAccounts = React.useMemo(() => {
    if (accounts.length <= 1) return accounts
    const rank = a => (a.id === activeId ? 0 : (boundId && a.id === boundId ? 1 : 2))
    return [...accounts].sort((a, b) => rank(a) - rank(b))
  }, [accounts, activeId, boundId])
  React.useEffect(() => {
    const prev = prevActiveIdRef.current
    prevActiveIdRef.current = activeId
    if (prev !== undefined && prev !== activeId && activeId) {
      const el = rosterListRef.current
      if (el) {
        if (typeof el.scrollTo === 'function') el.scrollTo({top: 0, behavior: 'smooth'})
        else el.scrollTop = 0
      }
    }
  }, [activeId])
  const boundEmail = accounts.find(a => a.id === boundId)?.email
  const staged = accounts.find(a => a.id === stagedId) || null
  const exists = id => accounts.some(a => a.id === id)
  const conflict = notice?.kind === 'conflict'
  const message = notice?.text || null
  const pricing = roster.data?.pricing || null

  React.useEffect(() => {
    if (
      conflictLock &&
      conflictLock.connection === connection &&
      conflictLock.profile === profile &&
      !roster.isFetching &&
      !roster.isError &&
      revision !== undefined &&
      revision !== null &&
      revision !== conflictLock.revision
    ) {
      onClearConflictLock?.()
    }
  }, [conflictLock, connection, profile, revision, roster.isFetching, roster.isError])

  // If the current active account is low (<20%), highlight the best backup among other accounts.
  const activeMin = active ? minRemainingOf(active.groups) : null
  let recommendedId = null
  if (accounts.length > 1 && activeMin !== null && activeMin < 0.2) {
    let bestScore = -1
    for (const a of accounts) {
      if (a.id === activeId) continue
      if (a.status === 'error' || a.status === 'unavailable' || a.status === 'failed' || a.status === 'disabled' || a.status === 'expired' || a.status === 'needs_login' || a.status === 'signed_out') continue
      const score = minRemainingOf(a.groups)
      if (score === null || score <= activeMin + 0.1) continue
      if (score > bestScore || (score === bestScore && String(a.id) < String(recommendedId))) {
        bestScore = score
        recommendedId = a.id
      }
    }
  }

  // A refetch can drop the staged account (another window switched/removed it).
  React.useEffect(() => {
    if (stagedId && accounts.length && !exists(stagedId)) {
      setStagedId(null)
      setNotice({kind: 'hint', text: '账号列表已更新，请重新选择。'})
    }
  }, [accounts, stagedId])
  React.useEffect(() => {
    const cur = accounts.find(a => a.id === stagedId)
    const driftedSys = !!cur && !!cur.system && !!cur.system_drifted
    if (stagedId && stagedId === activeId && !driftedSys && (!boundId || stagedId === boundId)) {
      setStagedId(null)
    }
  }, [accounts, activeId, boundId, stagedId])

  const applyLoginResult = (prev, res, {fromCancel = false} = {}) => {
    const status = String(res?.status || prev?.status || 'running')
    const id = loginAttemptId(res) || prev?.id || null
    const detail = typeof res?.detail === 'string'
      ? res.detail
      : (res?.status && res.status !== prev?.status ? '' : prev?.detail || '')
    const next = {...prev, id, status, detail, message: res?.message || ''}
    if (DONE.has(status)) {
      // Auto-dismiss the login panel once verified so it never bloats the popover permanently.
      setAttempt(null)
      const lateCancel = fromCancel || next.detail === 'cancelled_during_verify'
      setNotice({
        kind: 'success',
        text: next.detail === 'duplicate_identity_existing_kept' ? '此账号已存在，已保留原登录；未新增账号。'
          : lateCancel ? '取消前登录已完成，账号已添加。' : '登录完成，新账号已加入列表（独立沙箱隔离）。'
      })
      roster.refetch(); onChanged()
    } else {
      setAttempt(next)
      if (status === 'cancelled') {
        setNotice({kind: 'hint', text: '登录已取消。'})
      } else if (FAILED.has(status)) {
        const reason = res?.message || loginDetailText(next.detail)
        setNotice({
          kind: 'error',
          text: `登录${status === 'expired' ? '已过期' : '失败'}${reason ? `：${reason}` : ''}`
        })
      } else if (fromCancel) {
        setNotice({
          kind: 'hint',
          text: status === 'verifying'
            ? '正在向后端确认取消；若验证已提交，账号仍可能添加。'
            : '已发送取消请求，等待后端确认。'
        })
      }
    }
    return {next, status}
  }

  // Poll only while this popover is open; closing stops it. The backend owns
  // the verified completion, so a DONE result refetches the canonical roster.
  React.useEffect(() => {
    if (!attempt?.id || !isPendingStatus(attempt.status)) return
    let stop = false
    let timer
    let errCount = 0
    const attemptId = attempt.id
    const tick = async () => {
      try {
        const res = await ctx.rest(`/accounts/login/${encodeURIComponent(attemptId)}`, {timeoutMs: 15_000})
        if (stop) return
        errCount = 0
        setLoginError(null)
        const current = attemptRef.current
        if (!current || current.id !== attemptId || !isPendingStatus(current.status)) return
        const {status} = applyLoginResult(current, res)
        if (DONE.has(status) || FAILED.has(status)) return
      } catch (error) {
        if (stop) return
        errCount += 1
        if (isClientHttpError(error) || errCount >= MAX_LOGIN_POLL_ERRORS) {
          const msg = `登录状态轮询已停止：${errorText(error)}`
          setLoginError(msg)
          const current = attemptRef.current
          if (current && current.id === attemptId) {
            setAttempt({...current, status: 'error', message: errorText(error)})
          }
          return
        }
        setLoginError(errorText(error))
      }
      if (!stop) timer = setTimeout(tick, LOGIN_POLL_MS)
    }
    timer = setTimeout(tick, 1_200)
    return () => { stop = true; clearTimeout(timer) }
  }, [attempt?.id, attempt?.status])

  const busy = select.isPending || handoff.isPending || loginPending || cancelPending || switchManagedOnly.isPending
  const conflictPending = !!conflictLock && conflictLock.connection === connection && conflictLock.profile === profile && (roster.isFetching || roster.isError || revision === conflictLock.revision)
  const stagedDriftedSystem = !!staged && !!staged.system && !!staged.system_drifted
  const canConfirmDefault = !!staged && (staged.id !== activeId || stagedDriftedSystem) && revision !== undefined && revision !== null && !busy && !conflict && !conflictPending
  const canHandoffToStaged = !!staged && !!boundId && !binding?.missing && staged.id !== boundId && !busy && !sessionBusy
  const stagedShort = staged ? (shortAccountTag(staged.email || staged.label) || staged.email || staged.label) : ''
  const confirmLabel = stagedDriftedSystem
    ? `确认接受桌面账号 ${staged.email || staged.label}`
    : (staged ? `确认切换到 ${staged.email || staged.label}` : '确认切换')
  const showSwitchAndHandoff = !!staged && staged.id !== activeId && !!boundId && !binding?.missing && staged.id !== boundId
  const showHandoffOnly = !!staged && staged.id === activeId && !stagedDriftedSystem && !!boundId && !binding?.missing && staged.id !== boundId
  const showConfirm = (!!staged && (staged.id !== activeId || stagedDriftedSystem)) || showHandoffOnly || (!!activeId && !!accounts.length && !active)

  // Arrow keys move real focus between rows and stage as they go (radio semantics); Enter then
  // still needs the explicit confirm button, so a keyboard pass never switches by accident.
  const onRowKeys = event => {
    if (!['ArrowDown', 'ArrowUp', 'Home', 'End'].includes(event.key)) return
    const nodes = [...(contentRef.current?.querySelectorAll('[data-agy-account-row]') || [])]
      .filter(node => !node.disabled && node.getAttribute('aria-disabled') !== 'true')
    if (!nodes.length) return
    event.preventDefault()
    const at = nodes.indexOf(document.activeElement)
    const index = event.key === 'Home' ? 0 : event.key === 'End' ? nodes.length - 1
      : event.key === 'ArrowDown' ? (at + 1) % nodes.length : (at <= 0 ? nodes.length - 1 : at - 1)
    nodes[index].focus()
    const id = nodes[index].getAttribute('data-agy-account-id')
    if (id) { setNotice(null); setStagedId(id) }
  }

  const sameFocus = () => {
    if (!scoped({connection, profile, expectedSessionId: sessionId})) return false
    if (host.state?.focusedStoredSessionId?.get?.() !== sessionId) return false
    const liveFocused = (host.state?.focusedSessionId || host.state?.activeSessionId)?.get?.()
    if (liveFocused && runtimeId && liveFocused !== runtimeId) return false
    return true
  }

  const confirm = ({withHandoff = false} = {}) => {
    if (!canConfirmDefault || sent.current || !sameFocus()) return
    if (withHandoff && !canHandoffToStaged) return
    sent.current = true
    setNotice(null)
    const unboundSessionIds = []
    if (hasSession && bindingKnown && !boundId) {
      if (typeof runtimeId === 'string' && runtimeId) unboundSessionIds.push(runtimeId)
    }
    const handoffRuntimeId = withHandoff && typeof runtimeId === 'string' && runtimeId ? runtimeId : null
    select.mutate({
      accountId: staged.id, revision, label: staged.email || staged.label || staged.id, connection, profile,
      expectedSessionId: sessionId,
      boundId, boundLabel: boundEmail || boundLabel || null, unboundSessionIds,
      handoffSessionId: withHandoff ? sessionId : null,
      handoffRuntimeId
    })
  }

  const triggerHandoff = target => {
    if (!target || !sessionId || !boundId || binding?.missing || target.id === boundId || busy || sessionBusy || sent.current || !sameFocus()) return
    sent.current = true
    setNotice(null)
    handoff.mutate({
      accountId: target.id, label: target.email || target.label || target.id,
      connection, profile, expectedSessionId: sessionId, handoffSessionId: sessionId,
      unboundSessionIds: typeof runtimeId === 'string' && runtimeId ? [runtimeId] : []
    })
  }

  const startLogin = async () => {
    if (busy) return
    setLoginError(null)
    setNotice(null)
    setLoginPending(true)
    try {
      const res = await ctx.rest('/accounts/login/start', {method: 'POST', body: {}, timeoutMs: 30_000})
      const {next, status} = applyLoginResult({startedAt: Date.now()}, res)
      if (isPendingStatus(status) && !next.id) setNotice({kind: 'hint', text: '请按终端提示完成登录，完成后点刷新。'})
    } catch (error) {
      setLoginError(errorText(error))
    } finally {
      setLoginPending(false)
    }
  }

  const cancelLogin = async () => {
    const current = attemptRef.current
    if (!current?.id || cancelPending || !isPendingStatus(current.status)) return
    const targetId = current.id
    setLoginError(null)
    setCancelPending(true)
    const path = `/accounts/login/${encodeURIComponent(targetId)}`
    try {
      let res
      let fromCancel = false
      try {
        res = await ctx.rest(`${path}/cancel`, {method: 'POST', body: {}, timeoutMs: 15_000})
        fromCancel = true
      } catch (error) {
        setLoginError(`取消失败：${errorText(error)}`)
      }
      if (!res?.status) res = await ctx.rest(path, {timeoutMs: 15_000})
      const latest = attemptRef.current
      if (latest?.id === targetId && isPendingStatus(latest.status) && res?.status) {
        applyLoginResult(latest, res, {fromCancel})
      }
    } catch (error) {
      // A failed readback cannot establish cancellation; polling remains active.
      setLoginError(previous => previous || errorText(error))
    } finally {
      setCancelPending(false)
    }
  }

  const loginBusy = !!attempt && isPendingStatus(attempt.status)
  const showLoginPanel = !!attempt && !DONE.has(attempt.status)
  const pricingDate = typeof pricing?.checked_at === 'string' ? pricing.checked_at.slice(0, 10) : ''
  const multiAccount = accounts.length > 1
  const sessionDiffers = !!boundId && !!activeId && boundId !== activeId
  const showScopeBanner = !!binding?.missing || (hasSession && bindingUnknown) || (multiAccount && (sessionDiffers || (hasSession && !boundId)))
  const showNonDefaultProfile = !!profile && profile !== 'default'
  const hasAnyUsage = accounts.some(a => !!a.usage)

  return jsxs('div', {'data-agy-account-popover': '', className: 'text-xs', children: [
    jsxs('div', {className: 'flex items-center gap-1.5 px-3 pt-2 pb-1.5', children: [
      jsxs('div', {className: 'flex min-w-0 flex-1 items-center gap-1.5', children: [
        jsx('div', {id: titleId, className: 'truncate text-[0.8125rem] font-semibold text-(--ui-text-primary)', children: 'Antigravity 账号'}, 'name'),
        multiAccount && jsx('span', {
          style: {fontSize: '10px', color: 'var(--ui-text-quaternary)'},
          children: `${accounts.length}`
        }, 'cnt'),
        showNonDefaultProfile && jsxs('span', {className: 'inline-flex shrink-0 items-center gap-1 rounded-[3px] bg-(--ui-bg-quaternary) px-1.5 py-0.5 text-[0.625rem] text-(--ui-text-tertiary)', children: [
          jsx('span', {'aria-hidden': 'true', style: {color: profileColor(profile) || 'var(--ui-text-quaternary)'}, children: '●'}, 'dot'),
          jsx('span', {className: 'truncate', children: profile}, 'profile')
        ]}, 'profile-pill')
      ]}, 'title'),
      !loginBusy && roster.data?.login_available === true && jsx(Button, {
        variant: 'outline', size: 'micro', type: 'button', 'data-agy-add-account': '', disabled: busy,
        onClick: startLogin, children: loginPending ? '启动中…' : '+ 添加'
      }, 'add-top'),
      jsx(Button, {variant: 'text', size: 'micro', type: 'button', 'data-agy-accounts-refresh': '', disabled: refreshPending || roster.isFetching,
        onClick: refreshAll, children: (refreshPending || roster.isFetching) ? '刷新中…' : '刷新'}, 'refresh')
    ]}, 'header'),
    showScopeBanner && (boundId || (hasSession && bindingUnknown)
      ? jsxs('div', {'data-agy-scope-summary': boundId ? 'bound' : 'unknown', role: 'status',
          style: {
            display: 'flex', alignItems: 'center', justifyContent: 'space-between', gap: '8px',
            fontSize: '10.5px', padding: '4px 8px', margin: '0 10px 6px', borderRadius: '4px',
            background: 'var(--ui-bg-quaternary)', color: 'var(--ui-text-secondary)'
          },
          children: [
          jsxs('div', {style: {minWidth: 0, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap'}, children: [
            jsx('span', {className: 'font-medium text-(--ui-text-primary)', children: '本会话：'}, 'label'),
            boundId
              ? jsx('span', {children: `${shortAccountTag(boundEmail || boundLabel) || boundEmail || boundLabel || MISSING_LABEL}${binding?.missing ? '（已移除）' : ''}`}, 'value')
              : jsx('span', {children: '归属读取失败；下面展示新聊天默认账号。'}, 'value')
          ]}, 'scope-text'),
          sessionDiffers && !binding?.missing && active && jsx('button', {
            type: 'button', 'data-agy-handoff-default': '',
            disabled: busy || sessionBusy,
            title: sessionBusy ? '回复进行中，结束后可切号接力' : `将本会话轨迹无损迁至默认账号 ${active.email || active.label}（热窗内可续吃缓存）`,
            onClick: () => triggerHandoff(active),
            style: {
              flexShrink: 0, fontSize: '10px', lineHeight: '16px', padding: '0 6px', borderRadius: '3px',
              border: '1px solid var(--ui-stroke-secondary)', background: 'var(--ui-bg-primary)',
              color: sessionBusy ? 'var(--ui-text-quaternary)' : 'var(--ui-text-primary)',
              cursor: (busy || sessionBusy) ? 'not-allowed' : 'pointer'
            },
            children: handoff.isPending ? '迁移中…' : '迁至默认'
          }, 'handoff-def')
        ]}, 'scope-summary')
      : jsxs('div', {'data-agy-scope-summary': 'unbound',
          style: {fontSize: '10.5px', padding: '4px 8px', margin: '0 10px 6px', borderRadius: '4px', background: 'var(--ui-bg-quaternary)', color: 'var(--ui-text-secondary)'},
          children: [
          jsx('span', {className: 'font-medium text-(--ui-text-primary)', children: '新会话：'}, 'label'),
          jsx('span', {children: `将使用默认账号 ${active?.email || active?.label || (managedOnly ? '未选择' : '—')}`}, 'value')
        ]}, 'scope-summary')),
    hasHeat && jsx(CacheHeatCountdown, {heat: rawHeat, fetchedAtMs: heatFetchedAtMs, mode: 'popover'}, 'session-heat'),
    (groups.length > 1 || hasAnyUsage) && jsxs('div', {
      className: 'flex items-center justify-between gap-2 px-3 pb-1.5',
      children: [
        groups.length > 1
          ? jsx('div', {className: 'flex flex-wrap items-center gap-1', role: 'group', 'aria-label': '浏览模型额度池（仅面板）', children:
              groups.map(g => {
                const activeTab = g.name === selected
                return jsx('button', {type: 'button', 'data-agy-group-pick': g.name,
                  'aria-pressed': activeTab, onClick: () => onPickGroup(g.name),
                  style: activeTab
                    ? {background: 'var(--ui-bg-quaternary)', color: 'var(--ui-text-primary)', fontWeight: 600, borderColor: 'var(--ui-stroke-secondary)'}
                    : {background: 'transparent', color: 'var(--ui-text-tertiary)', fontWeight: 400, borderColor: 'transparent'},
                  className: 'rounded-[4px] border px-2 py-0.5 text-[0.6875rem] hover:bg-(--chrome-action-hover)',
                  children: groupLabel(g.name)}, g.name)
              })}, 'groups')
          : jsx('span', {className: 'text-[0.625rem] text-(--ui-text-quaternary)', children: 'Hermes 用量'}, 'u-lbl'),
        hasAnyUsage && jsx('div', {
          className: 'flex shrink-0 items-center gap-0.5 rounded-[4px] p-0.5',
          style: {background: 'var(--ui-bg-quaternary)', border: '1px solid var(--ui-stroke-tertiary)'},
          role: 'group', 'aria-label': 'Hermes 用量统计周期',
          children: USAGE_SCOPES.map(([key, label]) => {
            const activeScope = usageScope === key
            return jsx('button', {
              type: 'button', 'data-agy-usage-scope': key, 'aria-pressed': activeScope,
              onClick: () => onPickUsageScope(key),
              style: activeScope
                ? {background: 'var(--ui-bg-primary)', color: 'var(--ui-text-primary)', fontWeight: 600, boxShadow: '0 1px 2px rgba(0,0,0,0.2)'}
                : {background: 'transparent', color: 'var(--ui-text-tertiary)', fontWeight: 400},
              className: 'shrink-0 whitespace-nowrap rounded-[3px] px-1.5 py-0.5 text-[0.625rem]',
              children: label
            }, key)
          })
        }, 'usage-scope')
      ]
    }, 'toolbar'),
    jsx(Separator, {}, 'rule'),

    jsxs('div', {ref: rosterListRef, style: {maxHeight: '286px', overflowY: 'auto', padding: '6px 8px'}, children: [
      roster.isPending && jsx('div', {className: 'px-1 py-2 text-(--ui-text-tertiary)', role: 'status', children: '读取账号…'}, 'loading'),
      roster.isError && jsxs('div', {'data-agy-roster-error': '', role: 'alert', className: 'mx-1 mb-1 rounded-[3px] bg-destructive/10 px-2 py-1 text-[0.6875rem] text-destructive', children: [
        `账号列表读取失败：${errorText(roster.error)} `,
        jsx('button', {type: 'button', className: 'underline', onClick: () => roster.refetch(), children: '重试'})
      ]}, 'error'),
      !!orderedAccounts.length && jsx('div', {role: 'radiogroup', 'aria-label': 'Antigravity 账号；标记为本会话的账号不随默认切换搬家',
        className: 'flex flex-col gap-1.5', onKeyDown: onRowKeys, children:
        orderedAccounts.map((a, index) => jsx(AccountRow, {
          account: a, selectedGroup: selected, accountCount: accounts.length, usageScope,
          isDefault: a.id === activeId, isBound: a.id === boundId,
          isRecommended: a.id === recommendedId, staged: a.id === stagedId,
          tabbable: (stagedId ? a.id === stagedId : a.id === activeId) || (!stagedId && !activeId && index === 0),
          disabled: busy,
          rechecking: recheckingId === a.id,
          onRecheck: recheckAccount,
          onStage: () => {
            setNotice(null)
            const alreadyBoth = a.id === activeId && !(a.system && a.system_drifted) && (!boundId || a.id === boundId)
            setStagedId(alreadyBoth ? null : (stagedId === a.id ? null : a.id))
          },
          onCycleTier: () => {
            if (setAccountTier.isPending) return
            setAccountTier.mutate({accountId: a.id, tier: nextTierOf(a.tier), prevTier: a.tier || ''})
          }
        }, a.id))}, 'rows'),
      !accounts.length && !roster.isPending && (!roster.isError || !!roster.data) && (managedOnly
        ? jsxs('div', {'data-agy-managed-empty': '', className: 'mx-1 rounded-[3px] border border-(--ui-stroke-secondary) px-2 py-1.5', children: [
            jsx('div', {className: 'font-medium text-(--ui-text-secondary)', children: '隔离模式（暂无已保存账号）'}, 'title'),
            jsx('div', {className: 'mt-0.5 text-[0.6875rem] text-(--ui-text-tertiary)', children:
              roster.data?.login_note || '当前启用 managed-only 隔离模式，不回落系统登录；请先添加至少一个沙箱账号。'}, 'note')
          ]}, 'managed-empty')
        : jsxs('div', {'data-agy-system-login': '', className: 'mx-1 rounded-[3px] border border-(--ui-stroke-secondary) px-2 py-1.5', children: [
            jsx('div', {className: 'font-medium text-(--ui-text-secondary)', children: '当前系统登录（未保存为账号）'}, 'title'),
            jsx('div', {className: 'mt-0.5 text-[0.6875rem] text-(--ui-text-tertiary)', children:
              roster.data?.login_note || (quotaLabel ? `新聊天的默认是 ${quotaLabel}，不在已保存列表；切换后不会被保留，已有会话各自账号不受影响。` : 'agy 使用本机系统登录；添加账号后才会出现在这里。')}, 'note'),
            jsx('div', {className: 'mt-1 text-[0.625rem] text-(--ui-text-quaternary)', children: '系统登录不是已保存账号，也没有可切换的额度记录。'}, 'sep')
          ]}, 'system')),
      managedOnly && activeId === null && !!accounts.length && jsx('div', {'data-agy-unselected-managed': '', className: 'mx-1 mt-1 text-[0.6875rem] text-ds-warning', children: '当前隔离 profile 尚未选择默认账号：请先选中并确认一个账号。'}, 'unselected-managed'),
      activeId && accounts.length && !active && jsx('div', {'data-agy-unmanaged-active': '', className: 'mx-1 mt-1 text-[0.6875rem] text-ds-warning', children: '新聊天的默认账号不在已保存列表（系统登录）：确认切换后才会保存为账号。'}, 'unmanaged'),
      roster.data && roster.data.login_available !== true && roster.data.login_note && !!accounts.length &&
        jsx('div', {className: 'mx-1 mt-1 text-[0.6875rem] text-(--ui-text-tertiary)', children: roster.data.login_note}, 'login-note')
    ]}, 'roster'),

    jsxs('div', {className: 'border-t border-(--ui-stroke-secondary) px-3 py-2', children: [
      showLoginPanel && jsx(LoginPanel, {
        attempt, busy: loginBusy, cancelPending,
        onCancel: cancelLogin, onRefresh: refreshAll,
        onDismiss: () => { setAttempt(null); setLoginError(null) }
      }, 'login'),
      loginError && jsx('div', {'data-agy-login-error': '', role: 'alert', className: 'mb-1.5 text-[0.6875rem] text-destructive', children: loginError}, 'login-error'),
      message && jsx('div', {'data-agy-account-message': '', role: 'status', 'aria-live': 'polite',
        style: {wordBreak: 'break-word', whiteSpace: 'normal'},
        className: `mb-1.5 text-[0.6875rem] ${notice?.kind === 'error' ? 'text-destructive' : 'text-(--ui-text-secondary)'}`, children: message}, 'message'),
      conflict && jsx('div', {className: 'mb-1 text-[0.625rem] text-ds-warning', children: '版本已更新，确认按钮只在读取到最新列表后可用。'}, 'conflict'),
      showConfirm && (showSwitchAndHandoff
        ? jsxs('div', {className: 'mb-2 flex items-center gap-1.5', children: [
            jsx(Button, {
              variant: 'default', size: 'sm', type: 'button', style: {flex: 1, minWidth: 0},
              'data-agy-confirm-handoff': '',
              disabled: !canConfirmDefault || !canHandoffToStaged,
              title: sessionBusy ? '回复进行中，结束后可切号接力' : `切换默认至 ${staged.email || staged.label}，并无损迁移本会话轨迹（热窗内可续吃缓存）`,
              onClick: () => confirm({withHandoff: true}),
              children: select.isPending ? '切换接力中…' : `切至 ${stagedShort} 并接力`
            }, 'confirm-handoff'),
            jsx(Button, {
              variant: 'outline', size: 'sm', type: 'button', style: {flexShrink: 0},
              'data-agy-confirm': '',
              disabled: !canConfirmDefault,
              title: '仅修改新会话默认账号，保留当前会话在原账号',
              onClick: () => confirm({withHandoff: false}),
              children: '仅切默认'
            }, 'confirm-default-only')
          ]}, 'confirm-pair')
        : showHandoffOnly
          ? jsx(Button, {
              variant: 'default', size: 'sm', type: 'button', className: 'mb-2 w-full',
              'data-agy-handoff-only': '',
              disabled: !canHandoffToStaged,
              title: sessionBusy ? '回复进行中，结束后可切号接力' : `将本会话轨迹无损迁至 ${staged.email || staged.label}（热窗内可续吃缓存）`,
              onClick: () => triggerHandoff(staged),
              children: handoff.isPending ? '迁移接力中…' : `将本会话迁至 ${stagedShort}（接力续聊）`
            }, 'handoff-only')
          : jsx(Button, {
              variant: 'default', size: 'sm', type: 'button', className: 'mb-2 w-full', 'data-agy-confirm': '',
              disabled: !canConfirmDefault, onClick: () => confirm({withHandoff: false}),
              children: select.isPending ? '切换中…' : confirmLabel
            }, 'confirm')),
      sessionBusy && (showSwitchAndHandoff || showHandoffOnly) && jsx('div', {
        className: 'mb-1.5 text-[0.625rem] text-ds-warning',
        children: '当前回复进行中，等本轮结束后可一键切号接力。'
      }, 'busy-handoff-note'),
      jsxs('div', {
        className: 'flex items-center justify-between gap-2',
        children: [
          jsxs('div', {
            className: 'flex items-center gap-1.5',
            title: 'ACP：使用 AGY 内置子代理模型与额度\nHermes：使用 Hermes 配置的 delegation 模型（如 fast/strong），下轮对话立即生效',
            children: [
              jsx('span', {className: 'text-[0.6875rem] text-(--ui-text-secondary)', children: '子代理'}, 'sa-label'),
              jsx('div', {
                className: 'flex items-center gap-0.5 rounded-[4px] p-0.5',
                style: {background: 'var(--ui-bg-quaternary)', border: '1px solid var(--ui-stroke-tertiary)'},
                role: 'group', 'aria-label': '子代理执行引擎',
                children: [['acp', 'ACP'], ['hermes', 'Hermes']].map(([key, label]) => {
                  const activeMode = subagentMode === key
                  return jsx('button', {
                    type: 'button', 'data-agy-subagent-mode': key, 'aria-pressed': activeMode,
                    disabled: switchSubagentMode.isPending,
                    onClick: () => { if (!activeMode) switchSubagentMode.mutate(key) },
                    style: activeMode
                      ? {background: 'var(--ui-bg-primary)', color: 'var(--ui-text-primary)', fontWeight: 600, boxShadow: '0 1px 2px rgba(0,0,0,0.2)'}
                      : {background: 'transparent', color: 'var(--ui-text-tertiary)', fontWeight: 400},
                    className: 'rounded-[3px] px-1.5 py-0.5 text-[0.625rem]',
                    children: label
                  }, key)
                })
              }, 'sa-toggle')
            ]
          }, 'subagent-mode'),
          jsxs('div', {className: 'flex items-center gap-1.5', children: [
            jsx('button', {
              type: 'button',
              'data-agy-managed-only-toggle': managedOnly ? 'on' : 'off',
              'aria-pressed': managedOnly,
              disabled: busy || (!managedOnly && !accounts.some(a => !a.system)),
              title: managedOnly
                ? '当前已隔离桌面端（仅使用沙箱账号）；点击可重新显示本机共享槽位'
                : accounts.some(a => !a.system)
                  ? '开启后隐藏本机钥匙串共享槽位，Antigravity 桌面端切号永不同步/不覆盖 Hermes 账号与默认设置'
                  : '请先通过「+ 添加」登录至少一个独立沙箱账号后再开启桌面端隔离',
              onClick: () => switchManagedOnly.mutate(!managedOnly),
              style: managedOnly
                ? {
                    fontSize: '10px', lineHeight: '16px', fontWeight: 600,
                    padding: '0 6px', borderRadius: '3px', cursor: busy ? 'not-allowed' : 'pointer',
                    color: AGY_OK, background: agyTint(AGY_OK, 14),
                    border: `1px solid ${agyTint(AGY_OK, 40)}`
                  }
                : {
                    fontSize: '10px', lineHeight: '16px', fontWeight: 500,
                    padding: '0 6px', borderRadius: '3px',
                    cursor: (busy || !accounts.some(a => !a.system)) ? 'not-allowed' : 'pointer',
                    color: accounts.some(a => !a.system) ? 'var(--ui-text-secondary)' : 'var(--ui-text-quaternary)',
                    background: 'var(--ui-bg-quaternary)',
                    border: '1px solid var(--ui-stroke-secondary)'
                  },
              children: switchManagedOnly.isPending ? '切换中…' : (managedOnly ? '✓ 已隔离桌面' : '隔离桌面')
            }, 'managed-only-toggle'),
            pricingDate && jsx('span', {
              title: '仅统计 Hermes 会话 · 官方标准价',
              style: {fontSize: '10px', color: 'var(--ui-text-quaternary)', fontVariantNumeric: 'tabular-nums'},
              children: `单价 ${pricingDate}`
            }, 'date')
          ]}, 'foot-right')
        ]
      }, 'foot-row')
    ]}, 'footer')
  ]})
}

function AccountRow({account, selectedGroup, accountCount, usageScope, isDefault, isBound, isRecommended, staged, tabbable, disabled, rechecking, onRecheck, onStage, onCycleTier}) {
  const [statusText, tone] = statusOf(account.status)
  const health = account.health && typeof account.health === 'object' ? account.health : null
  const needsVerification = !!health?.needs_verification
  const cooldownSec = Number(health?.cooldown_remaining_s || 0)
  const inCooldown = Number.isFinite(cooldownSec) && cooldownSec > 0
  const cooldownMins = inCooldown ? Math.max(1, Math.ceil(cooldownSec / 60)) : 0
  const groups = Array.isArray(account.groups) ? account.groups : []
  const primaryGroup = panelQuotaGroup(groups, selectedGroup)
  const otherGroups = primaryGroup ? groups.filter(g => g.name !== primaryGroup.name) : []
  const primaryWindows = primaryGroup ? sortWindows(primaryGroup) : []
  const short = exhausted(groups) ? ' · 额度不足' : ''
  const stamp = Number(account.checked_at)
  const checked = Number.isFinite(stamp) && stamp > 0 ? stamp * (stamp > 1e12 ? 1 : 1000) : null
  const when = checked ? relativeTime(checked) : '未检查'
  const usageMissingCycle = usageScope === 'cycle' && !!account.usage && !account.usage.cycle
  const usage = usageMissingCycle ? null : (account.usage?.[usageScope] || account.usage?.all || null)
  const hasUsageActivity = !!usage && (usage.requests > 0 || usage.total_tokens > 0)
  const models = Array.isArray(usage?.models)
    ? usage.models
    : (usageScope === 'all' && Array.isArray(account.usage?.models) ? account.usage.models : [])
  const cny = usage ? fmtCny(usage.cost_cny) : ''
  const tierMeta = tierMetaOf(account.tier)
  const cycleNote = usageScope === 'cycle' ? cycleRangeNote(usage) : ''
  const usageDetailTitle = usage ? [
    ...(cycleNote ? [cycleNote] : []),
    `Hermes ${usage.requests} 次请求 · ${usage.sessions} 个会话`,
    `输入 ${compactTok(usage.input_tokens)} · 缓存读 ${compactTok(usage.cache_read_tokens)} · 输出 ${compactTok(usage.output_tokens)}`,
    `等价 ${fmtUsd(usage.cost_usd)}${cny ? ` (≈${cny})` : ''}${usage.cache_saved_usd > 0 ? ` · 缓存省 ${fmtUsd(usage.cache_saved_usd)}` : ''}`,
    ...(usage.unpriced_requests > 0 ? [`含 ${usage.unpriced_requests} 次未定价请求`] : []),
    ...models.map(m => {
      const pool = usageScope === 'cycle' && m.cycle_status
        ? ` · ${POOL_LABELS[m.cycle_pool] || '归属未知'}：${m.cycle_status === 'fallback' ? '近 7 天估算' : cycleRangeNote(m).replace(/^本周期：/, '')}` : ''
      return `${shortModelName(m.model)}: ${m.requests}次 · ${compactTok(m.total_tokens)} · ${fmtUsd(m.cost_usd)}${pool}`
    })
  ].join('\n') : ''

  const driftedSystem = !!account.system && !!account.system_drifted
  const borderStyle = staged && (!isDefault || driftedSystem)
    ? {borderColor: 'var(--ui-accent)', background: 'var(--ui-bg-quaternary)'}
    : driftedSystem
      ? {borderColor: agyTint(AGY_WARN, 58), background: agyTint(AGY_WARN, 8)}
      : isDefault
        ? {borderColor: agyTint(AGY_OK, 52), background: agyTint(AGY_OK, 6)}
        : {borderColor: 'var(--ui-stroke-secondary)'}

  return jsxs('div', {
    role: 'radio', 'aria-checked': staged || isDefault, 'data-agy-account-row': '', 'data-agy-account-id': account.id,
    tabIndex: tabbable ? 0 : -1, 'aria-disabled': disabled || undefined,
    onClick: () => { if (!disabled) onStage() },
    onKeyDown: e => { if (!disabled && (e.key === 'Enter' || e.key === ' ')) { e.preventDefault(); onStage() } },
    'aria-label': `${account.email || account.label || '未命名账号'}${tierMeta ? `，${tierMeta.label}` : ''}，${statusText}，${when}，${quotaText(groups)}${short}${needsVerification ? '，待验证' : ''}${inCooldown ? `，冷却中 ${cooldownMins}m` : ''}${isBound ? '，本会话' : ''}${isDefault ? '，当前默认' : ''}`,
    style: {
      ...borderStyle,
      padding: '7px 9px',
      borderRadius: '5px',
      cursor: disabled ? 'default' : 'pointer'
    },
    className: 'w-full border text-left hover:bg-(--chrome-action-hover)',
    children: [
      jsxs('div', {className: 'flex items-center gap-1.5', children: [
        jsx(StatusDot, {tone}, 'dot'),
        jsx('span', {
          'data-agy-account-email': '',
          title: `${account.email || account.system_actual_email || account.label || '未命名账号'}（${account.system ? '本机系统登录' : '独立目录 + macOS 沙箱隔离'}）`,
          className: 'min-w-0 flex-1 truncate font-medium text-(--ui-text-primary)',
          children: account.email || account.system_actual_email || account.label || '未命名账号'
        }, 'email'),
        jsx('button', {
          type: 'button',
          'data-agy-tier-btn': account.tier || 'none',
          title: tierMeta
            ? `会员标识：${tierMeta.label}（点击切换：Ultra → Pro → Free → 清除）`
            : '点击标注会员等级（Ultra / Pro / Free）',
          onClick: e => { e.stopPropagation(); onCycleTier() },
          style: tierMeta
            ? {
                fontSize: '9.5px', lineHeight: '14px', fontWeight: 600,
                padding: '0 5px', borderRadius: '3px', flexShrink: 0, cursor: 'pointer',
                color: tierMeta.color, background: tierMeta.bg, border: `1px solid ${tierMeta.border}`
              }
            : {
                fontSize: '9.5px', lineHeight: '14px', fontWeight: 400,
                padding: '0 4px', borderRadius: '3px', flexShrink: 0, cursor: 'pointer',
                color: 'var(--ui-text-quaternary)', background: 'transparent',
                border: '1px dashed var(--ui-stroke-secondary)'
              },
          children: tierMeta ? tierMeta.label : '+等级'
        }, 'tier'),
        account.system && jsx('span', {
          'data-agy-system-badge': driftedSystem ? 'drifted' : 'shared',
          title: '与 Antigravity 桌面端共享 macOS 钥匙串：桌面端切号会覆盖此槽位。建议用「+ 添加」以独立沙箱登录并开启底部「隔离桌面」。',
          style: {
            fontSize: '9px', lineHeight: '14px', fontWeight: 500,
            padding: '0 4px', borderRadius: '3px', flexShrink: 0,
            color: driftedSystem ? AGY_WARN : 'var(--ui-text-tertiary)',
            background: driftedSystem ? agyTint(AGY_WARN, 16) : 'var(--ui-bg-quaternary)',
            border: `1px solid ${driftedSystem ? agyTint(AGY_WARN, 42) : 'var(--ui-stroke-secondary)'}`
          },
          children: '桌面共享'
        }, 'sys-tag'),
        isBound && jsx(Badge, {variant: 'success', size: 'xs', children: '本会话'}, 'bound'),
        isDefault && (driftedSystem
          ? jsx('span', {
              'data-agy-drift-badge': '',
              title: `原默认 ${account.system_pinned_email || '原账号'} 已被桌面端切为 ${account.email || account.system_actual_email || '新账号'}，已拦截自动沿用`,
              style: {
                fontSize: '9.5px', lineHeight: '14px', fontWeight: 600,
                padding: '0 5px', borderRadius: '3px', flexShrink: 0,
                color: AGY_WARN, background: agyTint(AGY_WARN, 18),
                border: `1px solid ${agyTint(AGY_WARN, 48)}`
              },
              children: '⚠ 桌面已切号'
            }, 'default-drift')
          : jsx('span', {
              style: {
                fontSize: '9.5px', lineHeight: '14px', fontWeight: 600,
                padding: '0 5px', borderRadius: '3px', flexShrink: 0,
                color: AGY_OK, background: agyTint(AGY_OK, 16),
                border: `1px solid ${agyTint(AGY_OK, 42)}`
              },
              children: '✓ 默认'
            }, 'default')),
        isRecommended && !isDefault && jsx(Badge, {variant: 'success', size: 'xs', children: '余量最高'}, 'rec'),
        needsVerification && jsx('span', {
          'data-agy-health-badge': 'needs_verification',
          title: '该账号需要人工验证（VALIDATION_REQUIRED），完成验证后点击「复检」恢复调度',
          style: {
            fontSize: '9.5px', lineHeight: '14px', fontWeight: 600,
            padding: '0 5px', borderRadius: '3px', flexShrink: 0,
            color: AGY_BAD, background: agyTint(AGY_BAD, 16),
            border: `1px solid ${agyTint(AGY_BAD, 45)}`
          },
          children: '待验证'
        }, 'health-ver'),
        inCooldown && jsx('span', {
          'data-agy-health-badge': 'cooldown',
          title: health?.cooldown_reason ? `冷却中（${health.cooldown_reason}）` : '账号冷却中，暂不参与自动切换',
          style: {
            fontSize: '9.5px', lineHeight: '14px', fontWeight: 600,
            padding: '0 5px', borderRadius: '3px', flexShrink: 0,
            color: AGY_WARN, background: agyTint(AGY_WARN, 16),
            border: `1px solid ${agyTint(AGY_WARN, 45)}`
          },
          children: `冷却中 ${cooldownMins}m`
        }, 'health-cd'),
        (needsVerification || inCooldown) && typeof onRecheck === 'function' && jsx('button', {
          type: 'button',
          'data-agy-recheck-btn': account.id,
          disabled: !!rechecking,
          title: '执行零轮次 /usage 探活，验证通过后自动恢复可用状态',
          onClick: e => { e.stopPropagation(); onRecheck(account) },
          style: {
            fontSize: '9.5px', lineHeight: '14px', fontWeight: 600,
            padding: '0 5px', borderRadius: '3px', flexShrink: 0,
            cursor: rechecking ? 'wait' : 'pointer',
            color: 'var(--ui-text-primary)',
            background: 'var(--ui-bg-quaternary)',
            border: '1px solid var(--ui-stroke-secondary)'
          },
          children: rechecking ? '复检中…' : '复检'
        }, 'recheck'),
        staged && (!isDefault || driftedSystem) && jsx('span', {
          style: {
            fontSize: '9.5px', lineHeight: '14px', fontWeight: 600,
            padding: '0 5px', borderRadius: '3px', flexShrink: 0,
            color: AGY_WARN, background: agyTint(AGY_WARN, 15),
            border: `1px solid ${agyTint(AGY_WARN, 40)}`
          },
          children: driftedSystem ? '待确认' : '待切换'
        }, 'staged')
      ]}, 'head'),

      driftedSystem && jsxs('div', {
        'data-agy-system-drift-warning': '',
        style: {
          marginTop: '5px', padding: '4px 6px', borderRadius: '4px',
          fontSize: '10px', lineHeight: '1.4',
          color: AGY_WARN, background: agyTint(AGY_WARN, 12),
          border: `1px solid ${agyTint(AGY_WARN, 35)}`
        },
        children: [
          `原 ${account.system_pinned_email || '原账号'} 已被本机/桌面端切为 ${account.email || account.system_actual_email || '新账号'}，已拦截自动沿用；请用「+ 添加」沙箱登录，或点此行确认改用。`
        ]
      }, 'drift-warn'),

      primaryWindows.length > 0
        ? jsxs('div', {className: 'mt-1 flex flex-col gap-1', style: {fontVariantNumeric: 'tabular-nums'}, children: [
            jsx('div', {className: 'grid grid-cols-2 gap-2', children:
              primaryWindows.map(w => {
                const pct = w.disabled !== true && typeof w.remaining === 'number' && Number.isFinite(w.remaining)
                  ? Math.max(0, Math.min(100, w.remaining * 100)) : 0
                const cd = w.disabled === true ? '' : fmtReset(w.reset_at)
                return jsxs('div', {
                  className: 'flex flex-col gap-0.5',
                  title: cd ? `${groupLabel(primaryGroup.name)} ${windowLabel(w.window)} 剩余 ${percent(w)}（${cd}重置）` : `${groupLabel(primaryGroup.name)} ${windowLabel(w.window)} 剩余 ${percent(w)}`,
                  children: [
                    jsxs('div', {className: 'flex items-baseline justify-between gap-1 text-[0.6875rem]', children: [
                      jsx('span', {className: 'text-(--ui-text-secondary)', children: `${windowLabel(w.window)} ${percent(w)}`}, 'val'),
                      cd && jsx('span', {className: 'truncate text-[0.5625rem] text-(--ui-text-quaternary)', children: cd}, 'cd')
                    ]}, 'top'),
                    jsx('div', {
                      style: {height: '3px', borderRadius: '999px', overflow: 'hidden', background: 'var(--ui-stroke-tertiary)'},
                      children: jsx('div', {
                        style: {
                          height: '100%',
                          width: `${pct > 0 ? Math.max(3, pct) : 0}%`,
                          background: quotaBarColor(w.remaining)
                        }
                      })
                    }, 'bar')
                  ]
                }, w.window)
              })
            }, 'primary-wins'),
            jsxs('div', {
              className: 'flex items-center justify-between gap-2 text-[0.625rem] text-(--ui-text-quaternary)',
              children: [
                jsx('div', {
                  className: 'min-w-0 truncate',
                  children: otherGroups.length > 0
                    ? otherGroups.map(g => {
                        const items = sortWindows(g)
                        const summary = items.length ? items.map(w => `${windowLabel(w.window)} ${percent(w)}`).join(' · ') : '额度未知'
                        return `${groupLabel(g.name)} ${summary}`
                      }).join(' | ')
                    : statusText
                }, 'other-groups'),
                jsx('span', {
                  className: 'shrink-0',
                  title: checked ? `${statusText} · ${fmtDateTime.format(checked)}` : statusText,
                  children: `${statusText} · ${when}${short}`
                }, 'when')
              ]
            }, 'meta-line')
          ]}, 'quota-bars')
        : jsxs('div', {className: 'mt-1 flex items-center justify-between text-[0.6875rem] text-(--ui-text-tertiary)', children: [
            jsx('span', {children: account.status === 'pending' ? '额度读取中…' : '额度未知'}, 'q-na'),
            jsx('span', {className: 'text-[0.625rem] text-(--ui-text-quaternary)', children: `${statusText} · ${when}`}, 'q-when')
          ]}, 'quota-empty'),

      usageMissingCycle && jsxs('div', {
        'data-agy-account-usage': 'stale-backend',
        title: '当前后端进程尚未加载本周期接口，请重启 Hermes 后端后刷新',
        style: {marginTop: '4px', fontSize: '10px', color: AGY_WARN},
        className: 'flex items-center justify-between',
        children: [
          jsx('span', {children: '本周期需重启后端生效'}, 'sc-l'),
          jsx('span', {children: '—'}, 'sc-r')
        ]
      }, 'usage-stale-cycle'),
      usage && (hasUsageActivity
        ? jsxs('div', {
            'data-agy-account-usage': '',
            title: usageDetailTitle,
            style: {
              marginTop: '5px', padding: '4px 7px', borderRadius: '4px',
              fontVariantNumeric: 'tabular-nums',
              background: 'var(--ui-bg-quaternary)',
              border: '1px solid var(--ui-stroke-tertiary)'
            },
            children: [
              jsxs('div', {className: 'flex items-baseline justify-between gap-2 text-[0.6875rem]', children: [
                jsxs('span', {className: 'text-(--ui-text-primary)', children: [
                  jsx('span', {className: 'font-medium', children: `${usage.requests} 次`}, 'req'),
                  jsx('span', {className: 'mx-1 text-(--ui-text-quaternary)', children: '·'}, 'd1'),
                  jsx('span', {className: 'font-medium', children: compactTok(usage.total_tokens)}, 'tok')
                ]}, 'left'),
                jsxs('span', {className: 'shrink-0 font-medium text-(--ui-text-primary)', children: [
                  jsx('span', {children: fmtUsageCost(usage)}, 'usd'),
                  cny && jsx('span', {className: 'ml-1 text-[0.5625rem] font-normal text-(--ui-text-quaternary)', children: cny}, 'cny')
                ]}, 'cost')
              ]}, 'main'),
              (typeof usage.cache_hit_pct === 'number' || models.length > 0 || (usageScope === 'cycle' && (usage.cycle_status === 'fallback' || usage.cycle_approximate))) && jsxs('div', {
                style: {display: 'flex', alignItems: 'center', justifyContent: 'space-between', gap: '8px', minWidth: 0},
                className: 'mt-0.5 text-[0.5625rem] text-(--ui-text-quaternary)',
                children: [
                  (typeof usage.cache_hit_pct === 'number' || (usageScope === 'cycle' && (usage.cycle_status === 'fallback' || usage.cycle_approximate))) && jsx('span', {
                    style: {flexShrink: 0, whiteSpace: 'nowrap'},
                    children: [
                      typeof usage.cache_hit_pct === 'number' ? `缓存 ${usage.cache_hit_pct}%${usage.cache_saved_usd > 0 ? ` · 省 ${fmtUsd(usage.cache_saved_usd)}` : ''}` : '',
                      usageScope === 'cycle' && (usage.cycle_status === 'fallback' ? '近 7 天估算' : usage.cycle_approximate ? '部分估算' : '')
                    ].filter(Boolean).join(' · ')
                  }, 'cache'),
                  models.length > 0 && jsx('span', {
                    style: {minWidth: 0, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap', textAlign: 'right'},
                    children: `${models.slice(0, 2).map(m => compactModelName(m.model)).join(' / ')}${models.length > 2 ? ` +${models.length - 2}` : ''}`
                  }, 'models')
                ]
              }, 'sub')
            ]
          }, 'usage')
        : jsxs('div', {
            'data-agy-account-usage': 'empty',
            title: usageDetailTitle,
            style: {marginTop: '4px', fontSize: '10px', color: 'var(--ui-text-quaternary)', fontVariantNumeric: 'tabular-nums'},
            className: 'flex items-center justify-between',
            children: [
              jsx('span', {
                children: usageScope === 'cycle'
                  ? (usage.cycle_status === 'unstarted' ? '本周期未开始 · 0 次' : '本周期 0 次 · 0 tok')
                  : 'Hermes 0 次 · 0 tok'
              }, 'zero-l'),
              jsx('span', {children: '$0'}, 'zero-r')
            ]
          }, 'usage-zero'))
    ]
  })
}

function LoginPanel({attempt, busy, cancelPending, onCancel, onRefresh, onDismiss}) {
  const done = DONE.has(attempt.status)
  const failed = FAILED.has(attempt.status)
  const cancelled = attempt.status === 'cancelled'
  const cancelling = attempt.status === 'verifying' && attempt.detail === 'cancelling'
  const title = done
    ? '登录完成'
    : failed
      ? (attempt.status === 'expired' ? '登录已过期' : cancelled ? '登录已取消' : '登录未完成')
      : cancelling
        ? '正在取消登录…'
        : attempt.status === 'verifying'
          ? '正在验证登录…'
          : '等待在终端完成 Google 登录'
  const detailNote = attempt.message || ((done || (failed && !cancelled) || cancelling) && loginDetailText(attempt.detail))
  return jsxs('div', {'data-agy-login-status': attempt.status, className: 'mb-2 rounded-[3px] border border-(--ui-stroke-secondary) px-2 py-1.5', children: [
    jsx('div', {className: 'font-medium text-(--ui-text-primary)', children: title}, 'title'),
    detailNote && jsx('div', {className: `mt-1 text-[0.6875rem] ${failed ? 'text-destructive' : 'text-(--ui-text-secondary)'}`, children: detailNote}, 'attempt-error'),
    jsxs('div', {className: 'mt-1.5 flex gap-1.5', children: [
      !done && !failed && jsx(Button, {variant: 'ghost', size: 'xs', type: 'button', 'data-agy-cancel-login': '', disabled: !busy || !attempt.id || cancelPending, onClick: onCancel, children: cancelPending ? '取消中…' : '取消登录'}, 'cancel'),
      jsx(Button, {variant: 'text', size: 'xs', type: 'button', onClick: onRefresh, children: '刷新账号'}, 'refresh'),
      (done || failed) && jsx(Button, {variant: 'text', size: 'xs', type: 'button', onClick: onDismiss, children: '收起'}, 'dismiss')
    ]}, 'actions'),
    !attempt.id && !done && !failed && jsx('div', {className: 'mt-1 text-[0.625rem] text-ds-warning', children: '后端未返回登录尝试 id，无法自动轮询；在终端完成后点刷新账号。'}, 'no-attempt')
  ]})
}

export default { id: 'agy-acp-spike', name: 'Antigravity ACP', register(ctx) {
  if (typeof ctx.onEvent === 'function') {
    ctx.onEvent('session.info', event => {
      const provider = event?.payload?.provider
      if (typeof provider !== 'string' || !provider) return
      const state = host?.state
      const owner = state?.focusedSessionOwner?.get?.()
      if (!owner || !event?.session_id || event.session_id !== state?.focusedSessionId?.get?.() ||
          owner.connectionId !== state?.connectionId?.get?.() || owner.profile !== state?.profile?.get?.() ||
          (event.profile && event.profile !== owner.profile) ||
          (event.connectionId && event.connectionId !== owner.connectionId)) return
      const model = typeof event.payload.model === 'string' ? event.payload.model : null
      $sessionModelInfo.set({...owner, runtimeId: event.session_id, provider, model})
    })
  }
  const notifyHost = payload => {
    try {
      if (typeof host?.notify === 'function') host.notify(payload)
    } catch {}
  }
  if (PALETTE_AREA) {
    ctx.register({
      id: 'palette-switch-handoff',
      area: PALETTE_AREA,
      data: {
        id: 'agy-acp-spike.switch-handoff',
        label: 'AGY: 切换账号并热接力',
        keywords: ['agy', 'account', 'switch', 'handoff', '切换', '账号', '热接力'],
        run: () => {
          if (typeof activeChipOpener === 'function') {
            activeChipOpener()
            return
          }
          const chipEl = typeof document !== 'undefined' ? document.querySelector?.('[data-agy-quota-chip]') : null
          if (chipEl && typeof chipEl.click === 'function') {
            chipEl.click()
            return
          }
          notifyHost({kind: 'info', title: 'AGY 账号切换', message: '请打开右下角 AGY 状态栏面板选择目标账号并热接力。'})
        }
      }
    })
    ctx.register({
      id: 'palette-recheck-verification',
      area: PALETTE_AREA,
      data: {
        id: 'agy-acp-spike.recheck-verification',
        label: 'AGY: 复检待验证账号',
        keywords: ['agy', 'recheck', 'verify', 'validation', '复检', '待验证'],
        run: async () => {
          try {
            const rosterRes = await ctx.rest('/accounts?cached=1', {timeoutMs: 15_000})
            const list = Array.isArray(rosterRes?.accounts) ? rosterRes.accounts : []
            const pending = list.filter(a => !!a?.health?.needs_verification)
            const targets = pending.length
              ? pending
              : list.filter(a => a.active || (rosterRes?.active_id && a.id === rosterRes.active_id)).slice(0, 1)
            if (!targets.length && rosterRes?.active_id) {
              targets.push({id: rosterRes.active_id, label: rosterRes.active_id})
            }
            if (!targets.length) {
              notifyHost({kind: 'info', title: 'AGY 账号复检', message: '当前没有可复检的账号。'})
              return
            }
            const results = []
            for (const item of targets) {
              const r = await ctx.rest('/accounts/recheck', {
                method: 'POST', timeoutMs: 25_000, body: {account_id: item.id}
              })
              const name = item.email || item.label || item.id
              results.push({name, verified: !!r?.verified, reason: r?.reason})
            }
            const okCount = results.filter(r => r.verified).length
            const failList = results.filter(r => !r.verified)
            const summary = results.map(r => `${r.name}: ${r.verified ? '通过' : (r.reason || '未通过')}`).join('；')
            notifyHost({
              kind: failList.length === 0 ? 'success' : (okCount > 0 ? 'warning' : 'error'),
              title: `AGY 账号复检完成（${okCount}/${results.length} 通过）`,
              message: summary
            })
          } catch (error) {
            notifyHost({kind: 'error', title: 'AGY 账号复检失败', message: errorText(error)})
          }
        }
      }
    })
    ctx.register({
      id: 'palette-relay-summary',
      area: PALETTE_AREA,
      data: {
        id: 'agy-acp-spike.relay-summary',
        label: 'AGY: 查看中继缓存命中与熔断',
        keywords: ['agy', 'relay', 'cache', 'breaker', '中继', '缓存', '熔断'],
        run: async () => {
          try {
            const res = await ctx.rest('/relay/summary', {timeoutMs: 10_000})
            if (!res?.relay_online) {
              notifyHost({kind: 'info', title: 'AGY 本地中继', message: '当前未检测到本地中继在线。'})
              return
            }
            const ratio = res.latest_cache_hit_ratio
            const hitText = typeof ratio === 'number' && Number.isFinite(ratio)
              ? `${Math.round(Math.max(0, Math.min(1, ratio)) * 100)}%`
              : '暂无样本'
            const c429 = Number(res.recent_429_count || 0)
            const c403 = Number(res.recent_403_count || 0)
            const breakers = Number(res.recent_breaker_count || 0)
            notifyHost({
              kind: breakers > 0 ? 'warning' : 'info',
              title: 'AGY 本地中继缓存与熔断',
              message: `缓存命中 ${hitText} · 429:${c429} / 403:${c403} · 熔断 ${breakers}（样本 ${Number(res.events_cached || 0)}）`
            })
          } catch (error) {
            notifyHost({kind: 'error', title: 'AGY 本地中继状态读取失败', message: errorText(error)})
          }
        }
      }
    })
  }
  ctx.register({
    id: 'plan-quota',
    area: STATUSBAR_AREAS?.right || 'statusBar.right',
    order: 125,
    title: 'Antigravity 账号与额度',
    render: () => (host?.state?.focusedStoredSessionId && host?.state?.busy ? jsx(FocusedChip, {ctx}) : null)
  })
} }
