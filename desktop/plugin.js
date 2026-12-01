import React from 'react'
import { jsx, jsxs } from 'react/jsx-runtime'
import {
  atom, Badge, Button, host, Popover, PopoverContent, PopoverTrigger,
  profileColor, relativeTime, Separator, StatusDot, STATUSBAR_AREAS,
  Tip, useMutation, useQuery, useQueryClient, useValue, fmtDateTime
} from '@hermes/plugin-sdk'

const FIVE_MIN = 300_000
const LOGIN_POLL_MS = 2_000
// The login attempt survives a close so reopening the popover resumes the SAME
// attempt instead of starting a second one. Keyed by (connection, profile).
const attempts = new Map()

// Stock does not expose focusedProvider. Track the latest owner-qualified
// session.info projection; never infer a provider from the model's name.
const $sessionModelInfo = atom(null)

const DONE = new Set(['verified', 'completed', 'succeeded', 'success', 'ok', 'done', 'authorized', 'connected'])
const FAILED = new Set(['failed', 'error', 'denied', 'expired', 'cancelled', 'canceled', 'timeout'])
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
  const raw = res?.id ?? res?.attempt_id
  return typeof raw === 'string' && raw ? raw : null
}
// The backend prints the URL of a HOSTED callback; the gated code is typed into
// the operator's terminal. Only an https Google host may ever be opened.
const GOOGLE_HOSTS = new Set(['google.com', 'accounts.google.com', 'myaccount.google.com', 'oauth2.googleapis.com'])
const isGoogleUrl = raw => {
  try {
    const url = new URL(String(raw))
    return url.protocol === 'https:' && (GOOGLE_HOSTS.has(url.hostname) || url.hostname.endsWith('.google.com'))
  } catch { return false }
}
const windowLabel = w => ({ '5h': '5h', daily: '日', '24h': '24h', weekly: '周' })[w] || w
const groupLabel = name => name === 'Gemini Models' ? 'Gemini' : name === 'Claude and GPT models' ? 'Claude/GPT' : name
// A real 0.4% must not read as "0%": only a true zero says zero.
const percent = w => {
  if (typeof w.remaining !== 'number' || !Number.isFinite(w.remaining)) return '—'
  if (w.remaining <= 0) return '0%'
  const rounded = Math.round(100 * w.remaining)
  return rounded < 1 ? '<1%' : `${rounded}%`
}
const windowsOf = g => (Array.isArray(g?.windows) ? g.windows : Array.isArray(g?.quotas) ? g.quotas : [])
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
  return !!groups?.length && groups.every(g => windowsOf(g).length > 0 && windowsOf(g).every(w => w?.remaining === 0))
}
const pickGroup = (groups, name) => Array.isArray(groups) ? groups.find(g => g.name === name) || groups[0] : undefined
const quotaLine = (groups, name) => {
  const group = pickGroup(groups, name)
  const items = group ? sortWindows(group) : []
  if (!items.length) return '额度未知'
  return items.map(w => `${windowLabel(w.window)} ${percent(w)}`).join(' · ')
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

const TIER_ORDER = ['', 'ultra', 'pro', 'free']
const nextTierOf = t => TIER_ORDER[(TIER_ORDER.indexOf(String(t || '').toLowerCase()) + 1) % TIER_ORDER.length]
const TIER_META = {
  ultra: {
    label: 'Ultra',
    color: '#d8b4fe',
    bg: 'rgba(168, 85, 247, 0.16)',
    border: 'rgba(192, 132, 252, 0.44)'
  },
  pro: {
    label: 'Pro',
    color: '#93c5fd',
    bg: 'rgba(59, 130, 246, 0.16)',
    border: 'rgba(96, 165, 250, 0.44)'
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
const pollState = new WeakMap()

const pendingBackoffInterval = (query, isPendingData, normalInterval = FIVE_MIN) => {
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

const rosterQueryOptions = (ctx, connection, profile, enabled = true) => ({
  queryKey: ['agy-acp-spike', 'accounts', connection, profile],
  queryFn: () => ctx.rest('/accounts', {timeoutMs: 25_000}),
  enabled,
  staleTime: FIVE_MIN,
  gcTime: FIVE_MIN,
  refetchInterval: q => {
    const list = q.state.data?.accounts
    const pending = Array.isArray(list) && list.some(a => a.status === 'pending' || a.status === 'stale')
    return pendingBackoffInterval(q, pending, FIVE_MIN)
  },
  refetchIntervalInBackground: false,
  retry: false,
  refetchOnWindowFocus: true
})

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
  const color = phase === 'hot' ? '#34d399' : phase === 'warm' ? '#fbbf24' : 'var(--ui-text-quaternary)'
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
            boxShadow: phase === 'hot' ? '0 0 4px rgba(52, 211, 153, 0.7)' : undefined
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

const fmtReset = resetAt => {
  const at = resetAt ? Date.parse(resetAt) : NaN
  if (!Number.isFinite(at)) return ''
  const diffMs = at - Date.now()
  if (diffMs <= 60_000) return ''
  const mins = Math.round(diffMs / 60_000)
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
  if (remaining <= 0.15) return '#ef4444'
  if (remaining <= 0.4) return '#f59e0b'
  return '#10b981'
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
  ['all', '累计'],
  ['week', '7天'],
  ['today', '今日']
]

const minRemainingOf = groups => {
  let best = null
  for (const g of Array.isArray(groups) ? groups : []) {
    for (const w of windowsOf(g)) {
      if (typeof w?.remaining === 'number' && Number.isFinite(w.remaining)) {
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
  ['agy-acp-spike', 'runtime-model', connection, profile, runtimeId, sessionId, runtimeId ? null : draftModel]

function readCachedModelOptions(queryClient, profile, runtimeId, connection, sessionId = null) {
  if (!runtimeId && sessionId) return null
  const profileKey = String(profile || '').trim() || 'default'
  const connKey = String(connection || '').trim()
  const scope = runtimeId || 'global'
  const keys = []
  if (connKey) keys.push(['model-options', profileKey, scope, 'owner', connKey])
  keys.push(['model-options', profileKey, scope])
  if (!runtimeId && profileKey === 'default' && (!connKey || connKey === 'local')) {
    keys.push(['model-options', 'global'])
  }
  for (const key of keys) {
    const data = queryClient.getQueryData(key)
    if (data && typeof data === 'object' && (data.provider || Array.isArray(data.providers))) {
      const updatedAt = Number(queryClient.getQueryState?.(key)?.dataUpdatedAt) || 0
      return {data, updatedAt}
    }
  }
  return null
}

function inferProviderFromCatalog(catalog, model) {
  const slug = String(model || '').trim()
  if (!slug || !Array.isArray(catalog?.providers)) return null
  const matches = []
  for (const p of catalog.providers) {
    if (!p || !Array.isArray(p.models)) continue
    if (p.models.includes(slug)) {
      const id = String(p.slug || p.name || '').trim()
      if (id) matches.push(id)
    }
  }
  return matches.length === 1 ? matches[0] : null
}

function useAgyScope() {
  const queryClient = useQueryClient()
  const owner = useValue(host.state?.focusedSessionOwner || NULL_ATOM)
  const connection = useValue(host.state?.connectionId || NULL_ATOM)
  const profile = useValue(host.state?.profile || DEFAULT_PROFILE_ATOM)
  const gateway = useValue(host.state?.gateway || IDLE_GATEWAY_ATOM)
  const sessionId = useValue(host.state?.focusedStoredSessionId || NULL_ATOM)
  const runtimeId = useValue(host.state?.focusedSessionId || host.state?.activeSessionId || NULL_ATOM)
  const hostModel = useValue(host.state?.model || EMPTY_STR_ATOM)
  const directProvider = useValue(host.state?.focusedProvider || NULL_ATOM)
  const lastInfo = useValue($sessionModelInfo)
  const [, bumpCacheRev] = React.useState(0)

  // Mirror host Desktop's `model-options` TanStack Query cache so picking an ACP
  // model in a fresh new-chat draft (which updates the cache without mutating
  // config.yaml) lights up the AGY status chip immediately before sending.
  React.useEffect(() => {
    const cache = queryClient.getQueryCache?.()
    if (!cache || typeof cache.subscribe !== 'function') return
    return cache.subscribe(event => {
      const key = event?.query?.queryKey
      if (Array.isArray(key) && key[0] === 'model-options') {
        bumpCacheRev(v => (v + 1) & 0x7fffffff)
      }
    })
  }, [queryClient])

  const owned = gateway === 'open' && !!connection && owner?.connectionId === connection && owner.profile === profile
  const info = !!runtimeId && lastInfo?.runtimeId === runtimeId && lastInfo?.connectionId === connection && lastInfo?.profile === profile
    ? lastInfo : null
  const cachedEntry = readCachedModelOptions(queryClient, profile, runtimeId, connection, sessionId)
  const cachedOptions = cachedEntry?.data || null
  const cachedUpdatedAt = Number(cachedEntry?.updatedAt) || 0
  const cachedProvider = typeof cachedOptions?.provider === 'string' && cachedOptions.provider ? cachedOptions.provider : null
  const options = useQuery({
    queryKey: runtimeModelKey(connection, profile, runtimeId, sessionId, hostModel),
    queryFn: async () => {
      const result = await host.request('model.options', {
        explicit_only: true, ...(runtimeId ? {session_id: runtimeId} : {}), profile
      })
      return {
        provider: result?.provider ?? null,
        providers: Array.isArray(result?.providers) ? result.providers : []
      }
    },
    enabled: owned && !directProvider && !cachedProvider && !info?.provider && (!!runtimeId || !sessionId) && typeof host.request === 'function',
    staleTime: 60_000, retry: false, refetchOnWindowFocus: false
  })
  const inferred = !runtimeId && !sessionId ? inferProviderFromCatalog(cachedOptions || options.data, hostModel) : null
  const preferInfo = !!info?.provider && (!cachedProvider || (cachedUpdatedAt > 0 && (info.updatedAt || 0) > cachedUpdatedAt))
  const sessionProvider = preferInfo ? info.provider : (cachedProvider || info?.provider)
  const provider = runtimeId
    ? (directProvider || sessionProvider || options.data?.provider)
    : (directProvider || cachedProvider || inferred || options.data?.provider)
  return {active: owned && provider === 'agy-acp', connection, profile, sessionId, runtimeId}
}

function FocusedChip({ctx}) {
  const { active, connection, profile, sessionId, runtimeId } = useAgyScope()
  if (!active) return null
  return jsx(Chip, {ctx, connection, profile, sessionId, runtimeId}, scopeKey(connection, profile))
}

function Chip({ctx, connection, profile, sessionId, runtimeId}) {
  const queryClient = useQueryClient()
  const contentRef = React.useRef(null)
  const triggerRef = React.useRef(null)
  const [open, setOpen] = React.useState(false)
  const [notice, setNotice] = React.useState(null)
  const [conflictLock, setConflictLock] = React.useState(null)
  const [selected, select] = React.useState(() => ctx.storage.get('quotaGroup', 'Gemini Models'))
  const [usageScope, setUsageScope] = React.useState(() => ctx.storage.get('usageScope', 'all'))
  const titleId = React.useId()
  const query = useQuery({
    queryKey: ['agy-acp-spike', 'plan-quota', connection, profile],
    queryFn: () => ctx.rest('/quota', {timeoutMs: 20_000}),
    staleTime: FIVE_MIN,
    refetchInterval: q => {
      const st = q.state.data?.status
      return pendingBackoffInterval(q, st === 'pending' || st === 'stale', FIVE_MIN)
    },
    refetchIntervalInBackground: false,
    retry: false, refetchOnWindowFocus: true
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
  const effectiveGroups = displayGroups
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
  const effectiveAccount = bound
    ? (boundRow || {id: boundId, email: null, label: boundLabel, tier: '', system: boundId === 'system'})
    : (query.data?.account || {id: query.data?.active_id, email: null, label: query.data?.label, tier: query.data?.tier || '', system: !!query.data?.system})
  const effectiveTier = tierMetaOf(effectiveAccount?.tier || (!bound ? query.data?.tier : ''))
  const effectiveEmail = effectiveAccount?.email || effectiveAccount?.system_actual_email || (!bound ? query.data?.system_actual_email : null)
  const effectiveShort = shortAccountTag(effectiveEmail, effectiveAccount?.label)
  const multiCount = Math.max(
    Number(query.data?.account_count) || 0,
    Array.isArray(roster.data?.accounts) ? roster.data.accounts.length : 0
  )
  const showChipAccount = multiCount > 1 || !!effectiveTier || (bound && !sameAsActive)
  let quotaTail
  let shortage = ''
  if (bound && binding.data?.missing) {
    quotaTail = MISSING_LABEL
  } else if (bound) {
    quotaTail = boundGroups.length ? quotaLine(boundGroups, selected) : quotaReadFailed ? '额度读取失败' : boundPending ? '读取中…' : '额度未知'
    if (boundGroups.length && exhausted(boundGroups)) shortage = ' · 额度不足'
  } else if (binding.isPending && !!sessionId && !defaultGroups.length && !query.isError) {
    quotaTail = '读取中…'
  } else {
    quotaTail = defaultGroups.length ? quotaLine(defaultGroups, selected) : quotaReadFailed ? '额度读取失败' : defaultPending ? '读取中…' : '额度未知'
    if (defaultGroups.length && exhausted(defaultGroups)) shortage = ' · 额度不足'
  }
  const text = `AGY ${quotaTail}`
  const stale = (query.isError || (bound && roster.isError) || activeStatus === 'stale') && !quotaReadFailed && (bound ? boundGroups.length : defaultGroups.length) ? ' · 上次' : ''
  const boundChecked = stamp(boundRow?.checked_at)
  const tipGroups = displayGroups
  const tipUsage = (bound ? boundRow?.usage : query.data?.usage) || (sameAsActive ? query.data?.usage : null)
  const defaultTierMeta = tierMetaOf(query.data?.tier || query.data?.account?.tier)
  const rawHeat = bound ? binding.data?.cache_heat : null
  const heatFetchedAtMs = binding.dataUpdatedAt || rawHeat?.fetched_at_ms || null
  const hasHeat = Number.isFinite(Number(rawHeat?.last_step_ts_ms)) && Number(rawHeat?.last_step_ts_ms) > 0
  const auditHealth = bound ? binding.data?.audit_health : null
  const showAuditWarn = Boolean(auditHealth?.overheated && Number(auditHealth?.severe_calls) >= 3)
  const boundDisp = boundRow?.email || boundRow?.system_actual_email || boundLabel
  const defaultDisp = query.data?.account?.email || query.data?.system_actual_email || query.data?.label || (query.data?.managed_only ? '未选默认账号' : '读取中')
  const showSeparateDefault = !!sessionId && ((bound && !sameAsActive) || !bound)
  const tipDivider = {borderTop: '1px solid var(--ui-stroke-tertiary)', margin: '5px 0'}
  const tipRow = {display: 'flex', alignItems: 'baseline', justifyContent: 'space-between', gap: '12px', lineHeight: '1.45'}
  const tipMuted = {color: 'var(--ui-text-tertiary)', whiteSpace: 'nowrap', flexShrink: 0}
  const tipVal = {color: 'var(--ui-text-primary)', fontVariantNumeric: 'tabular-nums', whiteSpace: 'nowrap', textAlign: 'right'}
  const checkedAt = bound ? (boundRow?.checked_at || (sameAsActive ? query.data?.checked_at : null)) : query.data?.checked_at
  const checkedStamp = stamp(checkedAt)
  const quotaErr = query.isError ? query.error : (bound && roster.isError ? roster.error : null)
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
        style: {display: 'flex', alignItems: 'center', justifyContent: 'space-between', gap: '8px', fontSize: '10.5px', color: '#f87171', marginTop: '3px'},
        children: [
          jsx('span', {
            style: {minWidth: 0, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap'},
            children: quotaErr ? `AGY 额度读取失败：${errorText(quotaErr)}` : `AGY 额度状态：${statusOf(activeStatus)[0]}`
          }, 'qerr-t'),
          jsx('button', {
            type: 'button',
            'data-agy-quota-retry': '',
            onClick: e => { e.stopPropagation(); query.refetch(); if (bound) roster.refetch() },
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
              const cd = fmtReset(w.reset_at)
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
      (hasHeat || showAuditWarn || (tipUsage?.all && (tipUsage.all.requests > 0 || tipUsage.all.total_tokens > 0))) && jsx('div', {style: tipDivider}, 'd2'),
      hasHeat && jsx(CacheHeatCountdown, {heat: rawHeat, fetchedAtMs: heatFetchedAtMs, mode: 'tip'}, 'r-heat'),
      query.data?.system_drifted && (!bound || boundId === 'system') && jsxs('div', {
        style: {...tipRow, marginTop: '2px'},
        title: '本机共享钥匙串已被 Antigravity 桌面端切号，已拦截静默沿用；请点开账号面板切换或确认',
        children: [
          jsx('span', {style: tipMuted, children: '桌面切号'}, 'dk'),
          jsx('span', {
            style: {...tipVal, color: '#f59e0b'},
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
            style: {...tipVal, color: '#f59e0b'},
            children: `已触发 ${auditHealth.severe_calls}次${auditHealth.severe_chars >= 10000 ? ` (~${(auditHealth.severe_chars / 10000).toFixed(0)}万字)` : ''} · 建议 /compress`
          }, 'av')
        ]
      }, 'r-audit'),
      tipUsage?.all && (tipUsage.all.requests > 0 || tipUsage.all.total_tokens > 0) && (() => {
        const a = tipUsage.all
        const t = tipUsage.today
        const cny = fmtCny(a.cost_cny)
        return jsxs(React.Fragment, {children: [
          jsxs('div', {style: tipRow, children: [
            jsx('span', {style: tipMuted, children: '账号累计'}, 'uk'),
            jsx('span', {style: tipVal, children: `${a.requests}次 · ${compactTok(a.total_tokens)} · ${fmtUsageCost(a)}${cny ? ` (${cny})` : ''}`}, 'uv')
          ]}, 'r-uall'),
          t && t.requests > 0 && jsxs('div', {style: tipRow, children: [
            jsx('span', {style: tipMuted, children: '今日消耗'}, 'tk'),
            jsx('span', {style: tipVal, children: `${t.requests}次 · ${compactTok(t.total_tokens)} · ${fmtUsageCost(t)}`}, 'tv')
          ]}, 'r-utoday'),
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
  const invalidateQuota = () => queryClient.invalidateQueries({queryKey: ['agy-acp-spike', 'plan-quota', connection, profile]})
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
      if (data && typeof data === 'object' && Array.isArray(data.accounts)) {
        queryClient.setQueryData(['agy-acp-spike', 'accounts', vars.connection, vars.profile], data)
      } else {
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
        queryClient.invalidateQueries({queryKey: ['agy-acp-spike', 'accounts', vars.connection, vars.profile]})
      }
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
        ctx, connection, profile, titleId, groups: effectiveGroups, selected: pickGroup(effectiveGroups, selected)?.name,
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
      await Promise.allSettled([roster.refetch(), onChanged()])
    } catch (error) {
      setNotice({kind: 'error', text: `刷新失败：${errorText(error)}`})
    } finally {
      setRefreshPending(false)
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
      if (status === 'cancelled' || status === 'canceled') {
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
      const {next, status} = applyLoginResult({
        rawUrl: typeof res?.authorization_url === 'string' ? res.authorization_url : '',
        instructions: typeof res?.instructions === 'string' ? res.instructions : '',
        url: isGoogleUrl(res?.authorization_url) ? String(res.authorization_url) : null,
        startedAt: Date.now()
      }, res)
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

  const openLoginUrl = () => {
    if (!attempt?.url) return
    // Explicit gesture only — never auto-open, never a non-Google origin.
    if (ctx.os?.openExternal) ctx.os.openExternal(attempt.url)
    else window.open(attempt.url, '_blank', 'noopener')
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
          ? jsx('div', {className: 'flex items-center gap-1', role: 'group', 'aria-label': '模型额度池（联动主视图与状态栏）', children:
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
          className: 'flex items-center gap-0.5 rounded-[4px] p-0.5',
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
              className: 'rounded-[3px] px-1.5 py-0.5 text-[0.625rem]',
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
      managedOnly && activeId === null && !!accounts.length && jsx('div', {'data-agy-unselected-managed': '', className: 'mx-1 mt-1 text-[0.6875rem] text-amber-600 dark:text-amber-300', children: '当前隔离 profile 尚未选择默认账号：请先选中并确认一个账号。'}, 'unselected-managed'),
      activeId && accounts.length && !active && jsx('div', {'data-agy-unmanaged-active': '', className: 'mx-1 mt-1 text-[0.6875rem] text-amber-600 dark:text-amber-300', children: '新聊天的默认账号不在已保存列表（系统登录）：确认切换后才会保存为账号。'}, 'unmanaged'),
      roster.data && roster.data.login_available !== true && roster.data.login_note && !!accounts.length &&
        jsx('div', {className: 'mx-1 mt-1 text-[0.6875rem] text-(--ui-text-tertiary)', children: roster.data.login_note}, 'login-note')
    ]}, 'roster'),

    jsxs('div', {className: 'border-t border-(--ui-stroke-secondary) px-3 py-2', children: [
      showLoginPanel && jsx(LoginPanel, {
        attempt, busy: loginBusy, cancelPending,
        onOpen: openLoginUrl, onCancel: cancelLogin, onRefresh: refreshAll,
        onDismiss: () => { setAttempt(null); setLoginError(null) }
      }, 'login'),
      loginError && jsx('div', {'data-agy-login-error': '', role: 'alert', className: 'mb-1.5 text-[0.6875rem] text-destructive', children: loginError}, 'login-error'),
      message && jsx('div', {'data-agy-account-message': '', role: 'status', 'aria-live': 'polite',
        style: {wordBreak: 'break-word', whiteSpace: 'normal'},
        className: `mb-1.5 text-[0.6875rem] ${notice?.kind === 'error' ? 'text-destructive' : 'text-(--ui-text-secondary)'}`, children: message}, 'message'),
      conflict && jsx('div', {className: 'mb-1 text-[0.625rem] text-amber-600 dark:text-amber-300', children: '版本已更新，确认按钮只在读取到最新列表后可用。'}, 'conflict'),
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
        className: 'mb-1.5 text-[0.625rem] text-amber-600 dark:text-amber-300',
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
                    color: '#34d399', background: 'rgba(16, 185, 129, 0.14)',
                    border: '1px solid rgba(52, 211, 153, 0.4)'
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

function AccountRow({account, selectedGroup, accountCount, usageScope, isDefault, isBound, isRecommended, staged, tabbable, disabled, onStage, onCycleTier}) {
  const [statusText, tone] = statusOf(account.status)
  const groups = Array.isArray(account.groups) ? account.groups : []
  const primaryGroup = pickGroup(groups, selectedGroup)
  const otherGroups = primaryGroup ? groups.filter(g => g.name !== primaryGroup.name) : []
  const primaryWindows = primaryGroup ? sortWindows(primaryGroup) : []
  const short = exhausted(groups) ? ' · 额度不足' : ''
  const stamp = Number(account.checked_at)
  const checked = Number.isFinite(stamp) && stamp > 0 ? stamp * (stamp > 1e12 ? 1 : 1000) : null
  const when = checked ? relativeTime(checked) : '未检查'
  const usage = account.usage?.[usageScope] || account.usage?.all || null
  const hasUsageActivity = !!usage && (usage.requests > 0 || usage.total_tokens > 0)
  const models = Array.isArray(usage?.models)
    ? usage.models
    : (usageScope === 'all' && Array.isArray(account.usage?.models) ? account.usage.models : [])
  const cny = usage ? fmtCny(usage.cost_cny) : ''
  const tierMeta = tierMetaOf(account.tier)
  const usageDetailTitle = usage ? [
    `Hermes ${usage.requests} 次请求 · ${usage.sessions} 个会话`,
    `输入 ${compactTok(usage.input_tokens)} · 缓存读 ${compactTok(usage.cache_read_tokens)} · 输出 ${compactTok(usage.output_tokens)}`,
    `等价 ${fmtUsd(usage.cost_usd)}${cny ? ` (≈${cny})` : ''}${usage.cache_saved_usd > 0 ? ` · 缓存省 ${fmtUsd(usage.cache_saved_usd)}` : ''}`,
    ...(usage.unpriced_requests > 0 ? [`含 ${usage.unpriced_requests} 次未定价请求`] : []),
    ...(models.length ? models.map(m => `${shortModelName(m.model)}: ${m.requests}次 · ${compactTok(m.total_tokens)} · ${fmtUsd(m.cost_usd)}`) : [])
  ].join('\n') : ''

  const driftedSystem = !!account.system && !!account.system_drifted
  const borderStyle = staged && (!isDefault || driftedSystem)
    ? {borderColor: 'var(--ui-accent)', background: 'var(--ui-bg-quaternary)'}
    : driftedSystem
      ? {borderColor: 'rgba(245, 158, 11, 0.58)', background: 'rgba(245, 158, 11, 0.08)'}
      : isDefault
        ? {borderColor: 'rgba(16, 185, 129, 0.52)', background: 'rgba(16, 185, 129, 0.06)'}
        : {borderColor: 'var(--ui-stroke-secondary)'}

  return jsxs('div', {
    role: 'radio', 'aria-checked': staged || isDefault, 'data-agy-account-row': '', 'data-agy-account-id': account.id,
    tabIndex: tabbable ? 0 : -1, 'aria-disabled': disabled || undefined,
    onClick: () => { if (!disabled) onStage() },
    onKeyDown: e => { if (!disabled && (e.key === 'Enter' || e.key === ' ')) { e.preventDefault(); onStage() } },
    'aria-label': `${account.email || account.label || '未命名账号'}${tierMeta ? `，${tierMeta.label}` : ''}，${statusText}，${when}，${quotaText(groups)}${short}${isBound ? '，本会话' : ''}${isDefault ? '，当前默认' : ''}`,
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
            color: driftedSystem ? '#fbbf24' : 'var(--ui-text-tertiary)',
            background: driftedSystem ? 'rgba(245, 158, 11, 0.16)' : 'var(--ui-bg-quaternary)',
            border: `1px solid ${driftedSystem ? 'rgba(251, 191, 36, 0.42)' : 'var(--ui-stroke-secondary)'}`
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
                color: '#fbbf24', background: 'rgba(245, 158, 11, 0.18)',
                border: '1px solid rgba(251, 191, 36, 0.48)'
              },
              children: '⚠ 桌面已切号'
            }, 'default-drift')
          : jsx('span', {
              style: {
                fontSize: '9.5px', lineHeight: '14px', fontWeight: 600,
                padding: '0 5px', borderRadius: '3px', flexShrink: 0,
                color: '#34d399', background: 'rgba(16, 185, 129, 0.16)',
                border: '1px solid rgba(52, 211, 153, 0.42)'
              },
              children: '✓ 默认'
            }, 'default')),
        isRecommended && !isDefault && jsx(Badge, {variant: 'success', size: 'xs', children: '余量最高'}, 'rec'),
        staged && (!isDefault || driftedSystem) && jsx('span', {
          style: {
            fontSize: '9.5px', lineHeight: '14px', fontWeight: 600,
            padding: '0 5px', borderRadius: '3px', flexShrink: 0,
            color: '#fbbf24', background: 'rgba(245, 158, 11, 0.15)',
            border: '1px solid rgba(251, 191, 36, 0.4)'
          },
          children: driftedSystem ? '待确认' : '待切换'
        }, 'staged')
      ]}, 'head'),

      driftedSystem && jsxs('div', {
        'data-agy-system-drift-warning': '',
        style: {
          marginTop: '5px', padding: '4px 6px', borderRadius: '4px',
          fontSize: '10px', lineHeight: '1.4',
          color: '#fbbf24', background: 'rgba(245, 158, 11, 0.12)',
          border: '1px solid rgba(251, 191, 36, 0.35)'
        },
        children: [
          `原 ${account.system_pinned_email || '原账号'} 已被本机/桌面端切为 ${account.email || account.system_actual_email || '新账号'}，已拦截自动沿用；请用「+ 添加」沙箱登录，或点此行确认改用。`
        ]
      }, 'drift-warn'),

      primaryWindows.length > 0
        ? jsxs('div', {className: 'mt-1 flex flex-col gap-1', style: {fontVariantNumeric: 'tabular-nums'}, children: [
            jsx('div', {className: 'grid grid-cols-2 gap-2', children:
              primaryWindows.map(w => {
                const pct = typeof w.remaining === 'number' && Number.isFinite(w.remaining)
                  ? Math.max(0, Math.min(100, w.remaining * 100)) : 0
                const cd = fmtReset(w.reset_at)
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
              (typeof usage.cache_hit_pct === 'number' || models.length > 0) && jsxs('div', {
                style: {display: 'flex', alignItems: 'center', justifyContent: 'space-between', gap: '8px', minWidth: 0},
                className: 'mt-0.5 text-[0.5625rem] text-(--ui-text-quaternary)',
                children: [
                  typeof usage.cache_hit_pct === 'number' && jsx('span', {
                    style: {flexShrink: 0, whiteSpace: 'nowrap'},
                    children: `缓存 ${usage.cache_hit_pct}%${usage.cache_saved_usd > 0 ? ` · 省 ${fmtUsd(usage.cache_saved_usd)}` : ''}`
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
              jsx('span', {children: 'Hermes 0 次 · 0 tok'}, 'zero-l'),
              jsx('span', {children: '$0'}, 'zero-r')
            ]
          }, 'usage-zero'))
    ]
  })
}

function LoginPanel({attempt, busy, cancelPending, onOpen, onCancel, onRefresh, onDismiss}) {
  const done = DONE.has(attempt.status)
  const failed = FAILED.has(attempt.status)
  const cancelled = attempt.status === 'cancelled' || attempt.status === 'canceled'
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
    attempt.instructions && jsx('div', {className: 'mt-1 whitespace-pre-line text-[0.6875rem] text-(--ui-text-secondary)', children: attempt.instructions}, 'instructions'),
    attempt.rawUrl && jsxs('div', {className: 'mt-1.5', children: [
      jsx('code', {className: 'block max-h-16 overflow-y-auto break-all rounded-[2px] bg-(--ui-bg-quaternary) px-1.5 py-1 text-[0.625rem] text-(--ui-text-tertiary)', children: attempt.rawUrl}, 'code'),
      jsx(Button, {variant: 'outline', size: 'xs', type: 'button', className: 'mt-1', 'data-agy-open-login': '', disabled: !attempt.url,
        onClick: onOpen, children: attempt.url ? '在浏览器打开 Google 登录' : '链接非 Google https，未自动打开'}, 'open'),
      !attempt.url && jsx('div', {className: 'mt-0.5 text-[0.625rem] text-amber-600 dark:text-amber-300', children: '可复制到浏览器手动打开；插件不会按任意 scheme/origin 打开。'}, 'bad-url')
    ]}, 'url'),
    detailNote && jsx('div', {className: `mt-1 text-[0.6875rem] ${failed ? 'text-destructive' : 'text-(--ui-text-secondary)'}`, children: detailNote}, 'attempt-error'),
    jsxs('div', {className: 'mt-1.5 flex gap-1.5', children: [
      !done && !failed && jsx(Button, {variant: 'ghost', size: 'xs', type: 'button', 'data-agy-cancel-login': '', disabled: !busy || !attempt.id || cancelPending, onClick: onCancel, children: cancelPending ? '取消中…' : '取消登录'}, 'cancel'),
      jsx(Button, {variant: 'text', size: 'xs', type: 'button', onClick: onRefresh, children: '刷新账号'}, 'refresh'),
      (done || failed) && jsx(Button, {variant: 'text', size: 'xs', type: 'button', onClick: onDismiss, children: '收起'}, 'dismiss')
    ]}, 'actions'),
    !attempt.id && !done && !failed && jsx('div', {className: 'mt-1 text-[0.625rem] text-amber-600 dark:text-amber-300', children: '后端未返回登录尝试 id，无法自动轮询；在终端完成后点刷新账号。'}, 'no-attempt')
  ]})
}

// An older Desktop without per-chat identity cannot distinguish a draft from a bound chat. No
// account, store or CLI is probed to build this — there is nothing to attribute safely.
function DegradedChip() {
  return jsx('span', {
    'data-agy-chip-degraded': '', title: '需要更新桌面以使用账户面板',
    style: {whiteSpace: 'nowrap', fontSize: '11px'},
    className: 'rounded-[3px] px-1 text-(--ui-text-tertiary)',
    children: 'AGY 额度 · 需要更新桌面'
  })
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
      $sessionModelInfo.set({...owner, runtimeId: event.session_id, provider, updatedAt: Date.now()})
    })
  }
  ctx.register({
    id: 'plan-quota',
    area: STATUSBAR_AREAS?.right || 'statusBar.right',
    order: 125,
    title: 'Antigravity 账号与额度',
    render: () => host?.state?.focusedStoredSessionId && host?.state?.busy
      ? jsx(FocusedChip, {ctx})
      : jsx(DegradedChip, {})
  })
} }
