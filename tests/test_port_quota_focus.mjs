import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { createRequire } from 'node:module'
import { join } from 'node:path'
import test from 'node:test'
import vm from 'node:vm'

const source = readFileSync(new URL('../desktop/plugin.js', import.meta.url), 'utf8')
const atom = value => ({ get: () => value, set: next => { value = next } })
const sdkNames = [
  'atom', 'Badge', 'Button', 'host', 'PALETTE_AREA', 'Popover', 'PopoverContent', 'PopoverTrigger', 'profileColor',
  'relativeTime', 'Separator', 'StatusDot', 'STATUSBAR_AREAS', 'Tip', 'useMutation', 'useQuery',
  'useQueryClient', 'useValue', 'fmtDateTime'
]
async function loadPlugin(React = {}, runtime = {}, sdk = {}, { omitPaletteArea = false } = {}) {
  const mod = new vm.SourceTextModule(source)
  const activeNames = omitPaletteArea ? sdkNames.filter(n => n !== 'PALETTE_AREA') : sdkNames
  await mod.link(specifier => {
    const values = specifier === 'react' ? { default: React }
      : specifier === 'react/jsx-runtime' ? { jsx: runtime.jsx, jsxs: runtime.jsxs }
      : Object.fromEntries(activeNames.map(name => [name, name === 'atom' ? atom : sdk[name]]))
    return new vm.SyntheticModule(Object.keys(values), function () {
      for (const [name, value] of Object.entries(values)) this.setExport(name, value)
    })
  })
  await mod.evaluate()
  return mod.namespace
}
const { quotaChipView, quotaModelOf, resolveDraftProvider, panelQuotaGroup, pickerQuotaBadge } = await loadPlugin()

const current = { model: 'claude-opus-5-5', account_id: 'A', session_id: 'chat-a' }
const now = Date.parse('2026-12-03T00:00:00Z')
const claude = { name: 'Claude and GPT models', windows: [
  { window: '5h', remaining: 0, reset_at: '2026-12-03T00:41:00Z' },
  { window: 'weekly', remaining: .004, reset_at: '2026-12-03T01:20:00Z' }
] }
const gemini = { name: 'Gemini Models', windows: [{window: '5h', remaining: .6}] }
const receipt = { ...current, status: 'ok', focus: { status: 'ok', pool: 'claude', group: claude } }

test('chip view uses one focused receipt and keeps explicit zero and both reset minutes', () => {
  assert.match(quotaChipView(receipt, current, now).text, /^Claude\/GPT 5h 0% \(41m\) · 周 <1% \(1h20m\)$/)
  const paused = { ...receipt, focus: { ...receipt.focus, group: { ...claude, windows: [
    { window: '5h', remaining: 1, disabled: true }, {window: 'weekly', remaining: 1}
  ] } } }
  assert.equal(quotaChipView(paused, current, now).text, 'Claude/GPT 5h 暂停 · 周 100%')
  assert.match(quotaChipView({ ...receipt, focus: { status: 'not_entitled' } }, current, now).text, /未开通/)
  assert.match(quotaChipView({ ...receipt, focus: { status: 'unknown' } }, current, now).text, /未知/)
})

test('late model or chat or account receipts do not render; manual selection is panel-only', () => {
  for (const wrong of [{ model: 'gemini-4-neon' }, { session_id: 'chat-b' }, { account_id: 'B' }]) {
    assert.equal(quotaChipView({ ...receipt, ...wrong }, current, now), null)
  }
  assert.equal(panelQuotaGroup([claude, gemini], 'Gemini Models', claude.name), gemini)
  assert.equal(panelQuotaGroup([claude, gemini], null, claude.name), claude)
  assert.match(quotaChipView(receipt, current, now).text, /^Claude\/GPT/)
})

test('active runtime takes only its model evidence; new drafts take the visible model', () => {
  assert.equal(quotaModelOf('runtime-a', 'gemini-other-tile', null, {model: 'claude-rest'}), 'claude-rest')
  assert.equal(quotaModelOf('runtime-a', 'gemini-other-tile', {model: 'claude-event'}, {model: 'claude-rest'}), 'claude-event')
  assert.equal(quotaModelOf('runtime-a', 'gemini-other-tile', null, null), null)
  assert.equal(quotaModelOf(null, 'gemini-draft', null, {model: 'gemini-config'}), 'gemini-draft')
})

test('draft provider fails closed on shared model IDs unless host supplies explicit selection', () => {
  const shared = ['gemini-4-neon', 'gemini-4-hydrogen']
  const sharedOptions = {
    model: 'gemini-4-neon', provider: 'agy-acp',
    providers: [
      {slug: 'agy-acp', models: shared, authenticated: true},
      {slug: 'google-ai-ultra', models: shared, authenticated: false}
    ]
  }
  // Without an explicit host provider signal, shared model IDs MUST fail closed (null),
  // never guessing from profile default provider or authenticated flags.
  assert.equal(resolveDraftProvider('gemini-4-neon', sharedOptions), null)
  assert.equal(resolveDraftProvider('gemini-4-hydrogen', sharedOptions), null)

  // Explicit host draft selection resolves shared model IDs cleanly in both directions.
  assert.equal(resolveDraftProvider('gemini-4-neon', sharedOptions, {provider: 'agy-acp', model: 'gemini-4-neon'}), 'agy-acp')
  assert.equal(resolveDraftProvider('gemini-4-neon', sharedOptions, {provider: 'google-ai-ultra', model: 'gemini-4-neon'}), 'google-ai-ultra')

  // Unique model ID still resolves without an explicit host signal.
  assert.equal(resolveDraftProvider('claude-opus-5-5', {
    model: 'gemini-4-neon', provider: 'hp-wu',
    providers: [{slug: 'agy-acp', models: ['claude-opus-5-5'], authenticated: true}]
  }), 'agy-acp')
})

test('compact picker explains only the confirmed model pool', () => {
  const row = {provider: 'agy-acp', model: 'gemini-4-argon', label: 'Argon'}
  const focus = {status: 'ok', family: 'argon', pool: 'gemini'}
  assert.equal(pickerQuotaBadge(row, row.model, focus).badge, '与 Gemini 共用额度')
  assert.equal(pickerQuotaBadge(row, row.model, {...focus, status: 'not_entitled'}).badge, '未开通')
  assert.equal(pickerQuotaBadge(row, 'gemini-4-neon', focus), null)
  assert.equal(pickerQuotaBadge(row, null, focus), null)
  assert.equal(pickerQuotaBadge({...row, provider: 'other'}, row.model, focus), null)
})

test('registered chip renders bound and draft cards without painting a late account or model',
  { skip: !process.env.HERMES_DESKTOP_ROOT }, async () => {
    const require = createRequire(join(process.env.HERMES_DESKTOP_ROOT, 'package.json'))
    const React = require('react')
    const runtime = require('react/jsx-runtime')
    const {renderToStaticMarkup} = require('react-dom/server')
    const state = {
      focusedSessionOwner: atom({connectionId: 'test', profile: 'scratch'}), connectionId: atom('test'),
      profile: atom('scratch'), gateway: atom('open'), focusedStoredSessionId: atom('chat-a'),
      focusedSessionId: atom('runtime-a'), busy: atom(false), model: atom('gemini-other-tile'),
      draftSelection: atom(null)
    }
    const accounts = [
      {id: 'A', label: 'bound-A', email: 'bound-A@example.test', status: 'ok', groups: [claude, gemini]},
      {id: 'B', label: 'default-B', email: 'default-B@example.test', status: 'ok', groups: [claude, gemini]}
    ]
    let binding = {status: 'ok', known: true, bound: true, account_id: 'A', label: 'bound-A'}
    let info = {provider: 'agy-acp', model: current.model}
    let focus = receipt
    let focusQuery
    let selected = 'Gemini Models'
    const wrap = ({children}) => children
    const sdk = {
      host: {state, request: () => info}, useValue: a => a.get(), StatusDot: () => null,
      Popover: wrap, PopoverTrigger: wrap, PopoverContent: () => null, Tip: wrap,
      useMutation: () => ({}), useQueryClient: () => ({}), useQuery: opts => {
        const type = opts.queryKey[1]
        if (type === 'quota-focus') focusQuery = opts
        const data = {
          'runtime-model': info, 'session-account': binding, 'accounts': {accounts},
          'plan-quota': {status: 'ok', active_id: 'B', account: accounts[1], groups: accounts[1].groups},
          'quota-focus': focus
        }[type]
        return {data: opts.enabled === false ? undefined : data, isPending: !data, dataUpdatedAt: 1}
      }
    }
    const { default: renderPlugin } = await loadPlugin(React, runtime, sdk)
    let slot
    renderPlugin.register({
      register: spec => { slot = spec }, storage: {get: (key, fallback) => key === 'quotaGroup' ? selected : fallback},
      rest: path => path
    })
    const paint = () => renderToStaticMarkup(slot.render())
    assert.match(paint(), /bound-A/)
    assert.doesNotMatch(paint(), /default-B/)
    assert.match(paint(), /Claude\/GPT 5h 0% .*周 &lt;1%/)
    assert.equal(focusQuery.queryFn(), '/quota/focus?model=claude-opus-5-5&session_id=chat-a')
    selected = 'Claude and GPT models'
    assert.match(paint(), /Claude\/GPT 5h 0%/)

    info = {provider: 'agy-acp', model: 'gemini-4-argon'}
    assert.doesNotMatch(paint(), /Claude\/GPT 5h/)
    focus = {...receipt, model: info.model, focus: {status: 'ok', family: 'argon', pool: 'argon', group: {
      name: 'Gemini 4 Argon', windows: [{window: '5h', remaining: 1, disabled: true}]
    }}}
    assert.match(paint(), /Argon 5h 暂停/)
    binding = null
    assert.doesNotMatch(paint(), /Argon 5h 暂停|Claude\/GPT 5h/)

    state.focusedStoredSessionId.set(null)
    state.focusedSessionId.set(null)
    state.model.set(current.model)
    info = {provider: 'agy-acp', model: current.model}
    focus = {...receipt, session_id: null, account_id: 'B', focus: {status: 'not_entitled'}}
    assert.match(paint(), /当前账号未开通该模型/)
    assert.equal(focusQuery.queryFn(), '/quota/focus?model=claude-opus-5-5')
    info = {provider: 'other', model: current.model}
    assert.equal(paint(), '')

    // Same shared model ID (`gemini-4-neon`) switching only provider between `agy-acp` and `google-ai-ultra`:
    state.model.set('gemini-4-neon')
    info = {
      provider: 'agy-acp', model: 'gemini-4-neon',
      providers: [
        {slug: 'agy-acp', models: ['gemini-4-neon'], authenticated: true},
        {slug: 'google-ai-ultra', models: ['gemini-4-neon'], authenticated: true}
      ]
    }
    focus = {...receipt, model: 'gemini-4-neon', session_id: null, account_id: 'B', focus: {status: 'ok', pool: 'gemini', group: gemini}}
    // 1) Stock host without draftSelection hides chip on shared model ID (fail-closed).
    state.draftSelection.set(null)
    assert.equal(paint(), '')
    // 2) Host explicitly selects `agy-acp` / `gemini-4-neon` -> chip renders.
    state.draftSelection.set({provider: 'agy-acp', model: 'gemini-4-neon'})
    assert.match(paint(), /Gemini 5h 60%/)
    // 3) Host switches ONLY provider to `google-ai-ultra` with the exact same model ID -> chip hides.
    state.draftSelection.set({provider: 'google-ai-ultra', model: 'gemini-4-neon'})
    assert.equal(paint(), '')
  })

test('account health badges, recheck click, relay tooltip, and PALETTE_AREA fallback',
  { skip: !process.env.HERMES_DESKTOP_ROOT }, async () => {
    const require = createRequire(join(process.env.HERMES_DESKTOP_ROOT, 'package.json'))
    const React = require('react')
    const runtime = require('react/jsx-runtime')
    const {renderToStaticMarkup} = require('react-dom/server')

    const makeState = () => ({
      focusedSessionOwner: atom({connectionId: 'test', profile: 'scratch'}), connectionId: atom('test'),
      profile: atom('scratch'), gateway: atom('open'), focusedStoredSessionId: atom('chat-a'),
      focusedSessionId: atom('runtime-a'), busy: atom(false), model: atom(current.model),
      draftSelection: atom(null)
    })

    // 1) Older mock SDK without PALETTE_AREA export still loads and registers plan-quota cleanly.
    {
      const olderMod = await loadPlugin(React, runtime, {host: {state: makeState()}}, {omitPaletteArea: true})
      const regs = []
      olderMod.default.register({register: spec => regs.push(spec), storage: {get: (_k, d) => d}, rest: () => ({})})
      assert.deepEqual(regs.map(r => r.id), ['plan-quota'])
    }

    // 2) Full SDK with PALETTE_AREA registers 3 palette actions + plan-quota, renders health badges,
    //    wires recheck button click to POST /accounts/recheck, and toggles relay tooltip by relay_online.
    const restCalls = []
    const notices = []
    let relayState = {
      relay_online: true,
      latest_cache_hit_ratio: 0.88,
      recent_429_count: 2,
      recent_403_count: 1,
      recent_breaker_count: 1,
      events_cached: 12
    }
    const accounts = [
      {
        id: 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
        label: 'acct-ver',
        email: 'ver@example.test',
        status: 'ok',
        groups: [claude, gemini],
        health: {
          available: false, enabled: true, needs_verification: true,
          cooldown_remaining_s: 0, consecutive_errors: 1, families: {}, priority: 0, has_proxy: false
        }
      },
      {
        id: 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb',
        label: 'acct-cd',
        email: 'cd@example.test',
        status: 'ok',
        groups: [claude, gemini],
        health: {
          available: false, enabled: true, needs_verification: false,
          cooldown_remaining_s: 150, cooldown_reason: 'rate_limited', consecutive_errors: 2, families: {}, priority: 0, has_proxy: false
        }
      }
    ]
    const state = makeState()
    const wrap = ({children}) => children
    const tipWrap = ({label, children}) => runtime.jsxs('div', {children: [label, children]})
    const popoverWrap = ({children}) => runtime.jsx('div', {children})
    const sdk = {
      PALETTE_AREA: 'palette',
      STATUSBAR_AREAS: {right: 'statusBar.right'},
      host: {
        state,
        request: () => ({provider: 'agy-acp', model: current.model}),
        notify: item => notices.push(item)
      },
      useValue: a => a.get(),
      StatusDot: () => null,
      Badge: ({children}) => runtime.jsx('span', {children}),
      Button: ({children, ...props}) => runtime.jsx('button', {...props, children}),
      Separator: () => null,
      profileColor: () => '#10b981',
      relativeTime: () => '1分钟前',
      fmtDateTime: {format: () => '2026-12-08 00:00'},
      Popover: wrap,
      PopoverTrigger: wrap,
      PopoverContent: popoverWrap,
      Tip: tipWrap,
      useMutation: () => ({isPending: false, mutate: () => {}}),
      useQueryClient: () => ({invalidateQueries: async () => {}, setQueryData: () => {}}),
      useQuery: opts => {
        const type = opts.queryKey[1]
        const data = {
          'runtime-model': {provider: 'agy-acp', model: current.model},
          'session-account': {status: 'ok', known: true, bound: true, account_id: accounts[0].id, label: 'acct-ver'},
          'accounts': {accounts, active_id: accounts[0].id, revision: 1, relay: relayState},
          'plan-quota': {status: 'ok', active_id: accounts[0].id, account: accounts[0], groups: accounts[0].groups, relay: relayState},
          'quota-focus': {...receipt, account_id: accounts[0].id}
        }[type]
        return {data: opts.enabled === false ? undefined : data, isPending: !data, isFetching: false, dataUpdatedAt: 1, refetch: async () => ({})}
      }
    }
    const mod = await loadPlugin(React, runtime, sdk)
    const registered = []
    const ctx = {
      register: spec => registered.push(spec),
      storage: {get: (k, d) => k === 'quotaGroup' ? 'Claude and GPT models' : d, set: () => {}},
      rest: async (path, opts) => {
        restCalls.push({path, opts})
        if (path === '/accounts/recheck') {
          return {ok: true, account_id: opts?.body?.account_id, verified: true, health: {needs_verification: false, cooldown_remaining_s: 0}}
        }
        if (path === '/accounts?cached=1') {
          return {accounts, active_id: accounts[0].id}
        }
        if (path === '/relay/summary') {
          return {ok: true, ...relayState}
        }
        return {}
      }
    }
    mod.default.register(ctx)

    const paletteRegs = registered.filter(r => r.area === 'palette')
    assert.deepEqual(paletteRegs.map(r => r.data.label), [
      'AGY: 切换账号并热接力',
      'AGY: 复检待验证账号',
      'AGY: 查看中继缓存命中与熔断'
    ])
    const chipReg = registered.find(r => r.id === 'plan-quota')
    assert.ok(chipReg)

    // Render full Chip (including Tip label and PopoverContent children) via mocked React hooks.
    const expandAndFind = (node, pred) => {
      if (!node || typeof node !== 'object') return null
      if (Array.isArray(node)) {
        for (const item of node) {
          const hit = expandAndFind(item, pred)
          if (hit) return hit
        }
        return null
      }
      if (pred(node)) return node
      if (typeof node.type === 'function') {
        return expandAndFind(node.type(node.props || {}), pred)
      }
      if (node.props && node.props.children) {
        return expandAndFind(node.props.children, pred)
      }
      return null
    }
    const prevUseState = React.useState
    const prevUseRef = React.useRef
    const prevUseEffect = React.useEffect
    const prevUseLayoutEffect = React.useLayoutEffect
    const prevUseId = React.useId
    const prevUseMemo = React.useMemo
    let htmlOnline = ''
    let htmlOffline = ''
    let recheckBtn = null
    try {
      // Static markup verification (online vs offline)
      htmlOnline = renderToStaticMarkup(chipReg.render())
      relayState = {relay_online: false, latest_cache_hit_ratio: null, recent_429_count: 0, recent_403_count: 0, recent_breaker_count: 0, events_cached: 0}
      htmlOffline = renderToStaticMarkup(chipReg.render())

      // Inspect rendered React element tree with lightweight hook stubs to click `复检` directly.
      React.useState = init => [typeof init === 'function' ? init() : init, () => {}]
      React.useRef = init => ({current: init})
      React.useEffect = () => {}
      React.useLayoutEffect = () => {}
      React.useId = () => 'id-1'
      React.useMemo = fn => fn()
      recheckBtn = expandAndFind(chipReg.render(), el => el?.props?.['data-agy-recheck-btn'] === accounts[0].id)
    } finally {
      React.useState = prevUseState
      React.useRef = prevUseRef
      React.useEffect = prevUseEffect
      React.useLayoutEffect = prevUseLayoutEffect
      React.useId = prevUseId
      React.useMemo = prevUseMemo
    }

    assert.match(htmlOnline, /待验证/)
    assert.match(htmlOnline, /冷却中 3m/)
    assert.match(htmlOnline, /复检/)
    assert.match(htmlOnline, /中继缓存命中 88%/)
    assert.match(htmlOnline, /429:2 \/ 403:1/)
    assert.match(htmlOnline, /熔断 1/)
    assert.doesNotMatch(htmlOffline, /中继缓存命中|本地中继/)

    assert.ok(recheckBtn, 'expected 复检 button on needs_verification account row')
    await recheckBtn.props.onClick({stopPropagation: () => {}})
    const recheckCall = restCalls.find(c => c.path === '/accounts/recheck')
    assert.ok(recheckCall)
    assert.equal(recheckCall.opts.method, 'POST')
    assert.deepEqual(recheckCall.opts.body, {account_id: accounts[0].id})

    // Invoke palette commands for recheck & relay summary
    restCalls.length = 0
    relayState = {relay_online: true, latest_cache_hit_ratio: 0.75, recent_429_count: 0, recent_403_count: 0, recent_breaker_count: 2, events_cached: 4}
    await paletteRegs[1].data.run()
    assert.ok(restCalls.some(c => c.path === '/accounts/recheck' && c.opts?.body?.account_id === accounts[0].id))
    assert.match(notices.at(-1)?.title || '', /AGY 账号复检完成/)

    await paletteRegs[2].data.run()
    assert.ok(restCalls.some(c => c.path === '/relay/summary'))
    assert.match(notices.at(-1)?.message || '', /缓存命中 75%.*熔断 2/)
  })
