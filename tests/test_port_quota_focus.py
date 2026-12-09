"""One scoped quota receipt drives the chip, picker and cycle attribution."""
import json
import tempfile
import time
import unittest
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import patch

from test_accounts_and_api import _init_state_db, _load_plugin_module, _write_transcript

windows = _load_plugin_module('accounts', 'quota_windows')
usage = _load_plugin_module('accounts', 'account_usage')
quota_usage = _load_plugin_module('accounts', 'quota_usage')
catalog = _load_plugin_module('accounts', 'catalog')
api = _load_plugin_module('dashboard', 'plugin_api')
shim = _load_plugin_module('core', 'host_shim')

A, B = 'a' * 32, 'b' * 32
NOW = datetime(2026, 12, 3, tzinfo=UTC)


def receipt(*groups):
    return {'status': 'SUCCESS', 'num_turns': 0,
            'command': {'name': 'usage', 'data': {'groups': list(groups)}}}


def group(name, weekly, *, paused=False, **meta):
    return {'name': name, **meta, 'buckets': [
        {'window': '5h', 'remaining_fraction': 0 if not paused else 1,
         'reset_time': '2026-12-03T00:41:00Z' if not paused else None, **({'disabled': True} if paused else {})},
        {'window': 'weekly', 'remaining_fraction': weekly, 'reset_time': '2026-12-03T01:20:00Z'},
    ]}


class TestQuotaFocus(unittest.TestCase):
    def setUp(self):
        self.groups = windows.windows(receipt(group('Gemini Models', .44),
                                             group('Claude and GPT models', .81),
                                             group('Gemini 4 Argon', .67, paused=True)))

    def test_strict_receipt_and_model_pool(self):
        with self.assertRaises(ValueError):
            windows.windows(dict(receipt(group('Gemini Models', .5)), num_turns=1))
        focus = windows.resolve_focus
        self.assertEqual(focus(self.groups, 'claude-opus-5-5')['group']['name'], 'Claude and GPT models')
        self.assertEqual(focus(self.groups, 'gpt-oss-120b-medium')['pool'], 'claude')
        self.assertEqual(focus(self.groups, 'gemini-4-neon')['group']['windows'][0]['remaining'], 0)
        self.assertEqual(focus(self.groups, 'gemini-4-argon')['group']['windows'][0]['disabled'], True)
        self.assertEqual(focus(self.groups, 'gemini-pro-orchestrator-argon')['status'], 'unknown')
        self.assertEqual(focus(self.groups[:2], 'gemini-4-argon')['status'], 'unknown')
        self.assertEqual(focus(self.groups, 'future-model')['status'], 'unknown')
        self.assertEqual(focus([], 'gemini-4-argon')['status'], 'unknown')
        self.assertEqual(focus(self.groups, 'gemini-4-argon', catalog_models=['gemini-4-neon'])['status'], 'not_entitled')
        self.assertEqual(focus(self.groups, 'gemini-4-argon', catalog_models=[])['status'], 'ok')
        self.assertEqual(focus(self.groups, 'gemini-4-argon', catalog_models=['gemini-4-argon-high'])['status'], 'ok')
        self.assertEqual(focus(self.groups + self.groups[:1], 'gemini-4-neon')['status'], 'unknown')
        missing_reset = group('Gemini Models', 0)
        missing_reset['buckets'][0].pop('reset_time')
        self.assertEqual(focus(windows.windows(receipt(missing_reset)), 'gemini-4-neon')['status'], 'ok')

    def test_independent_argon_wins_over_positive_sharing(self):
        shared = windows.windows(receipt(group('Gemini Models', .44, argon_shared_with_gemini=True)))
        self.assertEqual(windows.resolve_focus(shared, 'gemini-4-argon')['pool'], 'gemini')
        self.assertEqual(windows.resolve_focus(shared + self.groups[2:], 'gemini-4-argon')['pool'], 'argon')

    def test_picker_model_only_with_two_actual_reset_minutes(self):
        note = quota_usage.format_focus_note(windows.resolve_focus(self.groups, 'claude-opus-5-5'), now=NOW)
        for expected in ('Claude/GPT', '0%', '41m', '81%', '1h20m'):
            self.assertIn(expected, note)
        self.assertNotIn('Gemini', note)
        paused = quota_usage.format_focus_note(windows.resolve_focus(self.groups, 'gemini-4-argon'), now=NOW)
        self.assertIn('暂停', paused)
        self.assertNotIn('100%', paused)
        self.assertIsNone(quota_usage.format_focus_note(windows.resolve_focus(self.groups, None), now=NOW))

    def test_cycle_uses_distinct_reset_minutes_and_never_borrows_for_unknown(self):
        groups = windows.windows(receipt(group('Gemini Models', .3), group('Gemini 4 Argon', .2)))
        groups[1]['windows'][1]['reset_at'] = '2026-12-03T01:57:00Z'
        now_ms = int(NOW.timestamp() * 1000)
        cycle = usage.resolve_cycle_window({'groups': groups}, now_ms=now_ms)
        gemini = usage._cycle_window_for_model(cycle, 'gemini-4-neon')
        argon = usage._cycle_window_for_model(cycle, 'gemini-4-argon')
        unknown = usage._cycle_window_for_model(cycle, 'retired-model')
        self.assertEqual(argon['start_ms'] - gemini['start_ms'], 37 * 60_000)
        prior_minute = argon['start_ms'] // 60_000 - 1
        self.assertTrue(usage._slice_in_cycle(prior_minute, gemini))
        self.assertFalse(usage._slice_in_cycle(prior_minute, argon))
        self.assertEqual(unknown['status'], 'fallback')
        self.assertTrue(unknown['approximate'])
        self.assertEqual(unknown['start_ms'], now_ms - 7 * 86400_000)

    def test_real_ledger_reports_shared_pool_and_marks_unattributed_history(self):
        now_ms = int(NOW.timestamp() * 1000)
        with tempfile.TemporaryDirectory() as td:
            profile = Path(td).resolve()
            store = api.get_store(profile)
            home = store.new_home(A)
            store.add_verified(A, 'A', 'a@example.com')
            native = '66666666-6666-6666-6666-666666666666'
            _write_transcript(home, native, [
                {'type': 'PLANNER_RESPONSE', 'model': model, 'input_tokens': amount,
                 'created_at': '2026-12-02T10:00:00Z'}
                for model, amount in [('gemini-4-neon', 100), ('gemini-4-argon', 200),
                                      ('gemini-pro-orchestrator-argon', 300), ('', 400)]
            ])
            _init_state_db(profile, [{'id': 'chat', 'model': 'gemini-4-neon', 'model_config': json.dumps({'agy_acp_session': {
                'provider': 'agy-acp', 'session_id': native, 'account_id': A}})}])
            groups = windows.windows(receipt(group('Gemini Models', .3, argon_shared_with_gemini=True)))
            with patch.object(usage, '_schedule_bg_refresh'), patch.object(usage, '_fx_fetch_enabled', return_value=False):
                cycle = usage.collect_accounts_usage(profile, store=store, now_ms=now_ms,
                    quota_snapshots={A: {'groups': groups}})['by_account'][A]['cycle']
            models = {m['model']: m for m in cycle['models']}
            self.assertEqual(cycle['requests'], 4)
            self.assertTrue(cycle['cycle_approximate'])
            self.assertEqual(models['gemini-4-neon']['cycle_reset_ms'], models['gemini-4-argon']['cycle_reset_ms'])
            self.assertEqual(models['gemini-4-argon']['cycle_pool'], 'gemini')
            self.assertEqual(models['gemini-pro-orchestrator-argon']['cycle_status'], 'fallback')
            self.assertIsNone(models['gemini-pro-orchestrator-argon']['cycle_pool'])
            self.assertIsNone(models['unknown']['cycle_pool'])

    def test_dashboard_reads_bound_a_not_default_b_and_never_probes_per_model(self):
        from fastapi.testclient import TestClient
        from test_accounts_and_api import TestApiAuthAndAtomicity

        kit = TestApiAuthAndAtomicity()
        kit.setUp()
        api = kit.plugin_api  # Patch the same module instance that supplies the ASGI router.
        with tempfile.TemporaryDirectory() as td:
            profile = Path(td).resolve()
            store = api.get_store(profile)
            for aid in (A, B):
                store.new_home(aid)
                store.add_verified(aid, aid[:1], aid[:1] + '@example.com')
            store.select(B, store.active()[1])
            _init_state_db(profile, [
                {'id': 'bound', 'model_config': json.dumps({'agy_acp_session': {
                    'provider': 'agy-acp', 'session_id': 'agy-handle', 'account_id': A}})},
                {'id': 'bad-row', 'model_config': '{'},
                {'id': 'unbound', 'model_config': '{}'},
            ])
            checked = time.time()
            for aid, rem in ((A, .83), (B, .16)):
                raw = windows.windows(receipt(group('Claude and GPT models', rem), group('Gemini Models', .5)))
                for win in raw[0]['windows']:
                    win['reset_at'] = '2099-12-03T01:20:00Z'
                for win in raw[1]['windows']:
                    win['reset_at'] = '2000-12-03T01:20:00Z'
                api._write_disk_snapshot(str(profile), aid, {'status': 'ok', 'groups': raw, 'checked_at': checked})
            with patch.object(api, 'get_hermes_home', return_value=profile), \
                 patch.object(api, '_start_probe', side_effect=AssertionError('focus must reuse receipt')):
                client = TestClient(kit._make_app(profile))
                unauth = TestClient(kit._make_app(profile, authed=False))
                self.assertEqual(unauth.get('/quota/focus?model=claude-opus-5-5').status_code, 401)
                def get(**params):
                    res = client.get('/quota/focus', params={'model': 'claude-opus-5-5', **params})
                    self.assertEqual(res.status_code, 200, res.text)
                    return res.json()

                with catalog._lock:
                    key_b = catalog._entry_key(catalog._resolve_binary(), B, str(store.account_home(B)),
                                               profile=str(profile), revision=store.active()[1])
                    catalog._remember(key_b, {'gemini-4-neon': 'Gemini'})
                a = get(session_id='bound')
                denied = get()
                self.assertEqual(denied['focus']['status'], 'not_entitled')
                with catalog._lock:
                    catalog._cache.pop(key_b, None)
                b = get()
                self.assertEqual(get(session_id='unbound')['account_id'], B)
                unknown = get(session_id='bad-row')
                self.assertEqual(get(model='gemini-4-neon', session_id='bound')['focus']['status'], 'stale')
                self.assertEqual(a['focus']['status'], 'ok')
                picker = quota_usage.picker_focus_note('本聊天绑定账号', model='claude-opus-5-5',
                    scope={'scope': 'session', 'account': A}, profile=str(profile))
                self.assertIn('83%', picker)
                self.assertNotIn('16%', picker)
                self.assertEqual(quota_usage.picker_focus_note('本聊天绑定账号', model=None,
                    scope={'scope': 'session', 'account': A}, profile=str(profile)), '本聊天绑定账号')
            self.assertEqual((a['account_id'], a['session_id'], a['model']), (A, 'bound', 'claude-opus-5-5'))
            self.assertEqual(a['focus']['group']['windows'][1]['remaining'], .83)
            self.assertEqual(b['account_id'], B)
            self.assertEqual(b['focus']['group']['windows'][1]['remaining'], .16)
            self.assertIsNone(unknown['account_id'])
            self.assertEqual(unknown['focus']['status'], 'unknown')

    def test_host_picker_does_not_append_default_native_usage_to_bound_row(self):
        from types import SimpleNamespace
        prof = SimpleNamespace(scoped_catalog=lambda *a, **kw: (['claude-opus-5-5'], {'scope': 'session', 'account': A}),
            picker_usage_note=lambda _s, warning, **kw: f'{warning} / {kw["scope"]["account"]} / {kw["model"]}')
        rows = [{'slug': 'agy-acp'}, {'slug': 'other'}]
        payload = {'providers': rows, 'model': 'claude-opus-5-5', 'provider': 'agy-acp'}
        with patch('providers.get_provider_profile', return_value=prof), patch.object(shim, 'flush'):
            shim._impl_build_models(lambda *a, **kw: payload)
            shim._impl_apply_usage(lambda rs: [r.update(usage='native default') for r in rs], rows)
        self.assertIn(A, rows[0]['warning'])
        self.assertIn('claude-opus-5-5', rows[0]['warning'])
        self.assertNotIn('usage', rows[0])
        self.assertEqual(rows[1]['usage'], 'native default')

        for provider, model in [('agy-acp', None), ('agy-acp', 'agy'), ('other', 'claude-opus-5-5')]:
            bare = {'providers': [{'slug': 'agy-acp'}], 'provider': provider, 'model': model}
            with patch('providers.get_provider_profile', return_value=prof), patch.object(shim, 'flush'):
                shim._impl_build_models(lambda *a, **kw: bare)
            self.assertNotIn(' / ', bare['providers'][0]['warning'])
