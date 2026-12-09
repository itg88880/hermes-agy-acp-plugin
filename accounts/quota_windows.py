"""Safe public projection of an official agy /usage receipt.

Three honesty rules, because the status bar prints whatever survives here:

* A window the CLI reports under a name this module has not seen yet is KEPT, not
  dropped — a vanished bucket reads as "no such limit" while it is really "a limit
  nobody taught us to read".
* A bucket whose ``remaining_fraction`` is missing or unusable is kept with
  ``remaining: None`` (the surface prints ``—``) — an unreadable number must never
  look like a full or an exhausted window. ``0`` stays a real ``0``.
* A named group is kept even when none of its buckets survive, and only a receipt
  with no named group at all is refused, so a valid receipt is never reduced to
  "quota unknown".
"""

import re


def _key(value):
    return re.sub(r'[^a-z0-9]+', '-', str(value or '').lower()).strip('-')


def model_family(model):
    key = _key(model)
    if re.match(r'^(?:gemini-(?:\d+(?:-\d+)*-)?)?argon(?:-|$)', key):
        return 'argon'
    if re.match(r'^(?:claude|gpt-oss|gpt)(?:-|$)', key):
        return 'claude'
    # Orchestrator variants are different routes, not evidence of the selected quota pool.
    if key.startswith('gemini-') and 'orchestrator' not in key.split('-'):
        return 'gemini'
    return None


def group_pool(group):
    """Identify a pool from the receipt, not from the selected model or plan name."""
    kind, name = _key(group.get('kind')), _key(group.get('name'))
    if kind in ('argon', 'claude', 'gemini'):
        return kind
    # Argon group labels include Gemini; check the specific group first.
    if 'argon' in name.split('-'):
        return 'argon'
    if re.match(r'^(?:claude|gpt|gpt-oss)(?:-|$)', name):
        return 'claude'
    if name == 'gemini' or name.startswith('gemini-'):
        return 'gemini'
    return None


def _argon_shared(group):
    return any(group.get(key) is True for key in ('argon_shared_with_gemini', 'argonSharedWithGemini'))


def _catalog_model_key(value):
    # Hermes picker collapses trailing reasoning variants to a family ID.
    return re.sub(r'-(?:none|minimal|low|medium|high|xhigh|max|ultra)$', '', _key(value))


def resolve_focus(groups, model, *, catalog_models=()):
    """Resolve one model against one account's quota receipt, without guessing entitlements.

    ``catalog_models`` must be a successful, current catalog for that exact account.
    An absent group alone is not a negative entitlement statement.
    """
    family = model_family(model)
    result = {'model': model or None, 'family': family, 'pool': None, 'status': 'unknown', 'group': None}
    if family is None:
        return result
    choices = [(group_pool(g), g) for g in (groups or ()) if isinstance(g, dict)]
    matches = [g for pool, g in choices if pool == family]
    if not matches and family == 'argon':
        matches = [g for pool, g in choices if pool == 'gemini' and _argon_shared(g)]
    if catalog_models:
        if _catalog_model_key(model) not in {_catalog_model_key(mid) for mid in catalog_models}:
            return dict(result, status='not_entitled')
    if len(matches) == 1:
        match = matches[0]
        state = 'ok' if any(isinstance(w, dict) and (w.get('disabled') is True or _fraction(w.get('remaining')) is not None
                            or w.get('reset_at')) for w in match.get('windows') or ()) else 'unknown'
        return dict(result, pool=group_pool(match), group=match, status=state)
    return result


def _fraction(value):
    """A real 0..1 fraction, else None. ``0`` is a reading; junk is not 0."""
    if type(value) not in (int, float) or not 0 <= value <= 1:
        return None
    return value


def windows(payload):
    command = payload.get('command') or {}
    if payload.get('status') != 'SUCCESS' or (type(payload.get('num_turns')) is not int or payload['num_turns'] != 0) or command.get('name') != 'usage':
        raise ValueError('not a successful zero-turn /usage receipt')
    groups = []
    data = command.get('data') or {}
    for group in data.get('groups', []):
        name = group.get('name')
        if not isinstance(name, str) or not name.strip():
            continue
        entries = []
        for item in group.get('buckets', []):
            window = item.get('window')
            if not isinstance(window, str) or not window.strip():
                continue
            reset = item.get('reset_time')
            entry = {'window': window.strip(), 'remaining': _fraction(item.get('remaining_fraction')),
                     'reset_at': reset if isinstance(reset, str) and not reset.startswith('1970-01-01') else None}
            if item.get('disabled') is True:
                entry['disabled'] = True
            entries.append(entry)
        projected = {'name': name, 'windows': entries}
        if group.get('kind') in ('argon', 'claude', 'gemini'):
            projected['kind'] = group['kind']
        if _argon_shared(group) or (group_pool(projected) == 'gemini' and _argon_shared(data)):
            projected['argon_shared_with_gemini'] = True
        groups.append(projected)
    if not groups:
        raise ValueError('no reported quota windows')
    return groups
