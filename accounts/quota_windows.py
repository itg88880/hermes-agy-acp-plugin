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
    for group in (command.get('data') or {}).get('groups', []):
        name = group.get('name')
        if not isinstance(name, str) or not name.strip():
            continue
        entries = []
        for item in group.get('buckets', []):
            window = item.get('window')
            if not isinstance(window, str) or not window.strip():
                continue
            reset = item.get('reset_time')
            entries.append({'window': window.strip(), 'remaining': _fraction(item.get('remaining_fraction')),
                            'reset_at': reset if isinstance(reset, str) and not reset.startswith('1970-01-01') else None})
        groups.append({'name': name, 'windows': entries})
    if not groups:
        raise ValueError('no reported quota windows')
    return groups
