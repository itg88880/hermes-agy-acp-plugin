"""Profile-opted-in leaf. Its task workspace and ACP session never come from the prompt."""
from __future__ import annotations

from contextlib import ExitStack

from ..core import acp_client
from ..accounts import catalog
from ..core.adapter import _db_patch_config, _stream_text

# Attribution only. The interactive session resolver must never resume a disposable leaf under a daily login.
STATE_KEY = 'agy_acp_leaf_session'

_INCOMPLETE_NOTES = {
    'max_tokens': 'Incomplete: agy reached the output token limit (max_tokens); the reply above may be truncated.',
    'max_turn_requests': 'Incomplete: agy reached the turn step limit (max_turn_requests); the work above may be unfinished.',
    'refusal': 'Incomplete: agy refused to complete this turn (refusal).',
}


def _incomplete_note(stop_reason: str) -> str:
    return _INCOMPLETE_NOTES.get(
        stop_reason,
        f'Incomplete: agy stopped before completing the turn ({stop_reason}).',
    )


def _settings():
    from hermes_cli.config import load_config_readonly

    config = load_config_readonly()
    entry = (config.get('plugins') or {}).get('entries', {}).get('agy-acp-spike', {})
    return entry if isinstance(entry, dict) else {}


def run_turn(agent, request):
    from gateway.hosted_room_execution_policy import current_room_execution_policy
    from tools.hosted_tool_policy import hosted_tool_refusal

    settings = _settings()
    mode = settings.get('delegated_children')
    if mode is not True and mode != 'workspace':
        return {'error': 'AGY child sessions are disabled in this profile (delegated_children).'}
    if current_room_execution_policy() is not None or hosted_tool_refusal('delegate_task'):
        return {'error': 'The owning session does not permit a local AGY child.'}
    if agent._interrupt_requested:
        return {'interrupted': True, 'stop_reason': 'cancelled'}

    db = getattr(agent, '_session_db', None)

    from . import child_transport, child_worktree

    def link(sid):
        if not isinstance(sid, str) or not sid or len(sid) > 512:
            raise ValueError('Invalid ACP session ID')
        agent._agy_leaf_opened = True
        agent._agy_leaf_session_id = sid
        if db is not None:
            _db_patch_config(db, request.session_id, {STATE_KEY: {
                'session_id': sid, 'parent_session_id': agent._parent_session_id,
                'subagent_id': agent._subagent_id, 'model': request.model,
            }})

    steer = {'unconfirmed': [], 'missed': []}
    try:
        with ExitStack() as task:
            real_model = catalog.real_model(request.model)
            tools = {}
            if mode == 'workspace':
                server, names, permission = task.enter_context(child_worktree.background_workspace(agent, settings))
                cwd, connect = task.enter_context(child_transport.child_workspace(
                    workspace_server=server, workspace_names=names, model=real_model))
                tools = {'mcp_servers': [server], 'on_permission': permission}
            else:
                cwd, connect = task.enter_context(child_transport.child_workspace(model=real_model))
            result = acp_client.chat_turn(
                text=request.text, cwd=cwd, session_id=None, model=real_model,
                connection_factory=connect, on_session=link,
                on_text=lambda text: _stream_text(agent, text), cancelled=lambda: agent._interrupt_requested,
                take_steer=agent._drain_pending_steer,
                on_steer_failure=lambda text, status: steer[status].append(text),
                **tools,  # Only the task-issued workspace descriptor, never inherited MCP/approvals.
            )
        stop_reason = str(result.get('stop_reason') or '')
        err_text = str(result.get('error') or '').strip()
        text = str(result.get('text') or '')
        if stop_reason == 'error' or err_text:
            outcome = {
                'final_response': '',
                'error': err_text or 'AGY child did not finish the turn.',
                'stop_reason': stop_reason or 'error',
                'interrupted': False,
            }
        elif stop_reason and stop_reason not in ('end_turn', 'cancelled'):
            note = _incomplete_note(stop_reason)
            outcome = {
                'final_response': f'{text}\n\n[{note}]' if text.strip() else '',
                'stop_reason': stop_reason,
                'interrupted': False,
                'incomplete': True,
                'error': note,
            }
        else:
            outcome = {
                'final_response': text,
                'stop_reason': stop_reason,
                'interrupted': stop_reason == 'cancelled' or bool(agent._interrupt_requested),
            }
    except InterruptedError:
        outcome = {'interrupted': True, 'stop_reason': 'cancelled'}
    except (child_transport.ChildSetupError, child_worktree.WorkspaceGrantError) as exc:
        outcome = {'error': str(exc)}  # local, operator-facing setup error; no upstream text
    except Exception as exc:
        outcome = {'error': f'AGY child did not finish ({type(exc).__name__}).'}
    return {**outcome, **{key+'_steer': '\n'.join(messages) for key, messages in steer.items() if messages}}
