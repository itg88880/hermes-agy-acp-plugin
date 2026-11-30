"""Profile-opted-in leaf. Its task workspace and ACP session never come from the prompt."""
from __future__ import annotations

from contextlib import ExitStack
import inspect

from ..core import acp_client
from ..accounts import catalog
from ..core.adapter import _db_get_config, _db_patch_config, _stream_text

# Attribution only. The interactive session resolver must never resume a disposable leaf under a daily login.
STATE_KEY = 'agy_acp_leaf_session'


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
    prior_state = _db_get_config(db, request.session_id, STATE_KEY) if db is not None and request.session_id else None
    prior_sid = str(prior_state.get('session_id') or '').strip() if isinstance(prior_state, dict) else ''
    if not prior_sid:
        prior_sid = str(getattr(agent, '_agy_leaf_session_id', '') or '').strip()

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
            ws_extra = {}
            if prior_sid:
                try:
                    if 'session_id' in inspect.signature(child_transport.child_workspace).parameters:
                        ws_extra['session_id'] = prior_sid
                except (TypeError, ValueError):
                    pass
            tools = {}
            if mode == 'workspace':
                server, names, permission = task.enter_context(child_worktree.background_workspace(agent, settings))
                cwd, connect = task.enter_context(child_transport.child_workspace(
                    workspace_server=server, workspace_names=names, **ws_extra))
                tools = {'mcp_servers': [server], 'on_permission': permission}
            else:
                cwd, connect = task.enter_context(child_transport.child_workspace(**ws_extra))
            result = acp_client.chat_turn(
                text=request.text, cwd=cwd, session_id=prior_sid or None, model=catalog.real_model(request.model),
                connection_factory=connect, on_session=link,
                on_text=lambda text: _stream_text(agent, text), cancelled=lambda: agent._interrupt_requested,
                take_steer=agent._drain_pending_steer,
                on_steer_failure=lambda text, status: steer[status].append(text),
                **tools,  # Only the task-issued workspace descriptor, never inherited MCP/approvals.
            )
        outcome = {'final_response': result['text'], 'stop_reason': result['stop_reason'],
                   'interrupted': result['stop_reason'] == 'cancelled' or bool(agent._interrupt_requested)}
    except InterruptedError:
        outcome = {'interrupted': True, 'stop_reason': 'cancelled'}
    except (child_transport.ChildSetupError, child_worktree.WorkspaceGrantError) as exc:
        outcome = {'error': str(exc)}  # local, operator-facing setup error; no upstream text
    except Exception as exc:
        outcome = {'error': f'AGY child did not finish ({type(exc).__name__}).'}
    return {**outcome, **{key+'_steer': '\n'.join(messages) for key, messages in steer.items() if messages}}
