"""Auto-approve a narrow set of operations on a host-issued task worktree, never on the parent's cwd."""
from contextlib import contextmanager
from contextvars import copy_context
import json
import os
from pathlib import Path
import re
import stat
from threading import Event

from .delegation_transport import open_mcp

WIRE_PREFIX = 'Run mcp_hermes_workspace_'
TOOLS = {'workspace_list': 'read_file', 'workspace_read': 'read_file',
         'workspace_write': 'write_file', 'workspace_test': 'terminal'}
_AUTO_APPROVE_TOOLS = frozenset(TOOLS)


class WorkspaceGrantError(ValueError):
    """An operator-facing workspace policy failure."""


def granted_root(agent):
    from tools.subagent_worktree import _run_git

    info = getattr(agent, '_delegate_worktree_info', None)
    task = getattr(agent, '_subagent_id', None)
    if not isinstance(info, dict) or not isinstance(task, str) or not re.fullmatch(r'[a-zA-Z0-9_-]{1,96}', task):
        raise WorkspaceGrantError('This task has no isolated Git worktree. Enable delegation.worktree_isolation for a local Git project.')
    raw_path = info.get('path') or info.get('worktree_path')
    raw_repo = info.get('repo_root')
    raw_branch = info.get('branch')
    if (not isinstance(raw_path, str) or not raw_path.strip()
            or not isinstance(raw_repo, str) or not raw_repo.strip()
            or not isinstance(raw_branch, str) or not raw_branch.strip()):
        raise WorkspaceGrantError('This task has no isolated Git worktree. Enable delegation.worktree_isolation for a local Git project.')
    name = 'subagent-' + task
    try:
        repo = Path(raw_repo).resolve(strict=True)
        raw_work = Path(raw_path)
        if raw_work.is_symlink() or (repo / '.worktrees').is_symlink():
            raise WorkspaceGrantError('AGY workspace ownership could not be verified.')
        work = raw_work.resolve(strict=True)
        if (work != repo / '.worktrees' / name or not work.is_dir()
                or raw_branch != 'hermes-subagent/' + name or work.stat().st_uid != os.getuid()
                or not stat.S_ISREG((work / '.git').lstat().st_mode)):
            raise WorkspaceGrantError('AGY workspace ownership could not be verified.')
    except WorkspaceGrantError:
        raise
    except OSError:
        raise WorkspaceGrantError('AGY workspace ownership could not be verified.') from None
    # Verify with the repository that created this task, not a .git pointer from the child directory.
    trees = _run_git(['worktree', 'list', '--porcelain', '-z'], str(repo))
    expected = {'worktree ' + str(work), 'branch refs/heads/' + raw_branch}
    if trees.returncode or not any(expected.issubset(row.split('\0')) for row in trees.stdout.split('\0\0')):
        raise WorkspaceGrantError('The allocated AGY worktree is no longer registered under this task.')
    return work


def allowed_tools(agent):
    link = getattr(agent, '_delegate_parent_ref', None)
    parent = link() if callable(link) else None
    if (parent is None or getattr(parent, 'session_id', None) != agent._parent_session_id or agent._interrupt_requested):
        return set()
    return set(getattr(parent, 'valid_tool_names', ()) or ()) & set(getattr(agent, 'valid_tool_names', ()) or ())


def _mcp_tool_args(call):
    raw = call.get('rawInput')
    if raw is None:
        raw = call.get('args')
    if raw is None:
        raw = call.get('arguments')
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except ValueError:
            return None
    return raw if isinstance(raw, dict) else None


def choose_once(params, names):
    call = params.get('toolCall')
    if not isinstance(call, dict):
        return None
    eligible = {name for name in names if name in _AUTO_APPROVE_TOOLS}
    if not eligible:
        return None
    legacy_match = (
        call.get('kind') == 'other'
        and any(call.get('title') == WIRE_PREFIX + name
                and call.get('name') == 'mcp_hermes_workspace_' + name for name in eligible)
    )
    mcp_tool_match = False
    if not legacy_match and call.get('name') == 'mcp_tool':
        args = _mcp_tool_args(call)
        if isinstance(args, dict) and args.get('serverName') == 'hermes_workspace':
            tool_name = args.get('toolName') or args.get('ToolName') or args.get('name') or args.get('tool')
            mcp_tool_match = isinstance(tool_name, str) and tool_name in eligible
    if not (legacy_match or mcp_tool_match):
        return None
    return next((opt['optionId'] for opt in params.get('options', ()) if isinstance(opt, dict)
                 and opt.get('kind') == 'allow_once' and isinstance(opt.get('optionId'), str)), None)


@contextmanager
def background_workspace(agent, settings):
    from .workspace_tools import workspace_service

    root = granted_root(agent)
    capabilities = allowed_tools(agent)
    if 'read_file' not in capabilities:
        raise WorkspaceGrantError('Both parent and child must be allowed to read project files.')
    check = None
    finished = Event()
    if settings.get('child_test_argv') is not None and 'terminal' in capabilities:
        from .workspace_check import make_check

        check = make_check(
            root,
            settings['child_test_argv'],
            cancelled=lambda: finished.is_set() or agent._interrupt_requested,
            sandbox=True,
        )
    with workspace_service(root, allow_read=True, allow_write='write_file' in capabilities,
                           test_callback=check, repo_root=root.parent.parent) as (schemas, handler):
        if set(schemas) - TOOLS.keys():
            raise WorkspaceGrantError('Unexpected AGY workspace tool registered.')
        scope = copy_context()
        def perform(name, args):
            import shlex
            from tools.hosted_tool_policy import hosted_tool_refusal

            required = TOOLS.get(name)
            if (finished.is_set() or not required or name not in schemas or required not in allowed_tools(agent)
                    or hosted_tool_refusal(required)):
                return {'error': 'OUTSIDE_TASK_GRANT'}
            if name == 'workspace_test':
                try:
                    from tools.approval import check_all_command_guards, request_tool_approval
                    from tools.approval_context import _get_approval_mode
                    from tools.terminal_tool import _get_approval_callback

                    mode = str(_get_approval_mode() or 'manual').strip().lower()
                    cb = _get_approval_callback()
                    argv_list = [str(x) for x in (settings.get('child_test_argv') or ())]
                    cmd_str = shlex.join(argv_list) if argv_list else 'workspace_test'
                    if mode == 'manual':
                        decision = request_tool_approval(
                            'agy-workspace/test',
                            f'AGY subagent wants to run workspace_test: {cmd_str}',
                            approval_callback=cb,
                        )
                    else:
                        decision = check_all_command_guards(cmd_str, 'local', approval_callback=cb)
                except Exception:
                    return {'error': 'NOT_APPROVED'}
                if not isinstance(decision, dict) or not decision.get('approved'):
                    return {'error': 'NOT_APPROVED'}
            return handler(name, args)
        with open_mcp(schemas, lambda name,args: scope.copy().run(perform,name,args), name='hermes_workspace') as server:
            try:
                yield server, frozenset(schemas), lambda params: choose_once(params, schemas)
            finally:
                finished.set()
