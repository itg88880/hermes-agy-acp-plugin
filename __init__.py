"""Antigravity CLI (``agy acp``) as a whole-turn provider.

The CLI speaks ACP over stdio: one ``session/prompt`` IS the turn — agy runs its own tools and
asks its own permissions. It therefore has no OpenAI request shape, and Hermes hands it the
whole turn through the generic whole-turn registry (``agent/turn_runtime_registry.py``) instead of
the per-completion ACP text bridge. Nothing host-side is sent to it: no system prompt, no tool
schemas, no memory injection. Its replies are streamed to the chat surface and persisted as normal
assistant rows, so a session reads the same in the transcript either way.

Its model catalog is the CLI's own (``catalog.py``): the picker lists it as its own provider
group, a picked id is forwarded to that session (``session/set_model``), and the provider
identity survives a slug another provider also serves.
"""

from providers import register_provider
from providers.base import ProviderProfile

# Import and validate all core plugin modules BEFORE activating host-level shims so a broken
# plugin update fails fast without leaving half-applied patches on the host process.
from .accounts import catalog
from .core import host_context, native_usage
from .core.adapter import run_turn
from .subagents.child_sessions import run_turn as run_child_turn
from .core.native_compact import compact as native_compact
from .core import host_shim

for _required_name, _required_obj in (
    ("catalog", catalog),
    ("host_context", host_context),
    ("native_usage", native_usage),
    ("run_turn", run_turn),
    ("run_child_turn", run_child_turn),
    ("native_compact", native_compact),
    ("host_shim", host_shim),
):
    if _required_obj is None:
        raise ImportError(f"agy-acp-spike core symbol {_required_name!r} failed validation")
if not (callable(run_turn) and callable(run_child_turn) and callable(native_compact)):
    raise ImportError("agy-acp-spike core entrypoints must be callable")

host_shim.install()

from agent.turn_runtime_registry import register_native_compactor, register_whole_turn_runtime

#: The api_mode this plugin owns. Declared on the profile so runtime resolution keeps it (see
#: ``hermes_cli/runtime_provider_backends._external_process_api_mode``) and registered below so the
#: conversation loop can dispatch on it.
API_MODE = "acp_agent"


class AgyAcpProfile(ProviderProfile):
    """Antigravity CLI over ACP. Keyless: the CLI owns its own sign-in."""

    picker_opt_in_package = "agy-acp-spike"

    def requires_delegated_worktree(self) -> bool:
        from .subagents.child_sessions import _settings
        return _settings().get('delegated_children') == 'workspace'

    def fetch_models(self, **_kwargs) -> list[str] | None:
        """The CLI's own catalog, read locally: no ``/models`` endpoint, no HTTP probe.

        None (CLI missing or wedged) leaves the curated ``fallback_models`` in place.
        """
        return catalog.models()

    def scoped_catalog(self, session_ctx=None, *, force_refresh: bool = False, non_blocking: bool = False):
        """Optional host hook: ``(ids, scope)`` for ONE chat's persisted AGY binding.

        ``session_ctx`` is ``{'agent': <live agent or None>, 'session_id': <id>, 'state': <the
        session row's model_config, already read by the authorized host, or None if unreadable>}``.
        The binding is always the session's OWN persisted state — never a client-supplied account
        — so a chat bound to another account never lists the default account's models. ``ids`` is
        ``None`` when the binding is unknown (or when ``non_blocking`` hits a cold cache); the
        caller then keeps the ``agy`` floor and still shows ``scope['note']``.
        """
        from .core.adapter import _read_state

        ctx = session_ctx if isinstance(session_ctx, dict) else {}
        session_id = str(ctx.get("session_id") or "").strip()
        agent = ctx.get("agent")
        cache_only = bool(non_blocking or ctx.get("non_blocking")) and not force_refresh
        state = ctx.get("state", {})
        if session_id and (not isinstance(state, dict) or ("state" not in ctx and agent is None)):
            state = catalog.UNKNOWN_STATE
        elif session_id and agent is not None and not (catalog.STATE_KEY in state or "session_id" in state):
            try:
                state = _read_state(agent, session_id, strict=True) or state
            except Exception:
                state = catalog.UNKNOWN_STATE
        # NOTE: the ``session_id`` key stays the AGY handle id (``session_route``'s contract, and
        # what makes a chat "bound"). A chat that never ran AGY has no handle, so it must fall to
        # the default route — do NOT fabricate the Hermes id here.
        return catalog.scoped_listing(state, force_refresh=force_refresh, non_blocking=cache_only)

    def fetch_account_usage(self, *, base_url=None, api_key=None):
        from .accounts import quota_usage
        return quota_usage.fetch_account_usage()

    def picker_usage_note(self, snapshot, existing_warning=None):
        from .accounts import quota_usage
        return quota_usage.format_picker_usage_note(snapshot, existing_warning)

    def invalidate_catalog_cache(self) -> None:
        catalog.invalidate()
        from .accounts import quota_usage
        quota_usage.invalidate()

    def external_auth_evidence(self):
        # Seeing the executable is sufficient to offer the group, not evidence of a Google login.
        return False, None


agy_acp = AgyAcpProfile(
    name="agy-acp",
    aliases=("antigravity-native",),  # keep the existing antigravity HTTP provider independently addressable
    api_mode=API_MODE,
    auth_type="external_process",
    env_vars=(),  # the CLI's login, never an API key
    base_url="process://agy-acp",
    display_name="Antigravity (agy ACP)",
    description="Antigravity CLI — whole-turn ACP session, the CLI runs its own tools",
    # A native picker group of its own: it holds no credential pool row, so the overlay is what the
    # shared picker lists process rows through.
    provider_overlay={"auth_type": "external_process", "transport": API_MODE,
                      "base_url_override": "process://agy-acp", "base_url_env_var": ""},
    supports_health_check=False,
    supports_model_listing=True,  # implemented locally by fetch_models, not by an HTTP endpoint
    # Only hides the entire dial on fixed models; active families use the stock Hermes effort menu.
    model_capabilities={model: {"supports_reasoning": False} for model in catalog.FIXED_MODELS},
    # ``agy`` is the historical pre-picker value, not a CLI id: it resolves to the default model and
    # the adapter forwards nothing for it. Real ids are the curated floor below.
    fallback_models=("agy",),
    # Only a live CLI listing (or the host's cache of it) advertises concrete model IDs.
    picker_catalog=lambda force_refresh: catalog.models(force_refresh=force_refresh),
    process_command="~/.gemini/bin/agy",
    process_args=("acp",),
)

register_provider(agy_acp)
register_whole_turn_runtime(API_MODE, run_turn, provider="agy-acp", child_runner=run_child_turn)
# Native /compact: a human /compress on this provider compacts the SAME agy session, never a
# local summary of the transcript mirror. Registration also flips every automatic ML AI Code
# compression pass for this mode to stand down (agent.turn_runtime_registry.native_compaction_owned).
register_native_compactor(API_MODE, native_compact, provider="agy-acp")
