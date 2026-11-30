# Media, activity and session rules (agy ACP client)

Scope: `acp_client.py` + `media.py` / `activity.py` / `session_instructions.py`, and the `adapter.py`
turn wiring that lets all of them ride the same prompt. Core is NOT changed here.

## Negotiation

`initialize` is the only source of truth. `media.Caps.from_initialize` reads
`agentCapabilities.promptCapabilities` and accepts only a literal `true` (a string `"true"` does
not authorize a block shape).

Measured on `agy acp` 1.5.19: `image: true`, `embeddedContext: true`, `audio: false`,
`_meta.antigravity.systemPrompt.append: true`, HTTP MCP `true` only under `--process-per-session`.

## Provenance — what counts as an attachment

Only a part in THIS turn's own list. Nothing is parsed back out of the chat text (a prompt that
mentions a path, or a content list that arrives as a Python repr, stays prose — core hands the list
and its text parts over separately). Two provenances are trusted: a `data:` URL (bytes, no
filesystem) and an explicit current-turn path that is absolute, exists, resolves inside an approved
root, and lies outside the private subtrees.

Roots are candidates, not permissions: `approved_roots(cwd, None)` includes **only** the session
`cwd` (plus any caller-passed explicit `roots`; `Path.home()`, `tempfile.gettempdir()`, and
`$HERMES_HOME/cache/{images,documents,audio}` are **not** approved by default). **The private
subtrees (`$HERMES_HOME`, `~/.ssh`, `~/.aws`, `~/.gnupg`, `~/.config`, `~/.kube`, `~/.docker`,
`~/.gemini/antigravity-cli`) and credential filenames/suffixes (`.netrc`, `.git-credentials`,
`.pgpass`, `.vault-token`, `.terraformrc`, `*.tfstate`, `*.pem`, `*.key`, etc.) are subtracted
first, before any root may allow a path** — so no `cwd` shape widens the grant: `cwd` being the
profile, inside it, or a parent that contains it all end the same way. An explicit subdir under
`$HERMES_HOME` (never `$HERMES_HOME` itself, `agy-accounts`, or `credentials`) may only be
accessed when passed explicitly in `roots` (e.g. a session-scoped input directory). Files are opened
with `os.O_RDONLY | os.O_NOFOLLOW` and verified by comparing `os.fstat(fd)` `(st_dev, st_ino)` to
eliminate TOCTOU swaps.

Why a staged path is not enough: `cache/images` is one shared cache written by every account and
session, and a path is only a string in this turn's arguments. The folder, the suffix, the final
basename and "it was just written" say nothing about *which* turn received that file, and nothing
in `media.py` can verify it (no session-tagged reference exists to check against). Two accounts on
one profile therefore must not take each other's cache entries. So a private path is refused with
`in a private folder (send bytes)`, and the turn's own bytes are the answer: surfaces inline local
images as `data:` (`agent.image_routing.build_native_content_parts`), which is the verifiable
provenance. Project files beside the work keep working as paths.

A Desktop *document* drop takes the other route, and it is the surface's own: `file.attach` stages
the file in `<profile_home>/attachments` and the submit carries only the `@file:` ref, which the
LOCAL turn entry (`gateway/session_context_refs.turn_references`) expands into the prompt text before
any runtime — so the body arrives in the text block and nothing private is handed to agy to open.
That dir is one per profile (no session in the path), so `attach_file` records each staged path on
the session's live entry (`LiveSession.staged_attachments`) and the ref is refused — as the turn's
user-visible answer — unless THIS session staged it. Unknown ownership refuses too (no live entry, no
session key, or a check that raised): the ref never degrades to an ordinary warning with the private
path attached, and the user copy carries the file name, not the absolute path. Refs to the workspace
are untouched.

| attachment | representation |
|---|---|
| image, png/jpeg/bmp/webp (bytes or approved path) | `image` (`data` base64 + `mimeType`; no file uri) |
| audio (bytes or approved path) | `audio` (`data` base64) |
| text file, `embeddedContext: true` | `resource` (inline text, ≤ 1 MiB, clean decode only) |
| text file, no embedded context / too big / not decodable | `resource_link` (contained file, + note) |
| `application/pdf` | `resource_link` always (never inlined) |
| remote `http(s)` image/file | `resource_link` — never downloaded, + note |

An inline block carries the bytes, so it exposes no path at all. A `resource_link` (and the
`resource` block, which the spec keys by uri) is a **pointer, not read content** — measured on
1.5.19: the CLI does open a contained `file://` uri (a valid PDF link was read and quoted back),
but *we* never read it, and a corrupt file surfaces as the turn's own `INVALID_ARGUMENT`. So every
link is reported as a *notice*, which `chat_turn` prefixes into the reply for the USER
(`[attachments linked, not read: …]`, also returned as `media_notices`); a model-side note rides the
prompt as well.

## Fail closed

An attachment that cannot be carried refuses the turn **before** any `session/new`/`prompt`, with
one short user-facing sentence naming each offender and the fix (the adapter's 300-char error
budget is respected by construction: ≤ 3 examples, clipped names and reasons, hard 288-char cap).

Collected per turn: missing, unreadable, non-regular, out-of-root or private-subtree path, relative
path, non-local `file:` host, non-base64 `data:` URL, unsupported/mislabelled image, `image`/`audio`
prompt the agent never advertised, > 20 attachments, no text and no attachment, and a prompt past
the transport budget.

A file that is merely *degraded in representation* is not a refusal — a link is faithful and the
agent can open it: PDF, remote URL, text file without `embeddedContext`.

## Budget

The prompt is ONE json-rpc line on a stdio pipe and base64 inflates a payload by exactly 4/3, so
`MAX_PROMPT_BYTES` is applied to the **serialized** size in bytes as `json.dumps` really produces
it (`ensure_ascii=False`, so quoting/escaping and UTF-8 are counted, not `len()`), with a 256-byte
envelope reserve and a final re-measure of the whole line before sending. 28 MiB ≈ 21 MiB of image
bytes = two full-size images. Measured against `agy acp` 1.5.19 over the real transport (synthetic
PNGs): 1 MiB → 1.33 MiB frame, turn ok, 5.4 s; 26.7 MiB → ok, 18 s; 40 MiB → ok, 24 s; 53.3 MiB →
ok, 32 s. The wall is latency, not a hard cap.

## Activity

`activity.Projector` consumes `tool_call` / `tool_call_update` / `plan` and yields at most one
`started` per `toolCallId`, `progress` only when the incoming frame actually carries a new
label, and exactly one terminal `completed` (`_plan` and `_focus` state live outside the
200-entry tool eviction map so long turns never lose plan state). `activity.emit` maps those to
`tool_progress_callback` (`tool.started` / `tool.progress` / `tool.completed`),
`tool_start_callback` / `tool_complete_callback` (stable `agy_` ids) and `_touch_activity`
(the liveness clock and durable activity row). Every string is control-stripped,
whitespace-collapsed, token-redacted via `activity.redact_secrets` (`sk-`, `ghp_`, JWTs, `AKIA`/`ASIA`,
`xox[abprs]-`, `ya29.`, `Bearer …`, `Authorization: Basic …`, `scheme://user:pass@`, PEM private key
blocks, `[A-Z0-9_]*(KEY|TOKEN|SECRET|PASSWORD|PASSWD|CREDENTIAL)[A-Z0-9_]*`, `AIza…`, `data:` URLs)
and length-capped; display hooks are guarded.

Updates that arrive before the prompt (during `session/new`) are not reported.

## Session rules

`session_instructions` normalizes operator rules (bounded to 8000 chars) and only uses the AGY
extension, confirmed by the advertisement in `initialize` →
`agentCapabilities._meta.antigravity.systemPrompt.append` (literal `true`):

```json
{"_meta": {"antigravity": {"systemPrompt": {"append": "<rules>"}}}}
```

Rules ride `session/new` and `session/resume` alike while the capability is advertised (the CLI
advertises it, so a resumed session is given them again); a peer without the capability gets them as
fallback text between `session_instructions.FALLBACK_OPEN` / `FALLBACK_CLOSE`, re-texted on a resume
only when the host says the transcript copy is gone (`repeat_rules`). Without rules the payload is
byte-identical to before.

## Wiring status

Done in `adapter.run_turn` (this change):

- Rules ride `system_prompt_append` and session info rides `session_meta`, both chosen by
  introspection (`host_context.call_kwargs`) from this client's signature; once delivered, the page-1
  frozen rules sidecar (`stable_delivered=True`) stays stable to preserve KV cache across turns until
  compaction (`host_context.invalidate_rules`). A peer that declines the capability gets the rules as
  fallback text on that turn (`system_prompt_applied: False`), which the transcript keeps, so it is
  re-texted only after compaction.
- `on_activity` is passed only when the client declares it, wired to `activity.emit`; every frame is
  therefore translated once and deduped by the client's own projector.
- `media` is passed only when the client declares it **and** this turn's user row carried any, read
  with `getattr(request, "media", ())` — the field belongs to core, and nothing is re-parsed out of
  the user's text. A client that does not declare `media` at all **refuses** the attachment turn
  (`delivery_state: not_sent`) instead of sending a text-only prompt that quietly lacks the picture.
- Delivery is recorded, not guessed: the client sets `prompt_sent` at the write (also into a
  caller-owned `delivery` dict), the adapter maps it to `delivery_state`
  (`delivered`/`not_sent`/`unknown`) and advances the handoff watermark only for `delivered`.
  A stop already in when the turn arrives returns before any session, bridge or frame exists; the
  client checks again immediately before the write. Nothing is re-sent automatically.
- A steer agy refuses is reported on the activity clock and in `missed_steer`/`unconfirmed_steer`;
  it is never silently re-queued.
- Both turn-local bridges (`delegation_mcp`, `host_tools_mcp`) are entered on one `ExitStack` and
  their descriptors concatenated into a single `mcpServers` list, so one refused bridge never
  suppresses the other and both are closed on success, refusal and exception.
- A lane that is enabled but cannot be carried leaves one `[host: …]` sentence at the head of the
  prompt; the user's words stay last. A client that predates attachments gets the same treatment.

Core side: `WholeTurnRequest.media` carries THIS row's own non-text parts and
`_whole_turn_user_turn` (`agent/conversation_loop.py`) splits text parts from media parts so native
content lists reach the ACP peer directly instead of stringified paths.
