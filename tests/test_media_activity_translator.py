"""Regression tests for Worker C fixes: media, activity, thought_translator, host_context, and adapter."""
from __future__ import annotations

from contextlib import nullcontext
import importlib
import json
import os
from pathlib import Path
import sys
import tempfile
import threading
import time
import types
import unittest
from unittest import mock

PLUGIN_DIR = Path(__file__).resolve().parents[1]
PKG_NAME = "agy_acp_spike_testpkg"

if PKG_NAME not in sys.modules:
    pkg = types.ModuleType(PKG_NAME)
    pkg.__path__ = [str(PLUGIN_DIR)]
    sys.modules[PKG_NAME] = pkg


def _load(mod_path: str):
    return importlib.import_module(f"{PKG_NAME}.{mod_path}")


class _FakeDB:
    def __init__(self, rows: dict[str, dict] | None = None):
        self.rows: dict[str, dict] = {k: dict(v) for k, v in (rows or {}).items()}

    def get_session_model_config_value(self, session_id: str, key: str):
        val = self.rows.get(session_id, {}).get(key)
        return dict(val) if isinstance(val, dict) else val

    def patch_session_model_config(self, session_id: str, patch: dict):
        bucket = self.rows.setdefault(session_id, {})
        for k, v in patch.items():
            bucket[k] = dict(v) if isinstance(v, dict) else v


class MediaTests(unittest.TestCase):
    def setUp(self):
        self.media = _load("features.media")
        self.adapter = _load("core.adapter")
        self.acp_client = _load("core.acp_client")
        self.account_runtime = _load("accounts.account_runtime")
        self.host_tools = _load("core.host_tools")
        self.host_context = _load("core.host_context")

    def test_m1_data_url_display_never_leaks_base64_and_note_prefix_by_type(self):
        fake_b64 = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII="
        data_url = f"data:image/png;base64,{fake_b64}"
        caps_no_img = self.media.Caps(image=False, audio=False, embedded=True, advertised=True)

        # Unsupported image with text -> skipped notice must say "inline image", never base64 tail
        blocks, notices = self.media.build_prompt(
            "describe",
            [{"type": "image_url", "image_url": {"url": data_url}}],
            caps_no_img,
            cwd=str(PLUGIN_DIR),
        )
        self.assertEqual(notices, ("inline image (skipped: agy takes no image prompts)",))
        text_joined = "\n".join(str(b.get("text") or "") for b in blocks if b.get("type") == "text")
        self.assertIn("inline image", text_joined)
        self.assertNotIn("CYII", text_joined)
        self.assertNotIn(fake_b64[-12:], text_joined)

        # Unsupported image alone -> refusal error must also hide base64
        with self.assertRaises(self.media.MediaRejected) as ctx:
            self.media.build_prompt(
                "",
                [{"type": "image_url", "image_url": {"url": data_url}}],
                caps_no_img,
                cwd=str(PLUGIN_DIR),
            )
        self.assertIn("inline image", str(ctx.exception))
        self.assertNotIn("CYII", str(ctx.exception))

        # NOTE_PREFIX must not label documents/PDFs as "[Image omitted: "
        self.assertEqual(self.media.NOTE_PREFIX, "[Attachment omitted: ")
        tmp_base = "/tmp" if Path("/tmp").is_dir() else None
        with tempfile.TemporaryDirectory(dir=tmp_base) as td:
            base = Path(td).resolve()
            fake_home = base / "home"
            fake_hermes = fake_home / ".hermes"
            root = base / "project"
            for d in (fake_home, fake_hermes, root):
                d.mkdir(parents=True)
            pdf = root / "report.pdf"
            pdf.write_bytes(b"%PDF-1.4\n")
            with (
                mock.patch("pathlib.Path.home", return_value=fake_home),
                mock.patch.object(self.media, "_home", return_value=fake_hermes),
            ):
                blocks_pdf, notices_pdf = self.media.build_prompt(
                    "check", [{"type": "file", "path": str(pdf)}], caps_no_img, cwd=str(root)
                )
            self.assertEqual(notices_pdf, ("report.pdf (linked, not read)",))
            note_texts = [b["text"] for b in blocks_pdf if b.get("type") == "text" and b["text"] != "check"]
            self.assertEqual(len(note_texts), 1)
            self.assertTrue(note_texts[0].startswith("[Attachment omitted: "))
            self.assertNotIn("[Image omitted:", note_texts[0])

    def test_m2_remote_image_and_audio_links_without_caps_and_with_notices(self):
        caps_none = self.media.Caps(image=False, audio=False, embedded=False, advertised=True)
        blocks, notices = self.media.build_prompt(
            "inspect",
            [
                {"type": "image_url", "image_url": {"url": "https://example.invalid/pic.png"}},
                {"type": "audio", "url": "https://example.invalid/clip.mp3"},
                {"type": "file", "url": "https://example.invalid/spec.txt"},
            ],
            caps_none,
            cwd=str(PLUGIN_DIR),
        )
        link_uris = [b["uri"] for b in blocks if b.get("type") == "resource_link"]
        self.assertEqual(
            link_uris,
            [
                "https://example.invalid/pic.png",
                "https://example.invalid/clip.mp3",
                "https://example.invalid/spec.txt",
            ],
        )
        self.assertEqual(len(notices), 3)
        self.assertTrue(all("linked, not read" in n for n in notices))
        notes = [b["text"] for b in blocks if b.get("type") == "text" and b["text"] != "inspect"]
        self.assertTrue(any(n.startswith("[Image omitted:") for n in notes))
        self.assertTrue(any(n.startswith("[Audio omitted:") for n in notes))
        self.assertTrue(any(n.startswith("[Attachment omitted:") for n in notes))

    def test_m3_oversized_local_text_degrades_to_resource_link_with_notice(self):
        caps = self.media.Caps(image=True, audio=False, embedded=True, advertised=True)
        tmp_base = "/tmp" if Path("/tmp").is_dir() else None
        with tempfile.TemporaryDirectory(dir=tmp_base) as td:
            base = Path(td).resolve()
            fake_home = base / "home"
            fake_hermes = fake_home / ".hermes"
            root = base / "project"
            for d in (fake_home, fake_hermes, root):
                d.mkdir(parents=True)
            big = root / "huge.txt"
            big.write_bytes(b"a" * (self.media.MAX_TEXT_BYTES + 1))
            with (
                mock.patch("pathlib.Path.home", return_value=fake_home),
                mock.patch.object(self.media, "_home", return_value=fake_hermes),
            ):
                blocks, notices = self.media.build_prompt(
                    "read this", [{"type": "file", "path": str(big)}], caps, cwd=str(root)
                )
            links = [b for b in blocks if b.get("type") == "resource_link"]
            self.assertEqual(len(links), 1)
            self.assertEqual(links[0]["uri"], big.as_uri())
            self.assertEqual(len(notices), 1)
            self.assertIn("huge.txt", notices[0])
            self.assertIn("4 MiB", notices[0])
            self.assertFalse(any(b.get("type") == "resource" for b in blocks))

    def test_adapter_exposes_media_notices_and_partial_delivery_state(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = _FakeDB()
            agent = types.SimpleNamespace(
                _session_db=db,
                provider="agy-acp",
                session_id="hs-media",
                _interrupt_requested=False,
                _fire_stream_delta=lambda _t: None,
            )
            req = types.SimpleNamespace(
                session_id="hs-media",
                cwd=tmp,
                model="agy",
                text="hello",
                media=(),
                context=types.SimpleNamespace(
                    profile_home=tmp, history=(), current_row_id="r1", turn_memory="", user_id="u1"
                ),
            )

            def run_with_result(chat_res):
                with (
                    mock.patch.dict(os.environ, {"HERMES_HOME": tmp}),
                    mock.patch.object(self.adapter, "_resolve_binary", return_value="/bin/agy"),
                    mock.patch.object(self.account_runtime, "route_for_turn", return_value=("system", None)),
                    mock.patch.object(self.host_tools, "_settings", return_value=(None, {}, False)),
                    mock.patch.object(self.host_tools, "host_tools_mcp", lambda a, r: nullcontext([])),
                    mock.patch.object(self.acp_client, "chat_turn", return_value=chat_res),
                ):
                    return self.adapter.run_turn(agent, req)

            # 1. Normal path without notices stays completely untouched
            clean = run_with_result({
                "session_id": "agy-m1",
                "text": "Normal reply.",
                "stop_reason": "end_turn",
                "prompt_sent": True,
                "media_notices": (),
            })
            self.assertEqual(clean["final_response"], "Normal reply.")
            self.assertEqual(clean["delivery_state"], "delivered")
            self.assertNotIn("media_notices", clean)

            # 2. Linked-only notice exposes banner & metadata, keeps delivered
            linked = run_with_result({
                "session_id": "agy-m1",
                "text": "Read link.",
                "stop_reason": "end_turn",
                "prompt_sent": True,
                "media_notices": ("spec.txt (linked, not read)",),
            })
            self.assertEqual(linked["media_notices"], ["spec.txt (linked, not read)"])
            self.assertIn("spec.txt (linked, not read)", linked["final_response"])
            self.assertIn("Read link.", linked["final_response"])
            self.assertEqual(linked["delivery_state"], "delivered")

            # 3. Skipped attachment notice exposes banner even with empty text and marks delivery_state="partial"
            skipped = run_with_result({
                "session_id": "agy-m1",
                "text": "",
                "stop_reason": "end_turn",
                "prompt_sent": True,
                "media_notices": ("inline image (skipped: agy takes no image prompts)",),
            })
            self.assertEqual(skipped["media_notices"], ["inline image (skipped: agy takes no image prompts)"])
            self.assertIn("inline image (skipped: agy takes no image prompts)", skipped["final_response"])
            self.assertEqual(skipped["delivery_state"], "partial")


class ActivityTests(unittest.TestCase):
    def setUp(self):
        self.activity = _load("features.activity")
        self.adapter = _load("core.adapter")
        self.acp_client = _load("core.acp_client")
        self.account_runtime = _load("accounts.account_runtime")
        self.host_tools = _load("core.host_tools")

    def test_a1_projector_dedupes_past_eviction_and_adapter_records_past_200_with_truncation_notice(self):
        proj = self.activity.Projector()
        # Evict past MAX_TRACKED_CALLS (using patched small cap so test stays fast, and also check default >= 1000)
        self.assertGreaterEqual(self.activity.MAX_TRACKED_CALLS, 1000)
        with mock.patch.object(self.activity, "MAX_TRACKED_CALLS", 5):
            # Tool 0 starts and closes
            a0 = proj.feed({"sessionUpdate": "tool_call", "toolCallId": "c0", "kind": "read", "title": "f0"})
            self.assertEqual([a.phase for a in a0], ["started"])
            c0 = proj.feed({"sessionUpdate": "tool_call_update", "toolCallId": "c0", "status": "completed"})
            self.assertEqual([a.phase for a in c0], ["completed"])
            # Tool 1 starts without closing yet
            proj.feed({"sessionUpdate": "tool_call", "toolCallId": "c1", "kind": "read", "title": "f1"})
            # Feed 6 more tools so c0 and c1 are evicted from proj.calls
            for i in range(2, 8):
                proj.feed({"sessionUpdate": "tool_call", "toolCallId": f"c{i}", "kind": "read", "title": f"f{i}", "status": "completed"})
            self.assertLessEqual(len(proj.calls), 5)
            # Duplicate completed frame for evicted closed c0 -> MUST emit NOTHING (no double started!)
            self.assertEqual(
                proj.feed({"sessionUpdate": "tool_call_update", "toolCallId": "c0", "status": "completed"}),
                [],
            )
            # Late completed frame for evicted open c1 -> emits completed ONCE without re-emitting started
            c1_done = proj.feed({"sessionUpdate": "tool_call_update", "toolCallId": "c1", "status": "completed"})
            self.assertEqual([a.phase for a in c1_done], ["completed"])
            # Subsequent duplicate for c1 -> empty
            self.assertEqual(
                proj.feed({"sessionUpdate": "tool_call_update", "toolCallId": "c1", "status": "completed"}),
                [],
            )

        # Adapter keeps >200 tools (e.g. 215) in projected_messages without silent drop, and reports truncation past cap
        with tempfile.TemporaryDirectory() as tmp:
            db = _FakeDB()
            agent = types.SimpleNamespace(
                _session_db=db, provider="agy-acp", session_id="hs-a1",
                _interrupt_requested=False, _fire_stream_delta=lambda _t: None,
            )
            req = types.SimpleNamespace(
                session_id="hs-a1", cwd=tmp, model="agy", text="many tools", media=(),
                context=types.SimpleNamespace(profile_home=tmp, history=(), current_row_id="r1", turn_memory="", user_id="u1"),
            )

            def emit_tools(count: int):
                def _chat_turn(**kwargs):
                    on_act = kwargs["on_activity"]
                    for i in range(count):
                        cid = f"agy_c{i}"
                        on_act(self.activity.Activity(phase="started", name="read_file", preview=f"p{i}", call_id=cid, args={"path": f"p{i}"}))
                        on_act(self.activity.Activity(phase="completed", name="read_file", preview=f"p{i}", status="completed", call_id=cid, result="ok"))
                    return {"session_id": "agy-a1", "text": "done", "stop_reason": "end_turn", "prompt_sent": True}
                return _chat_turn

            with (
                mock.patch.dict(os.environ, {"HERMES_HOME": tmp}),
                mock.patch.object(self.adapter, "_resolve_binary", return_value="/bin/agy"),
                mock.patch.object(self.account_runtime, "route_for_turn", return_value=("system", None)),
                mock.patch.object(self.host_tools, "_settings", return_value=(None, {}, False)),
                mock.patch.object(self.host_tools, "host_tools_mcp", lambda a, r: nullcontext([])),
                mock.patch.object(self.acp_client, "chat_turn", side_effect=emit_tools(215)),
            ):
                res215 = self.adapter.run_turn(agent, req)
            tool_rows = [m for m in res215["projected_messages"] if m.get("role") == "tool"]
            self.assertEqual(len(tool_rows), 215)
            self.assertNotIn("truncated_tools", res215)

            with (
                mock.patch.dict(os.environ, {"HERMES_HOME": tmp}),
                mock.patch.object(self.adapter, "_MAX_RECORDED_TOOLS", 10),
                mock.patch.object(self.adapter, "_resolve_binary", return_value="/bin/agy"),
                mock.patch.object(self.account_runtime, "route_for_turn", return_value=("system", None)),
                mock.patch.object(self.host_tools, "_settings", return_value=(None, {}, False)),
                mock.patch.object(self.host_tools, "host_tools_mcp", lambda a, r: nullcontext([])),
                mock.patch.object(self.acp_client, "chat_turn", side_effect=emit_tools(13)),
            ):
                res_cap = self.adapter.run_turn(agent, req)
            self.assertEqual(res_cap["truncated_tools"], 3)
            self.assertIn("3 additional tool call(s) omitted", res_cap["projected_messages"][-1]["content"])

    def test_a2_terminal_failure_preserves_exit_code_and_cancelled_is_terminal(self):
        from agent.display import _detect_tool_failure

        self.assertIn("cancelled", self.activity.TERMINAL_STATUSES)
        proj = self.activity.Projector()

        # 1. Terminal failed with exitCode: 7 preserves exit_code=7 and output
        proj.feed({"sessionUpdate": "tool_call", "toolCallId": "t1", "kind": "execute", "name": "run_command", "rawInput": {"command": "false"}})
        done_fail = proj.feed({
            "sessionUpdate": "tool_call_update", "toolCallId": "t1", "kind": "execute",
            "status": "failed", "rawOutput": {"output": "boom", "exitCode": 7},
        })
        self.assertEqual(len(done_fail), 1)
        self.assertTrue(done_fail[0].error)
        parsed_fail = json.loads(done_fail[0].result)
        self.assertFalse(parsed_fail["success"])
        self.assertEqual(parsed_fail["exit_code"], 7)
        self.assertEqual(parsed_fail["output"], "boom")
        is_fail, _ = _detect_tool_failure("terminal", done_fail[0].result)
        self.assertTrue(is_fail)

        # 2. Terminal failed without explicit exitCode gets non-zero exit_code so host _detect_tool_failure detects failure
        proj.feed({"sessionUpdate": "tool_call", "toolCallId": "t2", "kind": "execute", "name": "run_command", "rawInput": {"command": "bad"}})
        done_fail_no_code = proj.feed({
            "sessionUpdate": "tool_call_update", "toolCallId": "t2", "kind": "execute",
            "status": "failed", "rawOutput": "ordinary failure",
        })
        parsed_no_code = json.loads(done_fail_no_code[0].result)
        self.assertNotEqual(parsed_no_code["exit_code"], 0)
        is_fail2, _ = _detect_tool_failure("terminal", done_fail_no_code[0].result)
        self.assertTrue(is_fail2)

        # 3. Cancelled tool triggers tool_complete_callback & carries explicit cancelled terminal state
        completes = []
        progresses = []
        fake_agent = types.SimpleNamespace(
            tool_progress_callback=lambda *a, **kw: progresses.append((a, kw)),
            tool_start_callback=lambda *a: None,
            tool_complete_callback=lambda cid, name, args, res: completes.append((cid, name, res)),
            _touch_activity=lambda _d: None,
        )
        for act in proj.feed({"sessionUpdate": "tool_call", "toolCallId": "t3", "kind": "execute", "name": "run_command", "rawInput": {"command": "sleep 99"}}):
            self.activity.emit(fake_agent, act)
        done_cancel = proj.feed({"sessionUpdate": "tool_call_update", "toolCallId": "t3", "kind": "execute", "status": "cancelled"})
        self.assertEqual([a.phase for a in done_cancel], ["completed"])
        self.assertEqual(done_cancel[0].status, "cancelled")
        self.assertTrue(done_cancel[0].error)
        for act in done_cancel:
            self.activity.emit(fake_agent, act)
        self.assertEqual(len(completes), 1)
        parsed_cancel = json.loads(completes[0][2])
        self.assertEqual(parsed_cancel["status"], "cancelled")
        self.assertTrue(parsed_cancel["cancelled"])
        self.assertFalse(parsed_cancel["success"])
        self.assertNotEqual(parsed_cancel["exit_code"], 0)
        self.assertTrue(any(a[0] == "tool.completed" and kw.get("is_error") is True for a, kw in progresses))
        # Duplicate cancelled frame is ignored
        self.assertEqual(proj.feed({"sessionUpdate": "tool_call_update", "toolCallId": "t3", "status": "cancelled"}), [])


class ThoughtTranslatorTests(unittest.TestCase):
    def setUp(self):
        self.tt = _load("features.thought_translator")

    def test_t1_flush_waits_for_callbacks_and_preserves_strict_seq_order(self):
        emitted: list[str] = []
        first_entered = threading.Event()
        release_first = threading.Event()
        second_trans_done = threading.Event()

        def slow_emit(piece: str) -> None:
            if piece.startswith("甲"):
                first_entered.set()
                release_first.wait(timeout=2.0)
            emitted.append(piece)

        def fake_translate(text: str, **_kw) -> str:
            if "First" in text:
                return "甲\n\n"
            second_trans_done.set()
            return "乙\n\n"

        with mock.patch.object(self.tt, "translate_text", side_effect=fake_translate):
            st = self.tt.StreamingThoughtTranslator(slow_emit, engine="google-gtx", max_inflight=3)
            st.feed("First paragraph.\n\n")
            self.assertTrue(first_entered.wait(timeout=2.0))
            st.feed("Second paragraph.\n\n")
            self.assertTrue(second_trans_done.wait(timeout=2.0))
            # Release gate after a short delay while flush() is waiting
            flush_done = threading.Event()

            def _do_flush():
                st.flush(wait=True, timeout=2.0)
                flush_done.set()

            t = threading.Thread(target=_do_flush)
            t.start()
            time.sleep(0.05)
            # flush() must NOT have returned while seq 0 callback is still blocked!
            self.assertFalse(flush_done.is_set())
            self.assertEqual(emitted, [])
            release_first.set()
            self.assertTrue(flush_done.wait(timeout=2.0))
            t.join(timeout=2.0)

        self.assertEqual(emitted, ["甲\n\n", "乙\n\n"])

    def test_t2_stream_split_does_not_break_blank_lines_inside_fences(self):
        sample = (
            "Start of the code.\n\n"
            "```text\n"
            "sample block line one\n\n"
            "sample block line two\n"
            "```\n\n"
            "Finish the note."
        )
        # Split 1: after "Start of the code.\n\n"
        cut1 = self.tt._find_stream_split(sample, first_chunk=True)
        self.assertEqual(sample[:cut1], "Start of the code.\n\n")
        rem1 = sample[cut1:]
        # Split 2: must NOT split at the blank line inside ```text ... ```!
        cut2 = self.tt._find_stream_split(rem1, first_chunk=False)
        self.assertEqual(
            rem1[:cut2],
            "```text\nsample block line one\n\nsample block line two\n```\n\n",
        )
        self.assertEqual(rem1[cut2:], "Finish the note.")

        # Also check ~~~ tilde fence
        tilde = "~~~python\na = 1\n\nb = 2\n~~~\n\nAfter."
        cut_t = self.tt._find_stream_split(tilde, first_chunk=False)
        self.assertEqual(tilde[:cut_t], "~~~python\na = 1\n\nb = 2\n~~~\n\n")

        # End-to-end StreamingThoughtTranslator keeps fenced block intact when translating chunks
        dispatched: list[str] = []
        emitted: list[str] = []

        def fake_batch(items, **_kw):
            dispatched.extend(items)
            return [item.replace("Start of the code.", "代码开始。").replace("Finish the note.", "完成笔记。") for item in items]

        with mock.patch.object(self.tt, "translate_batch", side_effect=fake_batch):
            st = self.tt.StreamingThoughtTranslator(emitted.append, engine="google-gtx")
            for ch in (
                "Start of the code.\n\n```text\nsample block ",
                "line one\n\nsample block line two\n```\n\nFinish the note.",
            ):
                st.feed(ch)
            st.close()
        out = "".join(emitted)
        self.assertIn("```text\nsample block line one\n\nsample block line two\n```", out)
        # Ensure the internal fence line was never sent unwrapped as bare prose
        self.assertFalse(any(d.strip() == "sample block line two" for d in dispatched))


class ContextAndAdapterRegressionTests(unittest.TestCase):
    def setUp(self):
        self.adapter = _load("core.adapter")
        self.acp_client = _load("core.acp_client")
        self.host_context = _load("core.host_context")
        self.host_tools = _load("core.host_tools")
        self.account_runtime = _load("accounts.account_runtime")
        self.subagent_watch = _load("subagents.subagent_watch")

    def test_no_append_peer_keeps_stable_delivered_across_turns_without_reinject(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = _FakeDB()
            agent = types.SimpleNamespace(
                _session_db=db, provider="agy-acp", session_id="hs-rules",
                _interrupt_requested=False, _fire_stream_delta=lambda _t: None,
            )
            seen_calls: list[dict] = []
            session_instructions = _load("core.session_instructions")
            turn_idx = [0]
            no_append_hello = {"agentCapabilities": {"promptCapabilities": {"image": True}}}

            def fake_chat_turn(**kwargs):
                turn_idx[0] += 1
                instructions = kwargs.get("system_prompt_append") or ""
                mode = session_instructions.mode(
                    no_append_hello,
                    instructions,
                    resuming=bool(kwargs.get("session_id")),
                    repeat_text=bool(kwargs.get("repeat_rules")),
                )
                seen_calls.append({
                    "mode": mode,
                    "repeat_rules": bool(kwargs.get("repeat_rules")),
                    "has_append": "MY_STATIC_RULE" in instructions,
                    "text": kwargs["text"],
                })
                kwargs["on_session"]("agy-r1")
                return {
                    "session_id": "agy-r1",
                    "text": f"reply-{turn_idx[0]}",
                    "stop_reason": "end_turn",
                    "instructions": mode,
                    "prompt_sent": True,
                }

            with (
                mock.patch.dict(os.environ, {"HERMES_HOME": tmp}),
                mock.patch.object(self.adapter, "_resolve_binary", return_value="/bin/agy"),
                mock.patch.object(self.account_runtime, "route_for_turn", return_value=("acc-1", Path(tmp))),
                mock.patch.object(self.host_tools, "_settings", return_value=(None, {}, False)),
                mock.patch.object(self.host_tools, "host_tools_mcp", lambda a, r: nullcontext([])),
                mock.patch.object(self.host_context, "_global_gemini_rules", return_value=("MY_STATIC_RULE", None)),
                mock.patch.object(self.host_context, "_core_memory", return_value=("", None)),
                mock.patch.object(self.acp_client, "chat_turn", side_effect=fake_chat_turn),
            ):
                for n in range(1, 5):
                    req = types.SimpleNamespace(
                        session_id="hs-rules", cwd=tmp, model="agy", text=f"msg-{n}", media=(),
                        context=types.SimpleNamespace(
                            profile_home=tmp, history=(), current_row_id=f"r{n}", turn_memory="", user_id="u1"
                        ),
                    )
                    self.adapter.run_turn(agent, req)
                    wm = self.host_context.read_watermark(agent, "hs-rules")
                    self.assertTrue(wm.get("stable_delivered"), f"turn {n} must keep stable_delivered=True")

                self.assertEqual([c["mode"] for c in seen_calls], ["text", "none", "none", "none"])
                self.assertEqual([c["repeat_rules"] for c in seen_calls], [False, False, False, False])
                self.assertTrue(seen_calls[0]["has_append"])
                # Compaction invalidation flips stable_delivered=False -> Turn 5 re-delivers once ("text"), Turn 6 is "none"
                self.host_context.invalidate_rules(agent, "hs-rules")
                for n in (5, 6):
                    req = types.SimpleNamespace(
                        session_id="hs-rules", cwd=tmp, model="agy", text=f"msg-{n}", media=(),
                        context=types.SimpleNamespace(
                            profile_home=tmp, history=(), current_row_id=f"r{n}", turn_memory="", user_id="u1"
                        ),
                    )
                    self.adapter.run_turn(agent, req)
                self.assertEqual([c["mode"] for c in seen_calls[4:]], ["text", "none"])

    def test_timeout_unknown_preserves_pending_unknown_row_and_cancels_subagent_watcher(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = _FakeDB()
            agent = types.SimpleNamespace(
                _session_db=db, provider="agy-acp", session_id="hs-to",
                _interrupt_requested=False, _fire_stream_delta=lambda _t: None,
            )
            req = types.SimpleNamespace(
                session_id="hs-to", cwd=tmp, model="agy", text="slow", media=(),
                context=types.SimpleNamespace(profile_home=tmp, history=(), current_row_id="r1", turn_memory="", user_id="u1"),
            )
            watcher_calls: list[bool] = []

            class FakeWatcher:
                def __init__(self, *_a, **_kw):
                    pass

                def set_parent_sid(self, _sid):
                    pass

                def finish_turn(self, *, cancelled: bool = False):
                    watcher_calls.append(cancelled)

            # Case 1: PromptTimedOut with cancel_acked=False -> pending_unknown_row=True, watcher cancelled=True
            def chat_unacked(**kwargs):
                kwargs["delivery"]["prompt_sent"] = True
                kwargs["on_session"]("agy-to")
                raise self.acp_client.PromptTimedOut("timed out; agy did not confirm the stop", cancel_acked=False)

            # Case 2: PromptTimedOut with late_outcome="completed_late" even if cancel_acked=True -> stays unknown!
            def chat_completed_late(**kwargs):
                kwargs["delivery"]["prompt_sent"] = True
                kwargs["on_session"]("agy-to")
                exc = self.acp_client.PromptTimedOut("timed out", cancel_acked=True)
                exc.late_outcome = "completed_late"
                raise exc

            with (
                mock.patch.dict(os.environ, {"HERMES_HOME": tmp}),
                mock.patch.object(self.adapter, "_resolve_binary", return_value="/bin/agy"),
                mock.patch.object(self.account_runtime, "route_for_turn", return_value=("system", None)),
                mock.patch.object(self.host_tools, "_settings", return_value=(None, {}, False)),
                mock.patch.object(self.host_tools, "host_tools_mcp", lambda a, r: nullcontext([])),
                mock.patch.object(self.subagent_watch, "AgySubagentWatcher", FakeWatcher),
            ):
                with mock.patch.object(self.acp_client, "chat_turn", side_effect=chat_unacked):
                    r1 = self.adapter.run_turn(agent, req)
                self.assertTrue(r1["outcome_unknown"])
                self.assertEqual(r1["delivery_state"], "unknown")
                self.assertTrue(self.host_context.read_watermark(agent, "hs-to").get("pending_unknown_row"))

                with mock.patch.object(self.acp_client, "chat_turn", side_effect=chat_completed_late):
                    r2 = self.adapter.run_turn(agent, req)
                self.assertTrue(r2["outcome_unknown"])
                self.assertEqual(r2["delivery_state"], "unknown")
                self.assertTrue(self.host_context.read_watermark(agent, "hs-to").get("pending_unknown_row"))

            self.assertEqual(watcher_calls, [True, True])

            # host_context.build_watermark directly rejects unknown outcome states and cancelled_acked=False
            plan = self.host_context.Plan(current_row_id="r9")
            wm_bad = self.host_context.build_watermark(req, plan, outcome_state="cancelled_acked", cancelled_acked=False)
            self.assertTrue(wm_bad.get("pending_unknown_row"))
            wm_late = self.host_context.build_watermark(req, plan, outcome_state="completed_late")
            self.assertTrue(wm_late.get("pending_unknown_row"))

    def test_a09_binding_epoch_guards_against_concurrent_handoff_overwrite(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = _FakeDB({
                "hs-a09": {
                    self.adapter.STATE_KEY: {"session_id": "agy-1", "cwd": tmp, "provider": "agy-acp", "account_id": "acct-A"},
                    self.host_context.CONTEXT_KEY: {"session_id": "agy-1", "last_row_id": "r0", "binding_epoch": 1},
                    self.adapter.BINDING_EPOCH_KEY: 1,
                }
            })
            agent = types.SimpleNamespace(
                _session_db=db, provider="agy-acp", session_id="hs-a09",
                _interrupt_requested=False, _fire_stream_delta=lambda _t: None,
            )
            req = types.SimpleNamespace(
                session_id="hs-a09", cwd=tmp, model="agy", text="turn on A", media=(),
                context=types.SimpleNamespace(profile_home=tmp, history=(), current_row_id="r1", turn_memory="", user_id="u1"),
            )

            def fake_chat_turn(**kwargs):
                # Simulate concurrent handoff migrating session to acct-B and bumping binding_epoch 1 -> 2
                db.patch_session_model_config("hs-a09", {
                    self.adapter.STATE_KEY: {"session_id": "agy-1", "cwd": tmp, "provider": "agy-acp", "account_id": "acct-B", "binding_epoch": 2},
                    self.adapter.BINDING_EPOCH_KEY: 2,
                    self.host_context.CONTEXT_KEY: {"session_id": "agy-1", "last_row_id": "r0", "binding_epoch": 2},
                })
                kwargs["on_session"]("agy-1")
                kwargs["on_usage"](1000, 10000)
                return {"session_id": "agy-1", "text": "done", "stop_reason": "end_turn", "prompt_sent": True}

            with (
                mock.patch.dict(os.environ, {"HERMES_HOME": tmp}),
                mock.patch.object(self.adapter, "_resolve_binary", return_value="/bin/agy"),
                mock.patch.object(self.account_runtime, "route_for_turn", return_value=("acct-A", Path(tmp))),
                mock.patch.object(self.host_tools, "_settings", return_value=(None, {}, False)),
                mock.patch.object(self.host_tools, "host_tools_mcp", lambda a, r: nullcontext([])),
                mock.patch.object(self.acp_client, "chat_turn", side_effect=fake_chat_turn),
            ):
                res = self.adapter.run_turn(agent, req)

            self.assertEqual(res["final_response"], "done")
            # Binding MUST still point to acct-B at epoch 2, NOT overwritten back to acct-A!
            self.assertEqual(db.rows["hs-a09"][self.adapter.STATE_KEY]["account_id"], "acct-B")
            self.assertEqual(db.rows["hs-a09"][self.adapter.BINDING_EPOCH_KEY], 2)
            self.assertEqual(db.rows["hs-a09"][self.host_context.CONTEXT_KEY]["binding_epoch"], 2)


class SurfaceAuditFixesTests(unittest.TestCase):
    def setUp(self):
        self.media = _load("features.media")
        self.activity = _load("features.activity")
        self.tt = _load("features.thought_translator")

    def test_media_explicit_roots_outside_hermes_home_does_not_crash(self):
        caps = self.media.Caps(image=False, audio=False, embedded=True, advertised=True)
        with tempfile.TemporaryDirectory() as td:
            root = Path(td).resolve()
            note = root / "note.txt"
            note.write_text("hello", encoding="utf-8")
            blocks, _ = self.media.build_prompt(
                "read", [{"type": "file", "path": str(note)}], caps, cwd=str(root), roots=[str(root)]
            )
            self.assertTrue(any(b.get("type") == "resource" for b in blocks))

    def test_activity_redacts_cli_flags_hf_gocsplx_aws_mysql_and_db_pass(self):
        samples = [
            ("--api-key abcdefghijklmnopqrstuv", "abcdefghijklmnopqrstuv"),
            ("export HF_TOKEN hf_abcdefghijklmnopqrstuvwxyz", "hf_abcdefghijklmnopqrstuvwxyz"),
            ("GOCSPX-abcdefghijklmnopqrstu", "GOCSPX-abcdefghijklmnopqrstu"),
            ("AWS_SECRET_ACCESS_KEY wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"),
            ("mysql -uroot -pS3cr3tPass db", "S3cr3tPass"),
            ("export DB_PASS=Sup3rS3cret!", "Sup3rS3cret!"),
        ]
        for text, secret in samples:
            red = self.activity.redact_secrets(text)
            self.assertNotIn(secret, red, msg=f"leaked in {text!r} -> {red!r}")
        # Benign CLI flags and normal prose stay untouched
        self.assertEqual(self.activity.redact_secrets("ls -la /tmp && python -m unittest"), "ls -la /tmp && python -m unittest")
        self.assertEqual(self.activity.redact_secrets("total_tokens=12345"), "total_tokens=12345")

    def test_thought_translator_google_edge_honors_fallback_false(self):
        with mock.patch.dict(os.environ, {
            "HERMES_AGY_GOOGLE_HTML_API_KEY": "",
            "HERMES_AGY_THOUGHT_TRANSLATE_FALLBACK": "false",
        }, clear=False):
            self.assertEqual(self.tt.resolve_transport_chain("google/edge"), ("google-gtx",))
            self.assertEqual(self.tt.resolve_transport_chain("edge/google"), ("edge",))
            self.assertEqual(self.tt.resolve_transport_chain("google/edge", allow_fallback=True), ("google-gtx", "edge"))

    def test_7_oversized_base64_data_url_rejected_before_b64decode(self):
        caps = self.media.Caps(image=True, audio=False, embedded=True, advertised=True)
        oversized_b64 = "A" * (((self.media.MAX_IMAGE_BYTES + 2) // 3) * 4 + 4)
        data_url = f"data:image/png;base64,{oversized_b64}"
        with mock.patch("base64.b64decode") as mock_decode:
            blocks, notices = self.media.build_prompt(
                "inspect",
                [{"type": "image_url", "image_url": {"url": data_url}}],
                caps,
                cwd="/tmp",
            )
        mock_decode.assert_not_called()
        self.assertFalse(any(b.get("type") == "image" for b in blocks))
        self.assertTrue(any("image limit" in n for n in notices), msg=notices)

    def test_9_projector_redacts_secrets_in_raw_output_extracted_path(self):
        proj = self.activity.Projector(clock=lambda: 10.0)
        proj.feed({
            "sessionUpdate": "tool_call",
            "toolCallId": "call-path-redact-1",
            "kind": "read",
            "title": "read",
            "rawInput": {},
        })
        events = proj.feed({
            "sessionUpdate": "tool_call_update",
            "toolCallId": "call-path-redact-1",
            "kind": "read",
            "status": "completed",
            "rawOutput": "Read file at /tmp/sk-secret1234567890/out.txt\n",
        })
        completed = [ev for ev in events if ev.phase == "completed"]
        self.assertEqual(len(completed), 1)
        state = proj.calls["agy_call-path-redact-1"]
        self.assertEqual(state["path"], "/tmp/<key>/out.txt")
        self.assertEqual(state["args"]["path"], "/tmp/<key>/out.txt")
        self.assertEqual(completed[0].args["path"], "/tmp/<key>/out.txt")
        self.assertNotIn("sk-secret1234567890", state["path"])


if __name__ == "__main__":
    unittest.main()
