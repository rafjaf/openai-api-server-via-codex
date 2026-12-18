"""Opt-in speech round trip. Only synthetic prompts are sent to Codex."""

import asyncio
import base64
import os
import shutil
import struct
import subprocess
import time
from pathlib import Path

import pytest
from openai import AsyncOpenAI

from tests.websocket_helpers import API_KEY, spawned_server

pytestmark = pytest.mark.skipif(
    os.environ.get("RUN_CODEX_LIVE_TESTS") != "1",
    reason="Set RUN_CODEX_LIVE_TESTS=1 to use Codex voice.",
)


def synthesize(work: Path, prompt: str) -> bytes:
    speech = work / "prompt.aiff"
    subprocess.run(["say", "-o", str(speech), prompt], check=True)
    return subprocess.check_output(
        [
            "ffmpeg",
            "-loglevel",
            "error",
            "-i",
            str(speech),
            "-ar",
            "24000",
            "-ac",
            "1",
            "-f",
            "s16le",
            "-",
        ]
    )


async def test_live_realtime_voice(go_binary: Path, tmp_path: Path) -> None:
    if not shutil.which("say") or not shutil.which("ffmpeg"):
        pytest.skip("Synthetic speech test requires macOS say and ffmpeg")
    prompts = [
        (
            synthesize(
                tmp_path, "Hello, what is two plus three? Please say just the number."
            ),
            ("five", "5"),
        ),
        (
            synthesize(tmp_path, "What color is a ripe banana? Answer with one word."),
            ("yellow",),
        ),
    ]
    with spawned_server(go_binary, tmp_path) as base:
        start = time.monotonic()
        async with (
            AsyncOpenAI(api_key=API_KEY, base_url=base + "/v1") as client,
            client.realtime.connect(model="gpt-live-1.1-codex") as conn,
            asyncio.timeout(60),
        ):
            first = await conn.recv()
            assert first.type == "session.created", first.type

            await conn.session.update(
                session={
                    "type": "realtime",
                    "audio": {
                        "output": {"voice": "cove"},
                        "input": {"format": {"type": "audio/pcm", "rate": 24000}},
                    },
                    "instructions": "Answer directly in English, with only one word. Do not delegate.",
                }
            )
            updated = await asyncio.wait_for(conn.recv(), 22)
            assert updated.type == "session.updated", updated.type
            print(f"Session ready in {time.monotonic() - start:.3f}s", flush=True)
            for pcm, expected in prompts:
                start = time.monotonic()
                for pos in range(0, len(pcm), 960):
                    await asyncio.sleep(max(0, start + pos / 48000 - time.monotonic()))
                    await conn.input_audio_buffer.append(
                        audio=base64.b64encode(pcm[pos : pos + 960]).decode()
                    )
                end = start + len(pcm) / 48000
                first_audio = None
                output = bytearray()
                transcript = ""
                heard = ""
                events: list[str] = []
                while True:
                    event = await conn.recv()
                    if not events or events[-1] != event.type:
                        events.append(event.type)
                    assert event.type != "error", event.type
                    if event.type == "response.output_audio.delta":
                        chunk = base64.b64decode(event.delta, validate=True)
                        if first_audio is None and any(
                            abs(x) > 300 for (x,) in struct.iter_unpack("<h", chunk)
                        ):
                            first_audio = time.monotonic()
                        output.extend(chunk)
                    elif (
                        event.type
                        == "conversation.item.input_audio_transcription.completed"
                    ):
                        heard = event.transcript
                    elif event.type == "response.output_audio_transcript.done":
                        transcript = event.transcript
                    elif event.type == "response.done":
                        assert event.response.status == "completed"
                        break
                print(events, flush=True)
                assert first_audio is not None
                print(
                    f"{heard!r} -> {transcript!r}, first audio {first_audio - end:.3f}s after input, {len(output) / 48000:.2f}s PCM",
                    flush=True,
                )
                assert heard and any(word in transcript.lower() for word in expected)
                assert len(output) >= 4800 and "response.output_audio.done" in events
