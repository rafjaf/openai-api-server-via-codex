# Realtime voice

Connect to `ws://127.0.0.1:18080/v1/realtime?model=gpt-live-1.1-codex`
with `OpenAI.realtime.connect()` or `AsyncOpenAI.realtime.connect()`. Start the
server as usual with `go run ./cmd/openai-api-server-via-codex serve`. The client
needs the OpenAI Python SDK with its WebSocket dependency (`openai[realtime]`).

The Go server uses the existing Codex ChatGPT login. It negotiates a native
[Codex WebRTC call](https://github.com/openai/codex/blob/main/codex-rs/codex-api/src/endpoint/realtime_call.rs)
and maintains an authenticated control WebSocket for transcripts, following
the GPT-Live signaling approach in [codex-voice](https://github.com/dmmeteo/codex-voice).
The server handles both media directions. The client only needs the local
WebSocket. The server needs outbound HTTPS, WebSocket and WebRTC UDP access.
No separate project API key or external speech service is used.

**Privacy and access.** Account eligibility and voice limits apply. Audio and
instructions go to OpenAI. The server does not save audio or transcripts to
its response stores. This private protocol provides no verified control for
disabling upstream history. Keep the server on loopback or secure access with
an incoming key and TLS. Each open socket holds one concurrency slot.

## Stream one question

Use a headerless file named `question.pcm` containing mono signed 16-bit
little-endian PCM at 24 kHz. For example, convert a recording with
`ffmpeg -i question.wav -ar 24000 -ac 1 -f s16le question.pcm`. The example
writes a playable reply to `answer.wav`. Set `OPENAI_VIA_CODEX_API_KEY` to the
local server key if configured.

```python
import asyncio
import base64
import os
import wave
from pathlib import Path

from openai import AsyncOpenAI


async def main():
    pcm = Path("question.pcm").read_bytes()
    async with (
        AsyncOpenAI(
            base_url="http://127.0.0.1:18080/v1",
            api_key=os.getenv("OPENAI_VIA_CODEX_API_KEY") or "local",
        ) as client,
        client.realtime.connect(model="gpt-live-1.1-codex") as conn,
        asyncio.timeout(90),
    ):
        async def receive():
            event = await conn.recv()
            if event.type == "error":
                raise RuntimeError(event.error.message)
            return event

        assert (await receive()).type == "session.created"
        await conn.session.update(session={
            "type": "realtime",
            "instructions": "Answer directly in one sentence.",
            "audio": {"output": {"voice": "cove"}},
        })
        assert (await receive()).type == "session.updated"

        async def send():
            loop = asyncio.get_running_loop()
            start = loop.time()
            for pos in range(0, len(pcm), 960):
                await asyncio.sleep(max(0, start + pos / 48000 - loop.time()))
                await conn.input_audio_buffer.append(
                    audio=base64.b64encode(pcm[pos:pos + 960]).decode()
                )

        async with asyncio.TaskGroup() as tasks:
            tasks.create_task(send())
            with wave.open("answer.wav", "wb") as out:
                out.setparams((1, 2, 24000, 0, "NONE", "NONE"))
                while True:
                    event = await receive()
                    if event.type == "response.output_audio.delta":
                        out.writeframes(base64.b64decode(event.delta))
                    elif event.type == "response.output_audio_transcript.done":
                        print(event.transcript)
                    elif event.type == "response.done":
                        break


asyncio.run(main())
```

## Compatibility and timing

- The default model is `gpt-live-1.1-codex`. The local alias `gpt-realtime`
  selects it. You can also request `gpt-live-1-codex`. The local
  `session.created` event reports the selected model.
- Send one initial `session.update` to configure the call and wait for
  `session.updated` before recording. This separates setup time from speech
  latency. Alternatively, the first valid audio append starts a call with
  defaults. Settings are fixed for the rest of the call. The default voice
  is `cove`. Other accepted names are `arbor`, `breeze`, `ember`, `juniper`,
  `maple`, `sol`, `spruce` and `vale`, subject to upstream availability.
- Send `input_audio_buffer.append` events with base64 PCM. A 20 ms chunk
  contains 960 bytes before encoding. The server paces audio and sends silence
  between chunks. The native WebRTC leg uses 8 kHz G.711 μ-law, so the 24 kHz
  client stream has telephone-band audio quality. The message limit is 1 MiB
  and the queue holds up to 30 seconds. `input_audio_buffer.clear` drops only
  queued audio.
- Codex detects speech boundaries and replies automatically. Read audio and
  transcript deltas as they arrive. A completed user transcript arrives as
  `conversation.item.input_audio_transcription.completed`. The final assistant
  transcript arrives as `response.output_audio_transcript.done`, followed by
  `response.done`. Keep the socket open for more turns. Close it to end the call.
- This is a voice subset of the Realtime API. Manual commits, explicit
  `response.create` or cancellation, text input, transcription-only sessions,
  tools and background-agent execution are unsupported. Unsupported client
  events return an `error` event. A failed native connection ends the session.

## Live test

On macOS with `say` and `ffmpeg` installed, run the following from the checkout.

```bash
RUN_CODEX_LIVE_TESTS=1 uv run python -m pytest tests/test_live_realtime.py -q -s
```

The test sends two synthesized questions in 20 ms chunks using the real Codex
account. It checks the answers and completion events, and prints setup time
and the delay from the end of each recording to the first audible reply.
It uses no microphone or speakers. For an offline round trip with a local
WebRTC peer, run `go test ./internal/app -run TestRealtime`.
