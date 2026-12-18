# HEAD

## Realtime voice

- Stream speech and transcripts over `GET /v1/realtime` with the OpenAI SDK.
  The server uses native Codex GPT-Live calls with automatic turn detection.
  See [Realtime voice](../realtime.md) for client setup and limitations.

## Distribution

- Build container images from digest-pinned Go, Node.js, and Alpine base
  images, and pin release workflow actions, including transitive action
  dependencies, through a GitHub Actions lockfile.
