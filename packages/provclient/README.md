# provclient

Thin `httpx`-only Python client SDK for calling a MahaCata `provui` server over HTTP and Server-Sent Events.

External web applications and CLI tools install `provclient` without importing `provcat`, `provevi`, `provrun` or `provui`.

## Features

- Synchronous `PlatformClient` and asynchronous `AsyncPlatformClient`.
- Bearer-token sign-in against `POST /auth/token` with no token exposure in `repr()` or error text.
- Run preflight, submission, SSE event streaming with `Last-Event-ID` resume and cancellation.
- Output artifact download, evidence verification and chronological session run lookup.
