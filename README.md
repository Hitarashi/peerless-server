# Peerless Server

> **Telegram Lossless Ripping & Archiving Engine**  
> MTProto-backed Apple Music ripping (ALAC, Dolby Atmos) and Telegram dump-channel archiving in Rust 2024.

---

## Overview

**Peerless Server** is a Telegram ripping and archiving bot designed to bridge Apple Music decryption mirrors and wrapper engines with Telegram delivery and a private PostgreSQL-indexed dump channel:

- **Telegram MTProto Ripping & Archiving**: Downloads, decrypts, tags (with synced lyrics when configured), and archives Apple Music tracks (including ALAC and Dolby Atmos EC-3) and multi-track album ZIPs in the registered `music` Telegram channel.
- **Upload Worker Swarm**: Required auxiliary Telegram bot tokens (`STREAM_WORKER_BOT_TOKENS`) handle all track and ZIP uploads to Telegram (with worker sessions encrypted at rest via `APP_KEY`), keeping the primary bot strictly for user interaction and `DumpCopy` delivery.
- **MultiBox Channel Brokering**: Implements the MultiBox DM handshake (`/connect`, `/cleanup`, `/whoami`, `/addchannel`, `/removechannel`, `/channels`, `/allow`, `/users`) with ephemeral 5-minute join-request invites, automatic `chat_join_request` approval, and DM scrubbing.

---

## Workspace Crates

| Crate    | Responsibility                                                                          |
|:---------|:----------------------------------------------------------------------------------------|
| `music`  | Provider-neutral music domain types.                                                    |
| `core`   | Shared settings, retry helpers, limits, and cache types.                                |
| `engine` | Rip orchestration, track ripping, ZIP assembly, acquisition streaming, and tagging.     |
| `apple`  | Lyricsporn catalog and playlist metadata; Apple wrapper, mirror, and audio acquisition. |
| `db`     | PostgreSQL models, migrations, persistence, and repositories.                           |
| `media`  | Audio inspection, tagging, and spectrogram rendering.                                   |
| `bot`    | Telegram bot commands, upload worker swarm, and application startup.                    |

---

## Prerequisites

- [Rust](https://rustup.rs) (stable 1.88+ toolchain; Rust 2024 edition)
- [just](https://github.com/casey/just) (command task runner)
- [PostgreSQL](https://www.postgresql.org/)
- **Telegram API Credentials**: `API_ID` & `API_HASH` from [my.telegram.org](https://my.telegram.org)
- **Primary Bot Token**: `BOT_TOKEN` from [@BotFather](https://t.me/BotFather)
- **Telegram Channels**: Registered via `/addchannel <chat_id> <purpose>` (at least one `music` channel is needed for ripping/archiving, with the bot promoted as admin with Invite Users via Link rights)

---

## Configuration (`.env`)

```env
# Required: Telegram API application ID.
API_ID=1234567
# Required: Telegram API application hash.
API_HASH=abcdef0123456789abcdef0123456789
# Required: Telegram bot token.
BOT_TOKEN=1234567890:ABCdefGHIjklMNOpqrSTUvwxYZ
# Required: Telegram administrator user ID.
ADMIN_ID=123456789

# Required: PostgreSQL connection string.
DATABASE_URL=postgresql://user:password@localhost:5432/peerless

# Required: comma-separated upload swarm bot tokens (main bot never uploads).
STREAM_WORKER_BOT_TOKENS=bot_token_1,bot_token_2,bot_token_3

# Optional: application log verbosity used to build its crate filters (default: info).
LOG_LEVEL=info
# Optional: tracing-subscriber filter directives; also used as the log-level fallback when LOG_LEVEL is unset.
# RUST_LOG=info

# Required: derives the at-rest AES-256-GCM encryption key for stored Telegram worker sessions.
# Must be a private, unique, high-entropy secret of at least 32 characters (e.g. `openssl rand -hex 32`).
APP_KEY=replace-with-a-private-secret
# Optional: fallback secret for the AES-256-GCM encryption of stored Telegram worker sessions.
# Only consulted when APP_KEY is absent from the process environment; APP_KEY normally wins.
# SESSION_ENCRYPTION_KEY=replace-with-a-private-secret

# Optional: Apple wrapper endpoint; defaults to http://127.0.0.1:12340.
ALAC_WRAPPER_URL=http://127.0.0.1:12340
# Optional: API key for the Apple wrapper endpoint.
ALAC_WRAPPER_API_KEY=
# Optional: set to "endpoints" to use endpoint mode; otherwise native wrapper mode is used.
ALAC_WRAPPER_KIND=
# Optional: primary Apple mirror URL; set together with ALAC_API_KEY to override mirror selection.
ALAC_MIRROR_URL=
# Optional: API key paired with ALAC_MIRROR_URL for the primary Apple mirror override.
ALAC_API_KEY=
# Optional: Apple acquisition retry rounds (default: 3).
ALAC_STREAM_RETRIES=
# Optional: Apple acquisition retry base delay in milliseconds (default: 2000; capped at 30000).
ALAC_STREAM_RETRY_BASE_MS=
# Optional: maximum rip/upload retries (default: 3; values above 10 fall back to the default).
ALAC_MAX_RETRIES=
# Optional: rip/upload retry base delay in milliseconds (default: 2000; values above 60000 fall back to the default).
ALAC_RETRY_BASE_MS=
```

Track and ZIP publications share an upload limit derived from the initialized
upload swarm bots (the main bot only handles interaction and `DumpCopy` delivery).
Each swarm bot session handles one upload at a time.
An upload that makes no byte progress for 45 seconds
is dropped and retried, including while waiting for its final chunk. Thumbnail
uploads, message publication, and final dump-message lookup have a 90-second
deadline. Slow transfers that continue making progress are allowed to finish.

---

## Quick Start

### 1. Build & Run

Database migrations run automatically at startup:

```bash
# Clone repository
git clone https://github.com/Hitarashi/peerless-server.git
cd peerless-server
cp .env.example .env

# Run in development mode
just run

# Or compile and run release binary
just release
./target/release/bot
```

### 2. Docker Deployment

```bash
docker build -t peerless:latest .
docker run -d --name peerless \
  --env-file .env \
  -v peerless-data:/app/bot-data \
  peerless:latest
```

---

## Bot Commands

| Command | Description |
|:--------|:------------|
| `/connect` | Connect MultiBox and issue one-time join-request channel invites |
| `/cleanup` | Delete previous MultiBox invite prompts and revoke pending links |
| `/whoami` | Show your Telegram user ID, username, and access role |
| `/get <link>` | Download and archive track or album; multi-track albums delivered as ZIPs |
| `/search <query>` | Interactive search with inline buttons across cached tracks and catalog |
| `/info <link>` | Display track metadata, audio codec, and cache availability |
| `/status` | Active ripping downloads with live cancellation controls |
| `/spec` | Generate an audiophile FFT spectrogram from replied audio |
| `/settings` | Operational toggles, Lyricsporn API URL, and default storefront |
| `/addchannel` | Register a private channel (`music`, `video`, `audio`, `subtitle`, etc.) |
| `/removechannel` | Unregister a channel by ID |
| `/channels` | List registered channels |
| `/allow` / `/auth` | Authorize a user by ID, `@username`, or reply (optional `admin` role) |
| `/users` / `/authlist` | List active authorized users and roles |
| `/index` | Reconcile the `music` dump channel with PostgreSQL |
| `/export` | Export compressed PostgreSQL backup archive |

Set the Lyricsporn API base URL with `/settings lyricsporn_url <URL>` using the versioned API prefix, for example
`https://<host>/api/v1`. Do not use only the site origin or the OpenAPI document URL: the client appends paths such as
`/tracks/{id}` to the configured base. The URL has no default and must be configured. Use `/settings lyricsporn_url clear`
to disable API-backed catalog, lyrics, and artwork lookups. The bot command updates the running process immediately;
direct database edits require a bot restart because settings are cached in memory.

---

## Testing & Quality Assurance

```bash
# Type check workspace
just check

# Run full test suite; just supplies postgres://admin:password@localhost:5432/alac_bot_test by default
just test

# Optional: override the test database URL
TEST_DATABASE_URL=postgresql://user:password@localhost:5432/peerless_test just test

# Lint with clippy
just clippy

# Format code (nightly toolchain)
just fmt
```

---

## License

This project is licensed under the MIT License.
