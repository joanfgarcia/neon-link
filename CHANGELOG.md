# Changelog

All notable changes to this project will be documented in this file.

## [0.8.1] - 2026-12-13

### Added
- **Acuse de entrega en el `outbox`**: `sent_at` y `provider_message_id`. Un plugin
  puede dejar el recibo del proveedor en `last_receipt`
  (`{"provider", "message_ids", "date"}`) y el manager lo persiste al marcar
  `SENT`. Telegram lo rellena con `message_id` y `date` de su respuesta (el
  `date` es la marca de Telegram, no nuestro reloj).
- La línea `Processed Egress` incluye ahora el id del proveedor y el desfase
  contra `created_at`: `Δt +0s` prueba que el mensaje entró a tiempo; un desfase
  > 60 s se loguea como WARNING (`the delay is upstream of the client`).

### Fixed
- **`send_message` ya no se traga los rechazos del API**: un `403`/`400` en los
  ACK (`/help`, `/switch`, «Córtex Offline»…) se ignoraba sin una línea de log;
  ahora se registra con el código y el cuerpo.
- **Diagnóstico de llegadas tardías**: antes `SENT` sólo significaba «respondió
  200» y el cuerpo de la respuesta se descartaba, así que un mensaje que aparecía
  horas después no se podía atribuir ni al transporte ni al dispositivo.

### Notes
- Las columnas son **aditivas** (`ALTER TABLE`), así que una instalación
  existente las recibe al arrancar; el `redrive` de dead letters las limpia al
  reencolar.

## [0.8.0] - 2026-11-02

### Added
- **Entrega diferida (`deliver_after`)**: una fila del outbox puede nacer con fecha
  de entrega. Antes de esa fecha no se selecciona — y no cuenta como reintento: el
  poll general (`due_outbox_rows`) y el del canal `soul` la respetan por igual.
- La edad que decide el dead-letter se cuenta **desde `deliver_after`** cuando
  existe: un mensaje programado a 14 días ya no muere por "viejo" (24 h) en su
  primer fallo.
- `neon-link redrive` limpia `deliver_after`: reenviar un dead letter significa
  "ahora", no "el día que estaba previsto".

## [0.7.1] - 2026-11-01

### Changed
- **El canal `soul` tiene su propio hilo de egress**: el poller principal excluye
  `channel='soul'` y `SoulHub` procesa esas filas en un hilo aparte. Un
  `session deliver` lento ya no retrasa Telegram/Firebase/rings. El timeout por
  entrega sigue en `NEON_LINK_SOUL_TIMEOUT_S`.

### Fixed
- **Test de egress soul**: cubre el hilo propio y el procesado de una fila
  `soul` sin pasar por el poller principal.

## [0.7.0] - 2026-11-01

### Added
- **Canal interno `soul` (S2.1/S2.2, red-pill)**: `ENABLE_SOUL=true` registra un
  plugin **local** (`SoulHub`) que entrega los sobres del coro al cuerpo vivo de
  un alma. No usa red ni MLS: la fila del `outbox` lleva el sobre (`event_id`,
  `continuity_id`, misión/hilo) y el plugin llama al puerto local de red-pill
  (`session deliver --event <id> --broker --json`). El texto sigue en
  `mission_events`; el `outbox` solo guarda el sobre.
- **Reconciliador**: el plugin lanza `red-pill coro reconcile` cada 60 s
  (`NEON_LINK_SOUL_RECONCILE_S`, 0 lo desactiva) para publicar los mensajes que
  se quedaron sin sobre.
- **`raw_payload`** en el manager: los canales locales reciben el sobre completo,
  no el campo `text` de los canales conversacionales.
- **Config**: `ENABLE_SOUL`, `NEON_LINK_SOUL_REDPILL`, `NEON_LINK_SOUL_TIMEOUT_S`.

### Fixed
- **Aislamiento de tests**: `ENABLE_SOUL=false` en los tests de CLI; sin él, el
  `.env` del operador arrancaba el daemon y el test de "sin canales" colgaba.

### Notes
- La cara externa (Telegram/Firebase/rings) no cambia. `soul` es un canal más
  del mismo `outbox`/DLQ/`redrive`, con espacio de nombres propio.

## [0.6.3] - 2026-10-02

### Fixed
- **Egress retries are time-based with exponential backoff** (`next_attempt_at`): 0.6.2 made the 3-retry cut reachable for the first time, but with no delay — three 1-second polls and the message went to `dead_letters` for good, so a short network blip (resume from suspend, Wi-Fi reconnect) lost it. Failed sends now back off 5 s → ×2 → 300 s cap and are dead-lettered only once older than `NEON_EGRESS_MAX_AGE_H` (default 24 h) **and** after at least 8 attempts (a message waiting through a >24 h suspend is not dropped on its first failure). Tunable: `NEON_EGRESS_BACKOFF_BASE_S`, `NEON_EGRESS_BACKOFF_MAX_S`; invalid values fall back to the defaults.
- **Permanent vs transient failures**: plugins raise `PermanentEgressError` for undeliverable messages (corrupt payload, Telegram 400/403) → dead-lettered at once; any other exception is retried (it used to dead-letter on the first network exception). A channel with no plugin in the running process is retried instead of dropped.
- **No duplicates on a locked DB**: per-message commit (the write lock is no longer held across network sends), and a delivered message whose `SENT` write hits "database is locked" is remembered and only recorded on the next poll — never re-sent.
- **Telegram egress**: `sendMessage` has a timeout (an unbounded POST could hang the egress thread), and a retry resumes after the chunks of a long message that were already delivered.
- **Telegram ingress no longer loses messages**: the update offset used to advance before enqueuing and enqueue errors were swallowed, so a locked DB dropped the message silently. An update is now acknowledged only once enqueued (retried up to 5 times otherwise). `getUpdates` errors (401/409/429/5xx) back off 1 → 60 s instead of hammering the API (`retry_after` honoured; 409 explains a second poller).
- **Firebase ingress**: per-message containment — a malformed package (bad hex, not an object) is skipped instead of aborting the batch and stalling the mailbox forever.
- **MLS E2E egress**: the new epoch is persisted only after its commit reached the network (a lost commit desynced the group, and each retry burned one epoch); `PermanentEgressError` is no longer swallowed there.
- **Test isolation**: the suite ran `start_daemon()`/`init_db()` against the operator's real `events.db` and key directory; `tests/conftest.py` now sandboxes HOME/XDG and `NEON_LINK_DB_PATH` and blocks real HTTP.

### Added
- **`neon-link redrive --all | DEAD_LETTER_ID ...`**: requeues dead-lettered outbox messages with a fresh clock (re-inserting from the dead letter's payload if the outbox row was purged); exits 1 if a requested id does not exist.

### Changed
- Build artifacts (`*.egg-info`, `__pycache__`), old logs and the pre-XDG `storage/` seed are no longer tracked; pytest imports the checkout's own `src` (`pythonpath`); `start.sh` no longer hardcodes a personal `uv` path; `.env.example` and README document the egress settings and `redrive`.

## [0.6.2] - 2026-10-02

### Fixed
- **Egress no longer blocks on a single bad message**: the outbox loop used `row.get("retries", 0)` on a `sqlite3.Row` (no `.get`), raising `AttributeError` that escaped the per-loop handler and aborted the ENTIRE batch — every following message stalled forever. Fixed to `row["retries"]`, and each message is now processed in isolation (`_process_outbox_row`): a corrupt payload, unknown channel or unprocessable row is dead-lettered (`_fail_outbox_msg`) instead of halting the queue.

## [0.5.1] - Unreleased

### Added
- **XDG Seed Storage Compliance**: Configured `IdentityManager` to store autonomous cryptographic seeds under the standard XDG data directory (`~/.local/share/neon-link/keys/` by default or overridden via `NEON_LINK_VAULT_DIR` env var).
- **Robust Seed Fallback**: Improved initialization to automatically generate a fallback autonomous seed in the vault directory if the specified `seed_paths` are missing or cannot be loaded, preventing startup crash loop.

## [0.5.0] - 2026-06-17

### Added
- **P2P Transport (neon-rings integration)**: Integrated `neon-rings` into `neon-link` as a P2P `NetworkPlugin` (`rings.py`), allowing P2P MLS-encrypted transport.
- **Rings DHT KeyPackage Sharing**: Enabled P2P MLS `KeyPackage` publishing to and fetching from the Rings DHT, securing P2P sessions setup.
- **Rings Configuration**: Added `ENABLE_RINGS` and `RINGS_ENDPOINT_URL` configuration parameters to the environment configuration.

### Fixed
- **Telegram Character Limit & Outbox Deadlock**: Implemented automatic chunking of Telegram messages exceeding 4000 characters with ellipsis continuation (`...`) and series fraction tracking (`\n#/#`). Introduced an outbox retry limit (max 3) and routing of permanently failing messages to `dead_letters` to prevent queue deadlocks. Added auto-migration trigger on daemon startup.

### Changed
- **MLS E2EE support**: Updated `CryptoPipeline` egress and ingress paths to enforce MLS encryption for the `rings` plugin just like the `firebase` channel.

## [0.4.0] - 2026-05-22

### Added
- **systemd Watchdog Integration**: Neon-Link now sends `sd_notify("WATCHDOG=1")` heartbeats from its main loop, enabling systemd `WatchdogSec` to auto-restart the daemon if it hangs. Zero external dependencies — uses raw Unix domain sockets.
- **sd_notify READY signal**: Sends `READY=1` after full initialization, allowing `Type=notify` in the systemd unit for proper startup tracking.

### Fixed
- **Duplicate Service Prevention**: Discovered and eliminated a duplicate `redpill-neonlink.service` that ran alongside `neon-link.service` for 10+ hours, causing 4x Telegram response amplification. Root cause: legacy PyPI-installed service coexisting with dev-project service.

### Removed
- **neon-link-healer** (service + timer + script): Replaced by native systemd `WatchdogSec=3` + `Restart=on-failure`. The healer's curl-based polling was unable to detect the duplicate service incident.

### Changed
- Unit file updated: `Type=simple` → `Type=notify`, added `WatchdogSec=3`, `NotifyAccess=all`, `Restart=on-failure`.

## [0.3.6] - 2026-05-18
### Added
- Timestamp injection into `/list`, `/switch` and text payloads to bypass deduplication.
- `cascade_type` column to SQLite schema for background session isolation.
- Headless Sandbox `/new` command block restored.

## [0.3.5] - 2026-05-18

### Fixed
- **Telegram `/new` Bug**: Fixed an issue where the `/new` command's `NEW_CASCADE` internal payload was being incorrectly overwritten by the default message router.

## [0.3.4] - 2026-05-18

### Added
- **Bot Commands Menu**: Neon-Link now automatically registers the quick commands menu (via `setMyCommands` Telegram API) when starting up, ensuring `/help`, `/new`, `/list`, `/switch` and `/bg` are available in the UI.

## [0.3.3] - 2026-05-18

### Added
- **Headless Commands**: Added `/help` and `/new` commands to the Telegram plugin to initialize and manage headless conversational sessions via Telegram.

## [0.3.2] - 2026-05-09

### Added
- **Session ID Abstraction**: Migrated routing from raw Telegram chat IDs to UUID-based Session IDs (`sessions_mapping`). This securely isolates parallel multi-bot architectures sharing the same SQLite instance and enables platform-agnostic conversation state.

### Fixed
- **Event Router Mode Extraction**: Middleware `_enqueue_inbox` now dynamically extracts the `mode` parameter from decrypted payloads, properly routing `conversational` messages instead of forcing them into the `background` queue.

## [0.3.1] - 2026-05-08

### Added
- **OS-Agnostic Config**: Migrated to `platformdirs` for standardized configuration and database paths (`~/.config/neon-link`, `~/.local/share/neon-link`).
- **CLI Commands**: Added robust `neon-link init` and `neon-link help` commands.

## [0.3.0] - 2026-05-08
### Added
- **Test Coverage Expansion** (2026-05-06)
  - Stabilized the Neon-Link test suite, reaching **96.31%** total code coverage.
  - Implemented extensive unit and integration tests across `middleware.py`, `firebase.py`, and `telegram.py` handling complex async mocks and threads.
  - Validated adherence to the Sound of Silence protocol and Red-Pill conventions.
- **Pipeline Architecture** (2026-05-06)
  - Decoupled `CryptoPipeline` handling E2E encryption from transport plugins (`FirebaseHub` / `TelegramHub`).

### Fixed
- **SQLite Concurrency Hardening (P1 Audit Fix)**
  - Configured `get_connection()` with `timeout=30.0`, `isolation_level='IMMEDIATE'`, and `PRAGMA busy_timeout=5000` to prevent `database is locked` errors during high-frequency Swarm polling.
  - Added `@with_retry` decorator in `db.py` for defense-in-depth transaction management.
- **Egress Polling Unification (P1 Audit Fix)**
  - Refactored `TelegramHub` to subclass `NetworkPlugin`.
  - Removed duplicate `poll_outbox` thread in Telegram, allowing `PluginManager`'s main loop to handle all outbound traffic synchronously via `CryptoPipeline`.
- **E2EE Deduplication & State Hardening (P2 Audit Fix)**
  - Added `message_id` with `UNIQUE` constraint to SQLite `inbox` & `outbox` via `db.py`.
  - Modified `CryptoPipeline` to deduplicate ingress using SHA-256 hash `INSERT OR IGNORE`.
  - Implemented Epoch ratcheting: Egress now explicitly generates and sends `group.update_key()` Commit payloads before Application messages to enforce Forward Secrecy.
- **Telegram Environment Sanitization (P2 Audit Fix)**
  - Removed insecure "REPLACE_ME" hardcoded fallback values for Telegram credentials.
- **Observability & Network Resilience (P3 Audit Fix)**
  - Added `/health` FastAPI endpoint to monitor broker status and SQLite connectivity.
  - Implemented Exponential Backoff in Firebase polling loop to prevent network storming on jitter/timeouts.
- **Configurable Database Path**
  - Exposed SQLite path via `NEON_LINK_DB_PATH` in `.env` to prevent hardcoded paths in production.

### Changed
- Updated `scripts/prepare_audit.sh` to correctly compile the `NEON_LINK_DIGEST.txt` payload for LLM audits.
- Removed obsolete tracked digest files to clean up the repository.

### Added (Legacy)
- **Phase 4: Omnipresence MVP** (2026-05-02)
  - Implemented Session Binding: Added `/list` and `/switch` commands to `telegram_bot.py`.
  - Added `telegram_sessions` and `cascade_mappings` to the SQLite WAL schema in `db.py`.
  - Enabled Egress routing: the bot now polls the `outbox` table and successfully sends AI-generated messages (or manual system injections) back to the user's mobile device via Telegram.
  - Stabilized the Ingress loop (`poll_telegram`) to parse control commands and queue standard texts into the `events.db` `inbox`.

### Known Issues
- Currently, auto-extraction of conversational LLM responses from the Antigravity IDE requires a deeper hook, as the `notificationContent` field does not natively track raw conversational chat. Workaround: manual injections or specific Tool calls.
