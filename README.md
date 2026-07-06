# reminder plugin

Schedule reminders that fire a **normal agent turn inside the chat where they
were created**. At fire time the plugin injects the reminder's trigger message
into the originating session, and that session runs one ordinary agent turn —
so the turn inherits the full conversation context (prefix cache hit), the
reply lands in the same session as an assistant message, and follow-up turns
pick it up naturally.

This is the case cron can't serve: cron jobs run in an isolated session (no
chat context, prefix cache cold) and only their final output is injected as a
`user` message. `reminder` is for things like *"summarize this chat every
morning and suggest improvements"* — work that must happen *inside* an
existing session.

See `openspec/changes/add-reminder/` for the full proposal, design, and specs.

## How it works

1. A model-facing `reminder` tool (action `create`/`list`/`update`/`pause`/
   `resume`/`run`/`remove`) creates reminders. At create time the plugin
   captures the current session identity (`_origin_from_env` → `target`) and
   records it on the reminder.
2. A daemon ticker thread (60 s tick) finds due reminders and, per `target.kind`,
   injects the trigger message:
   - **gateway** sessions (WeChat / Feishu / Discord / Telegram / …): a synthetic
     `MessageEvent(text, source, internal=True)` is dispatched via
     `safe_schedule_threadsafe(runner._handle_message(event), runner._gateway_loop)`
     — the same path hermes's own CLI→gateway handoff uses.
   - **CLI** chats: `ctx.inject_message(text)` (best-effort).
3. The injected turn runs the normal agent pipeline of the target session.

## Configuration (environment variables)

| Variable | Default | Meaning |
|---|---|---|
| `HERMES_REMINDER_TICK_INTERVAL` | `60` | Seconds between ticker ticks. |
| `HERMES_REMINDER_DELIVER_TIMEOUT` | `300` | Seconds to wait for one injected turn to complete. A turn may run many tool calls. |
| `HERMES_REMINDER_MAX_PENDING` | `50` | CLI L1 cap on total reminders (gateway sessions use the runtime recursion guard instead). |

Disable the plugin globally with `plugins.disabled: [reminder]` in config.

## Data

Per-profile, anchored at the active `HERMES_HOME` (default `~/.hermes`):

```
$HERMES_HOME/reminder/
├── reminders.json      # persisted reminders (atomic temp+fsync+rename, chmod 0600)
├── .reminders.lock     # cross-process blocking flock for load→modify→save
├── .tick.lock          # non-blocking flock; one ticker instance per machine
├── ticker_heartbeat    # epoch of last tick iteration
└── ticker_last_success # epoch of last clean (non-raising) tick
```

## Recursion guard

An injected turn runs in the *user's own* session with the full tool set, so an
agent could re-create reminders and self-reproduce. The guard differs by backend:

- **gateway** (reliable): a `_REMINDER_TURN` ContextVar is set for the duration
  of the injected turn (token-based reset, no leak), it propagates to the agent
  executor via `copy_context` (the same bridge `gateway.run`'s
  `_run_in_executor_with_context` uses), and a `pre_tool_call` hook blocks any
  `reminder` call while the marker is set. The turn is not interrupted — the
  agent gets the block as a tool error.
- **CLI** (best-effort): `inject_message` enqueues and returns; the turn runs in
  a later independent call with no `copy_context` bridge, so the marker doesn't
  propagate. Degrades to **prompt-injection scan + `MAX_PENDING` total cap**.

## Prompt-injection scanning

A strict scanner (the same pattern set as cron's `_scan_cron_prompt`, with the
shared `INVISIBLE_CHARS` set from `tools.threat_patterns`) runs at two points:

- **create/update time** — a threat in the message refuses creation;
- **fire time** — the assembled message is re-scanned before delivery; a hit
  skips delivery (defense in depth on possibly-external data).

## CLI reliability boundary

CLI delivery is **best-effort only**: `ctx.inject_message` is not directional
across processes and only works while the creating CLI process is alive and
parked on the same session. If the CLI exits, pending CLI reminders are not
delivered. This is an inherent limit of the CLI (not a resident process), not a
plugin defect. **Gateway sessions are the reliable primary use case.**

## Relationship to cron

`reminder` is **independent of and parallel to** the cron subsystem:

- It does not modify, embed, or replace cron. It only *imports* cron's pure
  scheduling helpers (`parse_schedule` / `compute_next_run`).
- Its scheduling/persistence design (60 s tick, file locks, atomic write, grace
  miss-handling, repeat counts, heartbeat, per-profile isolation) is a direct
  copy of cron's proven patterns, adapted (no `deliver`/`skills`/`model`/…
  fields; a `target` instead).
- cron upgrades are invisible to it; a `reminder` bug cannot pollute cron.

## Zero core changes

This plugin modifies **no hermes core files**. Everything is implemented by
consuming stable hermes API contracts:

- `runner._handle_message` / `runner._gateway_loop` / `gateway.run._gateway_runner_ref()`
- `ctx.inject_message`, `ctx.register_tool`, `ctx.register_hook`
- `agent.async_utils.safe_schedule_threadsafe`
- `cron.jobs.parse_schedule` / `cron.jobs.compute_next_run`
- `gateway.session_context.get_session_env`
- `gateway.session.SessionSource` / `gateway.platforms.base.MessageEvent`
- `pre_tool_call` hook + `contextvars.copy_context` cross-thread semantics
- `hermes_constants.get_hermes_home`, `hermes_time.now`, `utils.atomic_replace`,
  `tools.threat_patterns.INVISIBLE_CHARS`

These are APIs hermes itself reuses across features (send_message tool, CLI→gateway
handoff, voice channel, ACP adapter), so they are far more stable than their
leading-underscore names suggest. If a contract changes on upgrade, only this
plugin needs adapting.

## Files

| File | Role |
|---|---|
| `__init__.py` | `register(ctx)` — wires tool, hook, ticker. |
| `_store.py` | Persistence, locks, atomic write, state machine, grace, repeat, heartbeat. |
| `_ticker.py` | Daemon ticker thread + due detection + delivery dispatch. |
| `_deliver.py` | Delivery backends (gateway / CLI) + recursion-guard ContextVar + `pre_tool_call` hook. |
| `_scan.py` | Strict prompt-injection scanner (create + fire time). |
| `_tools.py` | Model-facing `reminder` tool (schema, check_fn, action handlers). |

Tests: `tests/plugins/test_reminder_plugin.py`.
