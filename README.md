# Cockatiel Events Module

Chat events module (`event_brain`) plus its terminal display (`event_display`).
Owns simple `!poll` polls and `!timer` countdowns, publishes wire updates and
generic `EventUpdate`/`EventSync` events to connected modules, and renders
polls/timers in one shared display window.

## Build & run

```sh
cargo build --release
./target/release/event_brain
```

The brain spawns/supervises `event_display` using `display_bin` and writes its
connection config to `display_config`. Both binaries read `config.json` from
the working directory (`event_display` defaults to `event_display.json`).

## Poll commands

- **Create:** triggers are `-create`, `-c`, `-new`, legacy `-p`/`-prompt`, or
  bare `create`. Options come from `-1 <label>` … `-6 <label>` (at least 2
  required; with no options supplied it defaults to **Yes / No**). Prompt comes
  from `-p`/`-prompt` (multi-word raw recovery) or trailing positional text
  after removing flags/options; an empty prompt is allowed (adapters substitute
  a default title). Flags: `-h` hide counts while open, `-m` multi-select,
  `-cost <n>` first-vote score cost, and legacy `-c <numeric>` create + cost
  (`-c` non-numeric/absent = cost 0; invalid/negative cost rejects create).
  5–6 option polls ask the creator in the origin channel whether to omit
  embedded platform polls (`yes/yee/y/yis/yur` accepts; any other reply
  cancels). A new poll supersedes any open poll (closes it and broadcasts the
  result).
- **Vote (`-N`):** `!poll -1` or `!poll -1 -3` selects options. Single-choice
  polls reject multiple indices. Re-voting replaces the user's selection;
  multi-choice polls replace the whole selection set. Repeating the same
  selection is a no-op.
- **Vote (`yes/no`):** `!poll yes|y|true` and `!poll no|n|false` are additive
  votes for options 0/1 (case-insensitive, requires at least 2 options). Each
  user has two additive attempts: the second replaces their first selection
  rather than stacking; a third is rejected.
- **Gates & cost:** votes require `chat_voting_enabled`, and pass
  `poll_required_role`, `poll_min_rank`, and optional `poll_min_rep` (rep =
  merits − demerits). A poll `cost > 0` is charged once per user on their first
  vote (`userdb_adjust_score`, reason `poll vote`); revotes are free. Additive
  votes charge per message.
- **Removed wager flags:** `-w`, `-dd`, `-cancel`, `-f`, `-min`/`-minimum`,
  `-max`/`-maximum`, `-t`, `-a` are no longer supported on `!poll`; when such a
  command parses as no-op, the brain replies with a one-line hint that wager
  polls moved to `!prediction`.
- **Close/delete:** dashed `-close`, `-end` (or alias `-e`) computes the winner
  from combined local + platform counts and reveals results;
  `-delete` removes the event and tells adapters to delete the platform poll
  (without broadcasting results of a hidden poll). Bare `end`/`close`/`delete`
  and `-d` are invalid.

## Timer commands

- `!timer <duration>` starts a countdown: `90`, `90s`, `5m`, `1h`, `1h30m`,
  `2m30s` (max 10 years).
- `!timer cancel` / `!timer stop` clears it.
- On expiry the brain posts `⏰ timer ended — @initiator` to every platform and
  updates the generic timer event.

## Platform integration

When `platform_integration_enabled` is true, poll create/end/delete send a
`platform_poll_command` query to the engine; enabled adapters create native
polls in the origin channel (hidden/omitted per the 5–6 option confirmation).
While a poll is open, the brain polls `platform_poll_status` every
`platform_poll_poll_secs`, merges adapter counts into `combined_counts` (chat
and native counts may double-count by design), applies adapter status, and
auto-closes the local poll when every reporting platform has closed/deleted.
`poll_platforms` restricts targets; empty means configured defaults.

## Generic events

Polls publish `EventUpdate` (markdown + `bar`/`bar_list` blocks, hidden-count
support) and timers publish `EventUpdate` with a `countdown` block. `EventSync`
snapshots are broadcast on connect (and reconnect). Closed/removed events send
`EventUpdate` removals so event displays clear. Wire `PollUpdate`/`TimerUpdate`
broadcasts remain for `event_display`.

## Configuration (`config.json` → `module_specific`)

Defaults are backfilled on startup. Connection keys `engine_ip`/`engine_port`
mirror the top-level `ip`/`port`.

| Key | Default | Purpose |
| --- | --- | --- |
| `engine_ip` | `127.0.0.1` | Engine address |
| `engine_port` | `9734` | Engine port |
| `poll_creator_role` | `mod` | Minimum role to create/close/delete polls |
| `poll_required_role` | `user` | Minimum role to vote |
| `poll_min_rank` | `0.3` | Minimum rank to vote |
| `poll_min_rep` | `null` | Optional minimum reputation (merits − demerits) to vote |
| `chat_voting_enabled` | `true` | Allow chat votes |
| `platform_integration_enabled` | `true` | Send native platform poll commands/status polls |
| `poll_platforms` | `[]` | Platform allowlist for native polls (empty = adapters' defaults) |
| `poll_duration_secs` | `300` | Native poll duration |
| `platform_poll_poll_secs` | `2` | `platform_poll_status` polling interval |
| `poll_state_path` | `~/.cockatiel/events/poll_state.json` | Active poll persistence |
| `display_bin` | `target/release/event_display` | Display binary path |
| `display_config` | `event_display.json` | Display connection config written by the brain |
| `reconnect_base_secs` | `1` | Reconnect backoff base |
| `reconnect_max_secs` | `30` | Reconnect backoff ceiling |
| `hold_after_resolve_secs` | `30` | How long a closed poll stays on the terminal display |

The engine owns the global `command_token`; the legacy `command_flag` key is
ignored (unknown keys are accepted).

## Data files

- `poll_state_path` — active open poll persisted atomically (temp + rename);
  counts are recomputed from `voters` and `vote_log` on load. Removed on
  close/delete. Legacy wager-era state (`"wager": true` or non-empty `wagers`)
  is detected on load, logged as a warning, and the legacy state file is
  **removed best-effort** (never loaded as a simple poll).
- Legacy events-era double-down scratch file
  `~/.cockatiel/events/double_down_state.json` is removed best-effort on
  startup with a warning. The predictions module's own
  `~/.cockatiel/predictions/double_down_state.json` is never touched.
- `event_display.json` — written by `event_brain` on startup for the display
  process (`hold_after_resolve_secs`).
