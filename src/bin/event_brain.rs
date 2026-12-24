//! event_brain — the chat-command half of the events module.
//!
//! Registers `!poll` and `!timer`, owns simple chat polls (create/vote/close/
//! delete) and timers, applies optional vote cost debits through
//! `userdb_adjust_score`, and broadcasts poll/timer updates plus generic events
//! to every connected module. Splits the stream, spawns a read loop that answers
//! AuthVerify, acks every pre/in-process stage, and reconnects with backoff —
//! re-registering commands on each fresh session. All pure logic lives in `logic`.

use futures_util::{SinkExt, StreamExt};
use prost::Message;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex as AsyncMutex;
use tokio_tungstenite::tungstenite::protocol::Message as WsMessage;
use tracing::{info, warn};
use tracing_subscriber::FmtSubscriber;

use cockatiel_client::{
    proto::container_for_engine::Payload as EnginePayload,
    proto::container_for_module::Payload as ModulePayload,
    proto::*,
    CockatielClient,
};
use cockatiel_events::logic::{self, Poll, PollCommand, PollStatus, UserInfo};

type WsWriteHalf = futures_util::stream::SplitSink<
    tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    WsMessage,
>;

const CONFIG_PATH: &str = "config.json";
const POLL_COMMAND_NAME: &str = "poll";
const TIMER_COMMAND_NAME: &str = "timer";
const DEFAULT_MODULE_NAME: &str = "events";
const DEFAULT_POLL_CREATOR_ROLE: &str = "mod";
const DEFAULT_POLL_REQUIRED_ROLE: &str = "user";
const DEFAULT_POLL_MIN_RANK: f32 = 0.3;
const DEFAULT_CHAT_VOTING_ENABLED: bool = true;
const DEFAULT_PLATFORM_INTEGRATION_ENABLED: bool = true;
const DEFAULT_POLL_DURATION_SECS: u32 = 300;
const DEFAULT_PLATFORM_POLL_POLL_SECS: u32 = 2;
const DEFAULT_POLL_STATE_PATH: &str = "~/.cockatiel/events/poll_state.json";
/// Old events-era double-down scratch file. Left behind by the removed wager
/// poll mode; removed best-effort on startup. Never points at the predictions
/// module's own `~/.cockatiel/predictions/double_down_state.json`.
const LEGACY_DOUBLE_DOWN_STATE_PATH: &str = "~/.cockatiel/events/double_down_state.json";
const DEFAULT_DISPLAY_BIN: &str = "target/release/event_display";
const DEFAULT_DISPLAY_CONFIG: &str = "event_display.json";
const DEFAULT_RECONNECT_BASE_SECS: u64 = 1;
const DEFAULT_RECONNECT_MAX_SECS: u64 = 30;
const DEFAULT_HOLD_AFTER_RESOLVE_SECS: u64 = 30;

/// Module config convention (like commend's `ensure_defaults`): settings live
/// in config.json's `module_specific` and are created (with defaults) when
/// missing. The connection keys are named `engine_ip`/`engine_port` here and
/// are mirrored into the top-level `ip`/`port` the client loader reads.
#[derive(Debug, Clone)]
struct ModuleSettings {
    engine_ip: String,
    engine_port: u16,
    poll_creator_role: String,
    poll_required_role: String,
    poll_min_rank: f32,
    poll_min_rep: Option<i32>,
    chat_voting_enabled: bool,
    platform_integration_enabled: bool,
    poll_platforms: Vec<String>,
    poll_duration_secs: u32,
    platform_poll_poll_secs: u32,
    poll_state_path: String,
    display_bin: String,
    display_config: String,
    reconnect_base_secs: u64,
    reconnect_max_secs: u64,
    hold_after_resolve_secs: u64,
}

fn ensure_defaults() -> ModuleSettings {
    ensure_defaults_at(CONFIG_PATH)
}

fn ensure_defaults_at(path: &str) -> ModuleSettings {
    let root: Option<serde_json::Value> = std::fs::read_to_string(path)
        .ok()
        .and_then(|data| serde_json::from_str(&data).ok());
    let mut root = root.unwrap_or_else(|| serde_json::json!({}));
    if !root.is_object() {
        root = serde_json::json!({});
    }

    let top_ip = root
        .get("ip")
        .and_then(|v| v.as_str())
        .map(String::from)
        .unwrap_or_else(|| "127.0.0.1".to_string());
    let top_port = root
        .get("port")
        .and_then(|v| v.as_u64())
        .unwrap_or(9734) as u16;

    // Read module_specific (immutable snapshot), then write everything back.
    let ms_read = root
        .get("module_specific")
        .and_then(|m| m.as_object())
        .cloned()
        .unwrap_or_default();

    let engine_ip = ms_read
        .get("engine_ip")
        .and_then(|v| v.as_str())
        .map(String::from)
        .unwrap_or(top_ip);
    let engine_port = ms_read
        .get("engine_port")
        .and_then(|v| v.as_u64())
        .unwrap_or(top_port as u64) as u16;
    let poll_creator_role = ms_read
        .get("poll_creator_role")
        .and_then(|v| v.as_str())
        .map(String::from)
        .unwrap_or_else(|| DEFAULT_POLL_CREATOR_ROLE.to_string());
    let poll_required_role = ms_read
        .get("poll_required_role")
        .and_then(|v| v.as_str())
        .map(String::from)
        .unwrap_or_else(|| DEFAULT_POLL_REQUIRED_ROLE.to_string());
    let poll_min_rank = ms_read
        .get("poll_min_rank")
        .and_then(|v| v.as_f64())
        .map(|v| v as f32)
        .unwrap_or(DEFAULT_POLL_MIN_RANK);
    let poll_min_rep = ms_read
        .get("poll_min_rep")
        .and_then(|v| v.as_i64())
        .map(|v| v as i32);
    let chat_voting_enabled = ms_read
        .get("chat_voting_enabled")
        .and_then(|v| v.as_bool())
        .unwrap_or(DEFAULT_CHAT_VOTING_ENABLED);
    let platform_integration_enabled = ms_read
        .get("platform_integration_enabled")
        .and_then(|v| v.as_bool())
        .unwrap_or(DEFAULT_PLATFORM_INTEGRATION_ENABLED);
    let poll_platforms = ms_read
        .get("poll_platforms")
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|x| x.as_str().map(String::from))
                .collect::<Vec<String>>()
        })
        .unwrap_or_default();
    let poll_duration_secs = ms_read
        .get("poll_duration_secs")
        .and_then(|v| v.as_u64())
        .map(|v| v as u32)
        .filter(|&v| v > 0)
        .unwrap_or(DEFAULT_POLL_DURATION_SECS);
    let platform_poll_poll_secs = ms_read
        .get("platform_poll_poll_secs")
        .and_then(|v| v.as_u64())
        .map(|v| v as u32)
        .filter(|&v| v > 0)
        .unwrap_or(DEFAULT_PLATFORM_POLL_POLL_SECS);
    let poll_state_path = ms_read
        .get("poll_state_path")
        .and_then(|v| v.as_str())
        .filter(|v| !v.trim().is_empty())
        .map(String::from)
        .unwrap_or_else(|| DEFAULT_POLL_STATE_PATH.to_string());
    let display_bin = ms_read
        .get("display_bin")
        .and_then(|v| v.as_str())
        .map(String::from)
        .unwrap_or_else(|| DEFAULT_DISPLAY_BIN.to_string());
    let display_config = ms_read
        .get("display_config")
        .and_then(|v| v.as_str())
        .map(String::from)
        .unwrap_or_else(|| DEFAULT_DISPLAY_CONFIG.to_string());
    let reconnect_base_secs = ms_read
        .get("reconnect_base_secs")
        .and_then(|v| v.as_u64())
        .unwrap_or(DEFAULT_RECONNECT_BASE_SECS);
    let reconnect_max_secs = ms_read
        .get("reconnect_max_secs")
        .and_then(|v| v.as_u64())
        .unwrap_or(DEFAULT_RECONNECT_MAX_SECS);
    let hold_after_resolve_secs = ms_read
        .get("hold_after_resolve_secs")
        .and_then(|v| v.as_u64())
        .unwrap_or(DEFAULT_HOLD_AFTER_RESOLVE_SECS);

    if let Some(obj) = root.as_object_mut() {
        // Connection settings the client loader reads (top-level), kept in sync
        // with the `engine_ip`/`engine_port` keys above.
        obj.entry("ip".to_string()).or_insert_with(|| serde_json::json!(engine_ip));
        obj.entry("port".to_string()).or_insert_with(|| serde_json::json!(engine_port));
        obj.entry("module_name".to_string())
            .or_insert_with(|| serde_json::json!(DEFAULT_MODULE_NAME));
        obj.entry("position".to_string()).or_insert_with(|| serde_json::json!(1));
        obj.entry("priority".to_string()).or_insert_with(|| serde_json::json!(100));
        let ms = obj
            .entry("module_specific".to_string())
            .or_insert_with(|| serde_json::json!({}));
        if let Some(ms) = ms.as_object_mut() {
            ms.entry("engine_ip".to_string()).or_insert_with(|| serde_json::json!(engine_ip));
            ms.entry("engine_port".to_string()).or_insert_with(|| serde_json::json!(engine_port));
            ms.entry("poll_creator_role".to_string())
                .or_insert_with(|| serde_json::json!(poll_creator_role));
            ms.entry("poll_required_role".to_string())
                .or_insert_with(|| serde_json::json!(poll_required_role));
            ms.entry("poll_min_rank".to_string())
                .or_insert_with(|| serde_json::json!(poll_min_rank));
            ms.entry("poll_min_rep".to_string())
                .or_insert(serde_json::Value::Null);
            ms.entry("chat_voting_enabled".to_string())
                .or_insert_with(|| serde_json::json!(chat_voting_enabled));
            ms.entry("platform_integration_enabled".to_string())
                .or_insert_with(|| serde_json::json!(platform_integration_enabled));
            ms.entry("poll_platforms".to_string())
                .or_insert_with(|| serde_json::json!(poll_platforms));
            ms.entry("poll_duration_secs".to_string())
                .or_insert_with(|| serde_json::json!(poll_duration_secs));
            ms.entry("platform_poll_poll_secs".to_string())
                .or_insert_with(|| serde_json::json!(platform_poll_poll_secs));
            ms.entry("poll_state_path".to_string())
                .or_insert_with(|| serde_json::json!(poll_state_path));
            ms.entry("display_bin".to_string()).or_insert_with(|| serde_json::json!(display_bin));
            ms.entry("display_config".to_string())
                .or_insert_with(|| serde_json::json!(display_config));
            ms.entry("reconnect_base_secs".to_string())
                .or_insert_with(|| serde_json::json!(reconnect_base_secs));
            ms.entry("reconnect_max_secs".to_string())
                .or_insert_with(|| serde_json::json!(reconnect_max_secs));
            ms.entry("hold_after_resolve_secs".to_string())
                .or_insert_with(|| serde_json::json!(hold_after_resolve_secs));
        }
        let _ = std::fs::write(path, serde_json::to_string_pretty(&root).unwrap());
    }

    ModuleSettings {
        engine_ip,
        engine_port,
        poll_creator_role,
        poll_required_role,
        poll_min_rank,
        poll_min_rep,
        chat_voting_enabled,
        platform_integration_enabled,
        poll_platforms,
        poll_duration_secs,
        platform_poll_poll_secs,
        poll_state_path,
        display_bin,
        display_config,
        reconnect_base_secs,
        reconnect_max_secs,
        hold_after_resolve_secs,
    }
}

/// Session identity (auth token + module ids) shared between the read loop and
/// the query sender so a reconnect's fresh credentials are picked up by both.
#[derive(Clone)]
struct EngineIdentity {
    auth: String,
    instance: String,
    module: String,
}

/// Encode and send a Container on the shared write half.
async fn send_container(write_shared: &Arc<AsyncMutex<WsWriteHalf>>, container: ContainerForEngine) {
    let mut buf = Vec::new();
    if container.encode(&mut buf).is_ok() {
        let mut w = write_shared.lock().await;
        let _ = w.send(WsMessage::Binary(buf)).await;
    }
}

/// Register the chat command (with its parsed flags) with the engine. Called on
/// every fresh session — the engine forgets a session's commands when the
/// socket drops.
async fn register_commands(
    write_shared: &Arc<AsyncMutex<WsWriteHalf>>,
    identity: &Arc<AsyncMutex<EngineIdentity>>,
) {
    let id = identity.lock().await.clone();
    let commands = ContainerForEngine {
        version: 3,
        auth_token: id.auth,
        module_name: id.module,
        module_instance_uuid7: id.instance,
        payload: Some(EnginePayload::Commands(Commands {
            commands: vec![Command {
                command_name: POLL_COMMAND_NAME.to_string(),
                command_flag: String::new(),
                command_description:
                    "create/close a poll and vote (!poll -c/-create/-new [question] [-1..-6]; default yes/no; -m multi, -cost <n>, -h hidden; -close/-end/-e/-delete)"
                        .to_string(),
                command_flags: vec![
                    Flag {
                        flag_name: "p".to_string(),
                        flag_description: "create: the poll prompt (-p <prompt>)"
                            .to_string(),
                        limiting_type: 0,
                        min_val: 0.0,
                        max_val: 0.0,
                        options: vec![],
                        value: String::new(),
                    },
                    Flag {
                        flag_name: "1".to_string(),
                        flag_description: "option 1 (label on create, vote on bare -1)"
                            .to_string(),
                        limiting_type: 0,
                        min_val: 0.0,
                        max_val: 0.0,
                        options: vec![],
                        value: String::new(),
                    },
                    Flag {
                        flag_name: "2".to_string(),
                        flag_description: "option 2 (label on create, vote on bare -2)"
                            .to_string(),
                        limiting_type: 0,
                        min_val: 0.0,
                        max_val: 0.0,
                        options: vec![],
                        value: String::new(),
                    },
                    Flag {
                        flag_name: "3".to_string(),
                        flag_description: "option 3 (label on create, vote on bare -3)"
                            .to_string(),
                        limiting_type: 0,
                        min_val: 0.0,
                        max_val: 0.0,
                        options: vec![],
                        value: String::new(),
                    },
                    Flag {
                        flag_name: "4".to_string(),
                        flag_description: "option 4 (label on create, vote on bare -4)"
                            .to_string(),
                        limiting_type: 0,
                        min_val: 0.0,
                        max_val: 0.0,
                        options: vec![],
                        value: String::new(),
                    },
                    Flag {
                        flag_name: "5".to_string(),
                        flag_description: "option 5 (label on create, vote on bare -5)"
                            .to_string(),
                        limiting_type: 0,
                        min_val: 0.0,
                        max_val: 0.0,
                        options: vec![],
                        value: String::new(),
                    },
                    Flag {
                        flag_name: "6".to_string(),
                        flag_description: "option 6 (label on create, vote on bare -6)"
                            .to_string(),
                        limiting_type: 0,
                        min_val: 0.0,
                        max_val: 0.0,
                        options: vec![],
                        value: String::new(),
                    },
                    Flag {
                        flag_name: "h".to_string(),
                        flag_description: "create: hide live counts while the poll is open"
                            .to_string(),
                        limiting_type: 0,
                        min_val: 0.0,
                        max_val: 0.0,
                        options: vec![],
                        value: String::new(),
                    },
                    Flag {
                        flag_name: "m".to_string(),
                        flag_description: "create: allow multiple selections per voter (-m)"
                            .to_string(),
                        limiting_type: 0,
                        min_val: 0.0,
                        max_val: 0.0,
                        options: vec![],
                        value: String::new(),
                    },
                    Flag {
                        flag_name: "c".to_string(),
                        flag_description:
                            "create a poll (-c); a numeric value (-c 1000) also sets the first-vote cost"
                                .to_string(),
                        limiting_type: 0,
                        min_val: 0.0,
                        max_val: 0.0,
                        options: vec![],
                        value: String::new(),
                    },
                    Flag {
                        flag_name: "create".to_string(),
                        flag_description: "create: start a poll (alias of -c)".to_string(),
                        limiting_type: 0,
                        min_val: 0.0,
                        max_val: 0.0,
                        options: vec![],
                        value: String::new(),
                    },
                    Flag {
                        flag_name: "prompt".to_string(),
                        flag_description: "create: poll prompt/title (-prompt <text>, alias of -p)"
                            .to_string(),
                        limiting_type: 0,
                        min_val: 0.0,
                        max_val: 0.0,
                        options: vec![],
                        value: String::new(),
                    },
                    Flag {
                        flag_name: "cost".to_string(),
                        flag_description: "create: score cost per vote (-cost <n>)".to_string(),
                        limiting_type: 0,
                        min_val: 0.0,
                        max_val: 0.0,
                        options: vec![],
                        value: String::new(),
                    },
                    Flag {
                        flag_name: "new".to_string(),
                        flag_description: "create: start a poll (alias of -create/-c)".to_string(),
                        limiting_type: 0,
                        min_val: 0.0,
                        max_val: 0.0,
                        options: vec![],
                        value: String::new(),
                    },
                    Flag {
                        flag_name: "close".to_string(),
                        flag_description: "close the active poll (alias of -end)".to_string(),
                        limiting_type: 0,
                        min_val: 0.0,
                        max_val: 0.0,
                        options: vec![],
                        value: String::new(),
                    },
                    Flag {
                        flag_name: "end".to_string(),
                        flag_description: "end the active poll".to_string(),
                        limiting_type: 0,
                        min_val: 0.0,
                        max_val: 0.0,
                        options: vec![],
                        value: String::new(),
                    },
                    Flag {
                        flag_name: "e".to_string(),
                        flag_description: "end the active poll (alias of -end)".to_string(),
                        limiting_type: 0,
                        min_val: 0.0,
                        max_val: 0.0,
                        options: vec![],
                        value: String::new(),
                    },
                    Flag {
                        flag_name: "delete".to_string(),
                        flag_description: "delete the active poll and remove its event".to_string(),
                        limiting_type: 0,
                        min_val: 0.0,
                        max_val: 0.0,
                        options: vec![],
                        value: String::new(),
                    },
                ],
                raw_args: String::new(),
            },
            Command {
                command_name: TIMER_COMMAND_NAME.to_string(),
                command_flag: String::new(),
                command_description:
                    "start a countdown timer — !timer <duration> (e.g. 5m, 90s, 1h30m), or !timer cancel"
                        .to_string(),
                command_flags: vec![],
                raw_args: String::new(),
            },
        ],
            alert_on_unknown_command: true,
        })),
    };
    send_container(write_shared, commands).await;
    info!(
        "registered {} and {} commands",
        POLL_COMMAND_NAME, TIMER_COMMAND_NAME
    );
}

// ── timers ─────────────────────────────────────────────────────────────────

/// Epoch milliseconds.
fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn expand_tilde(path: &str) -> String {
    if let Some(rest) = path.strip_prefix("~/") {
        if let Ok(home) = std::env::var("HOME") {
            return format!("{home}/{rest}");
        }
    } else if path == "~" {
        if let Ok(home) = std::env::var("HOME") {
            return home;
        }
    }
    path.to_string()
}

/// Serialize the active poll for restart persistence.
fn poll_to_json(poll: &Poll) -> serde_json::Value {
    let voters: serde_json::Map<String, serde_json::Value> = poll
        .voters
        .iter()
        .map(|(user, sel)| (user.clone(), serde_json::json!(sel)))
        .collect();
    let platform_counts: serde_json::Map<String, serde_json::Value> = poll
        .platform_counts
        .iter()
        .map(|(platform, counts)| (platform.clone(), serde_json::json!(counts)))
        .collect();
    let platform_status: serde_json::Map<String, serde_json::Value> = poll
        .platform_status
        .iter()
        .map(|(platform, status)| (platform.clone(), serde_json::json!(status)))
        .collect();
    let additive_attempts: serde_json::Map<String, serde_json::Value> = poll
        .additive_attempts
        .iter()
        .map(|(user, n)| (user.clone(), serde_json::json!(n)))
        .collect();
    let vote_log: Vec<serde_json::Value> = poll
        .vote_log
        .iter()
        .map(|r| {
            serde_json::json!({
                "user": r.user,
                "option_indices": r.option_indices,
                "timestamp_ms": r.timestamp_ms,
            })
        })
        .collect();
    serde_json::json!({
        "id": poll.id,
        "prompt": poll.prompt,
        "options": poll.options,
        "votes": poll.votes,
        "voters": voters,
        "platform_counts": platform_counts,
        "platform_status": platform_status,
        "vote_log": vote_log,
        "additive_attempts": additive_attempts,
        "status": match poll.status {
            PollStatus::Open => "open",
            PollStatus::Closed => "closed",
        },
        "winner_index": poll.winner_index,
        "hide_counts": poll.hide_counts,
        "multi": poll.multi,
        "cost": poll.cost,
        "revision": poll.revision,
    })
}

/// Deserialize an open poll; closed/malformed state yields None. Local counts
/// are recomputed from the voters map (numeric revote source of truth) plus the
/// additive vote log so the file can never drift into inconsistent counts.
fn poll_from_json(v: &serde_json::Value) -> Option<Poll> {
    if logic::is_legacy_wager_state(v) {
        return None;
    }
    if v.get("status").and_then(|s| s.as_str()) != Some("open") {
        return None;
    }
    let id = v.get("id")?.as_str()?.to_string();
    let prompt = v
        .get("prompt")
        .and_then(|p| p.as_str())
        .unwrap_or("")
        .to_string();
    let options: Vec<String> = v
        .get("options")?
        .as_array()?
        .iter()
        .filter_map(|o| o.as_str().map(String::from))
        .collect();
    let hide_counts = v.get("hide_counts").and_then(|b| b.as_bool()).unwrap_or(false);
    let multi = v.get("multi").and_then(|b| b.as_bool()).unwrap_or(false);
    let cost = v
        .get("cost")
        .and_then(|c| c.as_i64())
        .map(|c| (c as i32).max(0))
        .unwrap_or(0);
    let revision = v
        .get("revision")
        .and_then(|r| r.as_u64())
        .map(|r| r as u32)
        .filter(|&r| r > 0)
        .unwrap_or(1);
    let mut poll = Poll::new_configured(id, prompt, options, hide_counts, multi, cost);
    poll.revision = revision;
    if let Some(voters) = v.get("voters").and_then(|o| o.as_object()) {
        for (user, raw_sel) in voters {
            let Some(arr) = raw_sel.as_array() else { continue };
            let mut sel: Vec<usize> = arr
                .iter()
                .filter_map(|i| i.as_u64().map(|n| n as usize))
                .filter(|&i| i < poll.options.len())
                .collect();
            sel.sort_unstable();
            sel.dedup();
            if !sel.is_empty() {
                poll.voters.insert(user.clone(), sel);
            }
        }
    }
    if let Some(attempts) = v.get("additive_attempts").and_then(|o| o.as_object()) {
        for (user, raw) in attempts {
            if let Some(n) = raw.as_u64() {
                poll.additive_attempts.insert(user.clone(), n.min(2) as u8);
            }
        }
    }
    if let Some(log) = v.get("vote_log").and_then(|o| o.as_array()) {
        for entry in log {
            let Some(user) = entry.get("user").and_then(|u| u.as_str()) else {
                continue;
            };
            let mut selected: Vec<usize> = entry
                .get("option_indices")
                .and_then(|a| a.as_array())
                .map(|arr| {
                    arr.iter()
                        .filter_map(|i| i.as_u64().map(|n| n as usize))
                        .filter(|&i| i < poll.options.len())
                        .collect()
                })
                .unwrap_or_default();
            selected.sort_unstable();
            selected.dedup();
            if selected.is_empty() {
                continue;
            }
            let timestamp_ms = entry
                .get("timestamp_ms")
                .and_then(|t| t.as_i64())
                .unwrap_or(0);
            poll.vote_log.push(logic::VoteRecord {
                user: user.to_string(),
                option_indices: selected,
                timestamp_ms,
            });
        }
    }
    if let Some(counts) = v.get("platform_counts").and_then(|o| o.as_object()) {
        for (platform, raw) in counts {
            let Some(arr) = raw.as_array() else { continue };
            let mut aligned: Vec<i32> = arr
                .iter()
                .filter_map(|c| c.as_i64().map(|n| n.clamp(0, i32::MAX as i64) as i32))
                .collect();
            aligned.resize(poll.options.len(), 0);
            poll.platform_counts.insert(platform.clone(), aligned);
        }
    }
    if let Some(statuses) = v.get("platform_status").and_then(|o| o.as_object()) {
        for (platform, raw) in statuses {
            if let Some(status) = raw.as_str() {
                poll.platform_status
                    .insert(platform.clone(), status.to_string());
            }
        }
    }
    for sel in poll.voters.values() {
        for &i in sel {
            if let Some(c) = poll.votes.get_mut(i) {
                *c += 1;
            }
        }
    }
    for record in &poll.vote_log {
        for &i in &record.option_indices {
            if let Some(c) = poll.votes.get_mut(i) {
                *c = c.saturating_add(1);
            }
        }
    }
    Some(poll)
}

/// Persist the active open poll atomically (temp + rename), or remove the file
/// when there is no active poll (close).
fn save_poll_state(path: &str, poll: Option<&Poll>) {
    let expanded = expand_tilde(path);
    let target = std::path::PathBuf::from(&expanded);
    match poll {
        Some(poll) => {
            if let Some(parent) = target.parent() {
                if !parent.as_os_str().is_empty() {
                    let _ = std::fs::create_dir_all(parent);
                }
            }
            let tmp = std::path::PathBuf::from(format!("{expanded}.tmp"));
            let data = serde_json::to_string_pretty(&poll_to_json(poll)).unwrap();
            if let Err(e) = std::fs::write(&tmp, data) {
                warn!("[events] failed to write poll state temp file: {e}");
                return;
            }
            if let Err(e) = std::fs::rename(&tmp, &target) {
                // Windows cannot rename over an existing file; replace it.
                let _ = std::fs::remove_file(&target);
                if let Err(e2) = std::fs::rename(&tmp, &target) {
                    let _ = std::fs::remove_file(&tmp);
                    warn!("[events] failed to persist poll state ({} / {}): {e}", e, e2);
                }
            }
        }
        None => {
            if let Err(e) = std::fs::remove_file(&target) {
                if e.kind() != std::io::ErrorKind::NotFound {
                    warn!("[events] failed to remove poll state: {e}");
                }
            }
        }
    }
}

/// Load an open poll persisted before a restart, if present.
fn load_poll_state(path: &str) -> Option<Poll> {
    let expanded = expand_tilde(path);
    let data = std::fs::read_to_string(&expanded).ok()?;
    let v: serde_json::Value = serde_json::from_str(&data).ok()?;
    if logic::is_legacy_wager_state(&v) {
        warn!(
            "[events] legacy wager poll state at {expanded} is unsupported; wager polls moved to !prediction — removing legacy state file"
        );
        if let Err(e) = std::fs::remove_file(&expanded) {
            if e.kind() != std::io::ErrorKind::NotFound {
                warn!("[events] failed to remove legacy wager poll state at {expanded}: {e}");
            }
        }
        return None;
    }
    poll_from_json(&v)
}

/// Remove the old events-era double-down scratch file if it exists. Takes an
/// explicit path so tests stay isolated and the predictions module's file is
/// never touched.
fn cleanup_legacy_double_down_state(path: &str) -> bool {
    let expanded = expand_tilde(path);
    let target = std::path::Path::new(&expanded);
    if !target.exists() {
        return false;
    }
    match std::fs::remove_file(target) {
        Ok(()) => {
            warn!(
                "[events] removed legacy double-down state at {expanded} (wager polls moved to !prediction)"
            );
            true
        }
        Err(e) => {
            warn!(
                "[events] failed to remove legacy double-down state at {expanded}: {e}"
            );
            false
        }
    }
}

/// Everything after `<flag><command>`.
/// Ten years (365-day years). A timer beyond this is almost certainly a typo
/// or an attempt to pin a countdown nobody will ever see expire.
const MAX_TIMER_SECS: u64 = 10 * 365 * 24 * 60 * 60;

fn valid_timer_secs(secs: u64) -> Option<u64> {
    (secs > 0 && secs <= MAX_TIMER_SECS).then_some(secs)
}

/// Parse a duration into seconds: `90`/`90s`, `5m`, `1h`, `1h30m`, `2m30s`.
/// Zero, overflow, and anything over [`MAX_TIMER_SECS`] is invalid.
fn parse_duration(arg: &str) -> Option<u64> {
    let a = arg.split_whitespace().next()?.to_lowercase();
    if a.is_empty() {
        return None;
    }
    if let Ok(n) = a.parse::<u64>() {
        return valid_timer_secs(n);
    }
    let mut total = 0u64;
    let mut num = String::new();
    let mut saw_unit = false;
    for ch in a.chars() {
        if ch.is_ascii_digit() {
            num.push(ch);
        } else if ch == 'h' || ch == 'm' || ch == 's' {
            let n: u64 = num.parse().ok()?;
            let mult = match ch {
                'h' => 3600,
                'm' => 60,
                _ => 1,
            };
            total = total.checked_add(n.checked_mul(mult)?)?;
            if total > MAX_TIMER_SECS {
                return None;
            }
            num.clear();
            saw_unit = true;
        } else {
            return None;
        }
    }
    if !num.is_empty() || !saw_unit {
        return None;
    }
    valid_timer_secs(total)
}

/// Human duration for a confirmation ("1h30m", "5m", "90s").
fn fmt_dur(secs: u64) -> String {
    let (h, m, s) = (secs / 3600, (secs % 3600) / 60, secs % 60);
    let mut out = String::new();
    if h > 0 {
        out.push_str(&format!("{h}h"));
    }
    if m > 0 {
        out.push_str(&format!("{m}m"));
    }
    if s > 0 && h == 0 {
        out.push_str(&format!("{s}s"));
    }
    if out.is_empty() {
        out = "0s".to_string();
    }
    out
}

/// Broadcast a TimerUpdate. The engine relays it to every connected module; the
/// events display renders the countdown.
async fn broadcast_timer(
    write_shared: &Arc<AsyncMutex<WsWriteHalf>>,
    identity: &Arc<AsyncMutex<EngineIdentity>>,
    timer_id: String,
    label: String,
    ends_at_ms: i64,
    cancelled: bool,
) {
    let id = identity.lock().await.clone();
    let container = ContainerForEngine {
        version: 3,
        auth_token: id.auth,
        module_name: id.module,
        module_instance_uuid7: id.instance,
        payload: Some(EnginePayload::TimerUpdate(TimerUpdate {
            timer_id,
            label,
            ends_at_ms,
            cancelled,
        })),
    };
    send_container(write_shared, container).await;
}

#[cfg(test)]
mod timer_tests {
    use super::*;

    #[test]
    fn parses_durations() {
        assert_eq!(parse_duration("90"), Some(90));
        assert_eq!(parse_duration("90s"), Some(90));
        assert_eq!(parse_duration("5m"), Some(300));
        assert_eq!(parse_duration("1h"), Some(3600));
        assert_eq!(parse_duration("1h30m"), Some(5400));
        assert_eq!(parse_duration("2m30s"), Some(150));
        assert_eq!(parse_duration(" 10m extra"), Some(600));
    }

    #[test]
    fn rejects_bad_durations() {
        for bad in ["", "0", "abc", "5x", "m", "5m10", "1h2"] {
            assert!(parse_duration(bad).is_none(), "{bad:?}");
        }
    }

    #[test]
    fn rejects_durations_past_ten_years_without_overflowing() {
        // 10 × 365 days, in the two accepted shapes.
        assert_eq!(parse_duration("87600h"), Some(MAX_TIMER_SECS));
        assert_eq!(parse_duration(&MAX_TIMER_SECS.to_string()), Some(MAX_TIMER_SECS));
        assert_eq!(parse_duration("87601h"), None);
        assert_eq!(parse_duration(&(MAX_TIMER_SECS + 1).to_string()), None);
        assert_eq!(parse_duration("315360001s"), None);
        assert_eq!(parse_duration("999999999999999999999999h"), None);
    }

    #[test]
    fn timer_end_mentions_the_initiator() {
        assert_eq!(timer_end_message("alice"), "⏰ timer ended — @alice");
        assert_eq!(timer_end_message(" @alice "), "⏰ timer ended — @alice");
        assert_eq!(timer_end_message(""), "⏰ timer ended");
    }

    #[test]
    fn formats_durations() {
        assert_eq!(fmt_dur(90), "1m30s");
        assert_eq!(fmt_dur(300), "5m");
        assert_eq!(fmt_dur(3600), "1h");
        assert_eq!(fmt_dur(5400), "1h30m");
    }
}

/// Send a DatabaseQuery (json sql) to the engine.
async fn send_query(
    write_shared: &Arc<AsyncMutex<WsWriteHalf>>,
    identity: &Arc<AsyncMutex<EngineIdentity>>,
    query_id: &str,
    sql: String,
) {
    let id = identity.lock().await.clone();
    let query = ContainerForEngine {
        version: 3,
        auth_token: id.auth,
        module_name: id.module,
        module_instance_uuid7: id.instance,
        payload: Some(EnginePayload::DatabaseQuery(DatabaseQuery {
            query_id: query_id.to_string(),
            sql,
            params: vec![],
        })),
    };
    send_container(write_shared, query).await;
}

/// Project the brain's poll state onto the wire PollUpdate shape.
fn poll_update_for(poll: &Poll) -> PollUpdate {
    let status = match poll.status {
        PollStatus::Open => poll_update::Status::Open as i32,
        PollStatus::Closed => poll_update::Status::Closed as i32,
    };
    let counts = poll.combined_counts();
    PollUpdate {
        poll_id: poll.id.clone(),
        prompt: poll.prompt.clone(),
        options: poll.options.clone(),
        vote_counts: counts.clone(),
        total_votes: poll.total(),
        status,
        winner_index: poll.winner_index,
        hide_counts: poll.hide_counts,
    }
}

/// Broadcast a PollUpdate after every poll state change. The engine relays it
/// to every other connected module (the display window renders it).
async fn broadcast_poll(
    write_shared: &Arc<AsyncMutex<WsWriteHalf>>,
    identity: &Arc<AsyncMutex<EngineIdentity>>,
    poll: &Poll,
) {
    let id = identity.lock().await.clone();
    let container = ContainerForEngine {
        version: 3,
        auth_token: id.auth,
        module_name: id.module,
        module_instance_uuid7: id.instance,
        payload: Some(EnginePayload::PollUpdate(poll_update_for(poll))),
    };
    send_container(write_shared, container).await;
}

/// The active countdown timer as published as a generic event.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ActiveTimer {
    event_id: String,
    label: String,
    ends_at_ms: i64,
    revision: u32,
}

/// Project a poll onto the generic engine event schema. Pure and testable.
fn poll_event(poll: &Poll, revision: u32) -> EventUpdate {
    let is_open = poll.status == PollStatus::Open;
    let hide = is_open && poll.hide_counts;
    let state = match poll.status {
        PollStatus::Open => EventState::Active,
        PollStatus::Closed if poll.winner_index >= 0 => EventState::Resolved,
        PollStatus::Closed => EventState::Closed,
    };
    let priority = if is_open { 10 } else { 5 };
    let counts = poll.combined_counts();
    let mut lines = Vec::new();
    for (i, option) in poll.options.iter().enumerate() {
        let count = if hide {
            "?".to_string()
        } else {
            counts.get(i).copied().unwrap_or(0).to_string()
        };
        lines.push(format!("{}. {}: {}", i + 1, option, count));
    }
    if is_open {
        lines.push(format!(
            "Vote with `!poll -1.. -{}`.",
            poll.options.len()
        ));
    } else if let Some(winner) = usize::try_from(poll.winner_index)
        .ok()
        .and_then(|i| poll.options.get(i))
    {
        lines.push(format!("Winner: {winner}"));
    } else {
        lines.push("No winner (tie).".to_string());
    }
    if hide {
        lines.push("Total votes: hidden".to_string());
    } else {
        lines.push(format!("Total votes: {}", poll.total()));
    }
    if poll.multi {
        lines.push("Multiple choices allowed.".to_string());
    }
    if poll.cost > 0 {
        lines.push(format!(
            "Cost: {} point{} per first vote.",
            poll.cost,
            if poll.cost == 1 { "" } else { "s" }
        ));
    }
    let blocks_json = if poll.options.len() == 2 {
        if hide {
            serde_json::json!([{
                "type": "bar",
                "hidden": true,
            }])
            .to_string()
        } else {
            let segments: Vec<serde_json::Value> = poll
                .options
                .iter()
                .enumerate()
                .map(|(i, label)| {
                    serde_json::json!({
                        "label": label,
                        "value": counts.get(i).copied().unwrap_or(0),
                    })
                })
                .collect();
            serde_json::json!([{
                "type": "bar",
                "segments": segments,
                "total": poll.total(),
            }])
            .to_string()
        }
    } else {
        let items: Vec<serde_json::Value> = poll
            .options
            .iter()
            .enumerate()
            .map(|(i, label)| {
                serde_json::json!({
                    "label": label,
                    "value": counts.get(i).copied().unwrap_or(0),
                })
            })
            .collect();
        serde_json::json!([{
            "type": "bar_list",
            "hidden": hide,
            "items": items,
            "total": poll.total(),
        }])
        .to_string()
    };

    EventUpdate {
        event_id: poll.id.clone(),
        source: String::new(),
        source_instance_uuid7: String::new(),
        revision,
        state: state as i32,
        priority,
        title: poll.prompt.clone(),
        markdown: lines.join("\n"),
        blocks_json,
        schema_version: 1,
        removed: false,
    }
}

/// Project a countdown timer onto the generic engine event schema.
fn timer_event(timer: &ActiveTimer, state: EventState) -> EventUpdate {
    let label = timer.label.trim();
    let title = if label.is_empty() { "Timer" } else { label }.to_string();
    let mut lines = Vec::new();
    if !label.is_empty() {
        lines.push(label.to_string());
    }
    match state {
        EventState::Expired => lines.push("Timer ended.".to_string()),
        EventState::Cancelled => lines.push("Timer cancelled.".to_string()),
        _ => lines.push(format!("Timer ends at {} (epoch ms).", timer.ends_at_ms)),
    }
    let blocks_json = serde_json::json!([{
        "type": "countdown",
        "ends_at_ms": timer.ends_at_ms,
    }])
    .to_string();

    EventUpdate {
        event_id: timer.event_id.clone(),
        source: String::new(),
        source_instance_uuid7: String::new(),
        revision: timer.revision,
        state: state as i32,
        priority: 8,
        title,
        markdown: lines.join("\n"),
        blocks_json,
        schema_version: 1,
        removed: false,
    }
}

/// A stamped-by-engine removal for an event id.
fn removed_event(event_id: &str, state: EventState, revision: u32) -> EventUpdate {
    EventUpdate {
        event_id: event_id.to_string(),
        source: String::new(),
        source_instance_uuid7: String::new(),
        revision,
        state: state as i32,
        priority: 0,
        title: String::new(),
        markdown: String::new(),
        blocks_json: "[]".to_string(),
        schema_version: 1,
        removed: true,
    }
}

/// Authoritative snapshot of this module instance's current events.
fn sync_events(
    poll: Option<&Poll>,
    timer: Option<&ActiveTimer>,
) -> Vec<EventUpdate> {
    let mut events = Vec::new();
    if let Some(poll) = poll {
        events.push(poll_event(poll, poll.revision));
    }
    if let Some(timer) = timer {
        events.push(timer_event(timer, EventState::Active));
    }
    events
}

/// Broadcast a generic EventUpdate (engine stamps origin + relays).
async fn broadcast_event_update(
    write_shared: &Arc<AsyncMutex<WsWriteHalf>>,
    identity: &Arc<AsyncMutex<EngineIdentity>>,
    update: &EventUpdate,
) {
    let id = identity.lock().await.clone();
    let container = ContainerForEngine {
        version: 3,
        auth_token: id.auth,
        module_name: id.module,
        module_instance_uuid7: id.instance,
        payload: Some(EnginePayload::EventUpdate(update.clone())),
    };
    send_container(write_shared, container).await;
}

/// Broadcast an authoritative EventSync snapshot for this module instance.
async fn broadcast_event_sync(
    write_shared: &Arc<AsyncMutex<WsWriteHalf>>,
    identity: &Arc<AsyncMutex<EngineIdentity>>,
    events: Vec<EventUpdate>,
) {
    let id = identity.lock().await.clone();
    let container = ContainerForEngine {
        version: 3,
        auth_token: id.auth,
        module_name: id.module,
        module_instance_uuid7: id.instance,
        payload: Some(EnginePayload::EventSync(EventSync { events })),
    };
    send_container(write_shared, container).await;
}

/// Send a message to the chat via SendToPlatforms. Module authority 0 lets
/// this act on behalf of the voting/command chat actor.
async fn send_to_chat(
    write_shared: &Arc<AsyncMutex<WsWriteHalf>>,
    identity: &Arc<AsyncMutex<EngineIdentity>>,
    chat: &ChatMessage,
    msg: &str,
) {
    let actor_handle = chat
        .user_data
        .as_ref()
        .map(|u| u.username.clone())
        .unwrap_or_default();
    let id = identity.lock().await.clone();
    let send = SendToPlatforms {
        msg: msg.to_string(),
        level: 0, // PlatformSendLevel::Unspecified — routing is by platform string
        module_uuid7: id.instance.clone(),
        pid: String::new(),
        platform: chat.platform.clone(),
        actor_platform: chat.platform.clone(),
        actor_handle,
        actor_uuid7: chat.user_uuid7.clone(),
        channel_id: chat.channel_id.clone(),
        ..Default::default()
    };
    let container = ContainerForEngine {
        version: 3,
        auth_token: id.auth,
        module_name: id.module,
        module_instance_uuid7: id.instance,
        payload: Some(EnginePayload::SendToPlatforms(send)),
    };
    send_container(write_shared, container).await;
}

/// Build the synthetic System ChatMessage injected into the engine pipeline so
/// web-chat/term-chat displays show the same line sent to the platform.
fn system_chat_message(chat: &ChatMessage, text: &str) -> ChatMessage {
    ChatMessage {
        platform: chat.platform.clone(),
        raw_data: Vec::new(),
        raw_message: text.to_string(),
        user_uuid7: String::new(),
        command: None,
        channel_id: chat.channel_id.clone(),
        user_data: Some(UserData {
            username: "System".to_string(),
            ..Default::default()
        }),
    }
}

/// Broadcast a system line to the platform and to web-chat/term-chat displays:
/// (a) SendToPlatforms via send_to_chat, (b) inject an empty-uuid7
/// MessagePreProcess so the engine ingests it as a new message and post-process
/// modules render it.
async fn send_system_message(
    write_shared: &Arc<AsyncMutex<WsWriteHalf>>,
    identity: &Arc<AsyncMutex<EngineIdentity>>,
    chat: &ChatMessage,
    text: &str,
) {
    send_to_chat(write_shared, identity, chat, text).await;
    let id = identity.lock().await.clone();
    let container = ContainerForEngine {
        version: 3,
        auth_token: id.auth,
        module_name: id.module,
        module_instance_uuid7: id.instance,
        payload: Some(EnginePayload::MessagePreProcess(MessagePreProcess {
            message_uuid7: String::new(),
            raw_message: Some(system_chat_message(chat, text)),
            audio: Vec::new(),
            audio_type: String::new(),
        })),
    };
    send_container(write_shared, container).await;
}

/// Post to every platform adapter. `platform: "all"` is routed by the engine;
/// an empty `channel_id` lets each adapter use its configured channel(s). Used
/// for timer completion, which must be visible wherever chat is.
async fn send_to_all_platforms(
    write_shared: &Arc<AsyncMutex<WsWriteHalf>>,
    identity: &Arc<AsyncMutex<EngineIdentity>>,
    actor_uuid7: &str,
    actor_platform: &str,
    actor_handle: &str,
    msg: &str,
) {
    let id = identity.lock().await.clone();
    let send = SendToPlatforms {
        msg: msg.to_string(),
        level: 0,
        module_uuid7: id.instance.clone(),
        pid: String::new(),
        platform: "all".to_string(),
        actor_platform: actor_platform.to_string(),
        actor_handle: actor_handle.to_string(),
        actor_uuid7: actor_uuid7.to_string(),
        channel_id: String::new(),
            ..Default::default()
        };
    let container = ContainerForEngine {
        version: 3,
        auth_token: id.auth,
        module_name: id.module,
        module_instance_uuid7: id.instance,
        payload: Some(EnginePayload::SendToPlatforms(send)),
    };
    send_container(write_shared, container).await;
}

/// The completion line posted to every platform. The @mention is first so it
/// reads/looks like a notification, not an afterthought.
fn timer_end_message(user: &str) -> String {
    let user = user.trim().trim_start_matches('@');
    if user.is_empty() {
        "⏰ timer ended".to_string()
    } else {
        format!("⏰ timer ended — @{user}")
    }
}

/// The chat actor's platform role (projected from UserData).
fn user_info(chat: &ChatMessage) -> Option<UserInfo> {
    chat.user_data.as_ref().map(|u| UserInfo {
        is_sponsor: u.is_sponsor,
        is_moderator: u.is_moderator,
        is_admin: u.is_admin,
        is_owner: u.is_owner,
    })
}

/// Role gate: the actor must meet the configured required role.
fn role_ok(chat: &ChatMessage, required_role: &str) -> bool {
    logic::role_gate(user_info(chat).as_ref(), required_role)
}

/// Best-effort username for logs.
fn handle(chat: &ChatMessage) -> &str {
    chat.user_data
        .as_ref()
        .map(|u| u.username.as_str())
        .unwrap_or("<unknown>")
}

#[derive(Debug, Clone)]
struct PendingPoll {
    platform: String,
    channel_id: String,
    user_uuid7: String,
    prompt: String,
    options: Vec<String>,
    hide_counts: bool,
    multi: bool,
    cost: i32,
}

struct VoteStats {
    rank: f32,
    score: i32,
    merits: i32,
    demerits: i32,
}

/// Read the voter's rank/score/merits/demerits from UserData styling CSS.
/// Missing values default to 0 (rep = merits - demerits = 0).
fn vote_stats(chat: &ChatMessage) -> VoteStats {
    let css = chat
        .user_data
        .as_ref()
        .and_then(|u| u.styling.as_ref())
        .map(|s| &s.css_properties);
    let f32_prop = |key: &str| css.and_then(|c| logic::parse_css_f32(c, key));
    let i32_prop = |key: &str| css.and_then(|c| logic::parse_css_i32(c, key));
    VoteStats {
        rank: f32_prop("rank_value").unwrap_or(0.0),
        score: i32_prop("score").unwrap_or(0),
        merits: i32_prop("merits").unwrap_or(0),
        demerits: i32_prop("demerits").unwrap_or(0),
    }
}

/// Build the `platform_poll_command` SQL payload for an action, or None when
/// native integration is disabled. Pure so tests can assert the exact shape.
fn platform_poll_command_payload(
    settings: &ModuleSettings,
    poll: &Poll,
    action: &str,
    origin_platform: &str,
    origin_channel: &str,
    origin_user: &str,
) -> Option<serde_json::Value> {
    if !settings.platform_integration_enabled {
        return None;
    }
    Some(serde_json::json!({
        "poll_id": poll.id,
        "action": action,
        "title": poll.prompt,
        "options": poll.options,
        "duration_secs": settings.poll_duration_secs,
        "multiple": poll.multi,
        "platforms": settings.poll_platforms,
        "origin_platform": origin_platform,
        "origin_channel": origin_channel,
        "origin_user": origin_user,
    }))
}

/// Exact rejection reply when chat voting is disabled, or None when enabled.
fn chat_voting_rejection(enabled: bool) -> Option<&'static str> {
    if enabled {
        None
    } else {
        Some("chat voting is disabled.")
    }
}

/// Send a `platform_poll_command` to the engine when native integration is on.
#[allow(clippy::too_many_arguments)]
async fn send_platform_poll_command(
    write_shared: &Arc<AsyncMutex<WsWriteHalf>>,
    identity: &Arc<AsyncMutex<EngineIdentity>>,
    settings: &ModuleSettings,
    poll: &Poll,
    action: &str,
    origin_platform: &str,
    origin_channel: &str,
    origin_user: &str,
) {
    let Some(payload) =
        platform_poll_command_payload(settings, poll, action, origin_platform, origin_channel, origin_user)
    else {
        return;
    };
    let sql = payload.to_string();
    send_query(write_shared, identity, "platform_poll_command", sql).await;
    info!(
        "[events] sent platform_poll_command '{}' for poll '{}'",
        action, poll.id
    );
}

#[allow(clippy::too_many_arguments)]
async fn handle_poll_create(
    write_shared: &Arc<AsyncMutex<WsWriteHalf>>,
    identity: &Arc<AsyncMutex<EngineIdentity>>,
    settings: &ModuleSettings,
    chat: &ChatMessage,
    prompt: String,
    options: Vec<String>,
    hide_counts: bool,
    multi: bool,
    cost: i32,
    skip_role_check: bool,
    omit_embedded: bool,
    active_poll: &mut Option<Poll>,
    last_poll_event_id: &mut Option<String>,
) {
    if !skip_role_check && !role_ok(chat, &settings.poll_creator_role) {
        info!(
            "[events] '{}' denied poll create (poll_creator_role '{}')",
            handle(chat),
            settings.poll_creator_role
        );
        return;
    }
    // Supersede an open poll: close it, broadcast its result, tell the
    // platforms to end it, and remove its old event from the event window.
    if let Some(mut old) = active_poll.take() {
        let old_winner = old.close();
        save_poll_state(&settings.poll_state_path, None);
        broadcast_poll(write_shared, identity, &old).await;
        broadcast_event_update(write_shared, identity, &poll_event(&old, old.revision)).await;
        send_platform_poll_command(write_shared, identity, settings, &old, "end", &chat.platform, &chat.channel_id, &chat.user_uuid7).await;
        let old_removed_rev = old.revision.saturating_add(1);
        broadcast_event_update(
            write_shared,
            identity,
            &removed_event(&old.id, EventState::Closed, old_removed_rev),
        )
        .await;
        last_poll_event_id.take();
        info!(
            "[events] superseded old poll '{}' (winner {:?})",
            old.prompt, old_winner
        );
    }
    let poll = Poll::new_configured(
        logic::new_uuid7(),
        prompt,
        options,
        hide_counts,
        multi,
        cost,
    );
    if let Some(prev) = last_poll_event_id.take() {
        if prev != poll.id {
            broadcast_event_update(
                write_shared,
                identity,
                &removed_event(&prev, EventState::Cancelled, 0),
            )
            .await;
        }
    }
    *last_poll_event_id = Some(poll.id.clone());
    *active_poll = Some(poll);
    let a = active_poll.as_ref().unwrap();
    broadcast_poll(write_shared, identity, a).await;
    broadcast_event_update(write_shared, identity, &poll_event(a, a.revision)).await;
    save_poll_state(&settings.poll_state_path, Some(a));
    if !omit_embedded {
        send_platform_poll_command(
            write_shared,
            identity,
            settings,
            a,
            "create",
            &chat.platform,
            &chat.channel_id,
            &chat.user_uuid7,
        )
        .await;
    }
    let mut msg = if a.prompt.trim().is_empty() {
        format!(
            "Poll started — vote with !poll yes/no or !poll -1 .. -{}.",
            a.options.len()
        )
    } else {
        format!(
            "Poll started: {} — vote with !poll yes/no or !poll -1 .. -{}.",
            a.prompt,
            a.options.len()
        )
    };
    if a.multi {
        msg.push_str(" Multiple choices allowed.");
    }
    if a.cost > 0 {
        msg.push_str(&format!(
            " Cost: {} point{} per first vote.",
            a.cost,
            if a.cost == 1 { "" } else { "s" }
        ));
    }
    send_system_message(write_shared, identity, chat, &msg).await;
    info!(
        "[events] '{}' created poll '{}' with {} option(s){}",
        handle(chat),
        if a.prompt.is_empty() { "<empty>" } else { a.prompt.as_str() },
        a.options.len(),
        if a.hide_counts { " (counts hidden)" } else { "" }
    );
}

#[allow(clippy::too_many_arguments)]
async fn handle_poll_vote(
    write_shared: &Arc<AsyncMutex<WsWriteHalf>>,
    identity: &Arc<AsyncMutex<EngineIdentity>>,
    settings: &ModuleSettings,
    chat: &ChatMessage,
    option_indices: Vec<usize>,
    additive: bool,
    active_poll: &mut Option<Poll>,
) {
    if let Some(reply) = chat_voting_rejection(settings.chat_voting_enabled) {
        send_to_chat(write_shared, identity, chat, reply).await;
        info!("[events] '{}' vote rejected: chat voting disabled", handle(chat));
        return;
    }
    let Some(poll) = active_poll.as_mut() else {
        info!("[events] '{}' voted but no poll is open", handle(chat));
        send_to_chat(write_shared, identity, chat, "Vote rejected: no poll is open.").await;
        return;
    };
    if poll.status != PollStatus::Open {
        info!("[events] '{}' voted but the poll is not open", handle(chat));
        send_to_chat(write_shared, identity, chat, "Vote rejected: this poll is closed.").await;
        return;
    }
    if additive && poll.options.len() < 2 {
        send_to_chat(
            write_shared,
            identity,
            chat,
            "Vote rejected: yes/no voting requires at least 2 options.",
        )
        .await;
        info!(
            "[events] '{}' yes/no vote rejected: poll has < 2 options",
            handle(chat)
        );
        return;
    }
    let uuid = chat.user_uuid7.clone();
    if uuid.is_empty() {
        info!("[events] '{}' vote rejected: no user_uuid7", handle(chat));
        return;
    }
    let stats = vote_stats(chat);
    if let Err(err) = logic::vote_gate(
        user_info(chat).as_ref(),
        stats.rank,
        stats.merits,
        stats.demerits,
        &settings.poll_required_role,
        settings.poll_min_rank,
        settings.poll_min_rep,
    ) {
        let msg = format!("Vote rejected: {}.", err.message());
        send_to_chat(write_shared, identity, chat, &msg).await;
        info!("[events] '{}' vote rejected by gate: {:?}", handle(chat), err);
        return;
    }
    let option_count = poll.options.len();
    // Additive yes/no votes are a fresh vote each message, so cost applies to
    // each one; numeric votes keep first-vote-only charging.
    let is_first = additive || !poll.has_voted(&uuid);
    let charged = match logic::vote_cost(is_first, poll.cost, stats.score) {
        Ok(c) => c,
        Err(logic::VoteCostError::InsufficientScore) => {
            let msg = format!(
                "Vote rejected: not enough score — this vote costs {} point{} (you have {}).",
                poll.cost,
                if poll.cost == 1 { "" } else { "s" },
                stats.score
            );
            send_to_chat(write_shared, identity, chat, &msg).await;
            info!(
                "[events] '{}' vote rejected: score {} < cost {}",
                handle(chat), stats.score, poll.cost
            );
            return;
        }
    };
    let cast_result = if additive {
        poll.cast_additive_vote(&uuid, &option_indices, now_ms())
    } else {
        poll.cast_vote(&uuid, &option_indices)
    };
    match cast_result {
        Ok(result) => {
            broadcast_poll(write_shared, identity, poll).await;
            broadcast_event_update(write_shared, identity, &poll_event(poll, poll.revision)).await;
            save_poll_state(&settings.poll_state_path, Some(poll));
            if charged > 0 {
                debit_score(write_shared, identity, &uuid, charged, "poll vote").await;
            }
            let msg = logic::vote_confirmation(poll, &result, charged);
            send_system_message(write_shared, identity, chat, &msg).await;
            info!(
                "[events] '{}' vote {:?} on '{}' — {:?}{}",
                handle(chat),
                result.outcome,
                poll.prompt,
                result.selected,
                if charged > 0 {
                    format!(" (charged {})", charged)
                } else {
                    String::new()
                }
            );
        }
        Err(err) => {
            let msg = format!("Vote rejected: {}.", err.message(option_count));
            send_to_chat(write_shared, identity, chat, &msg).await;
            info!(
                "[events] '{}' vote rejected on '{}': {:?}",
                handle(chat), poll.prompt, err
            );
        }
    }
}

async fn handle_poll_close(
    write_shared: &Arc<AsyncMutex<WsWriteHalf>>,
    identity: &Arc<AsyncMutex<EngineIdentity>>,
    settings: &ModuleSettings,
    chat: &ChatMessage,
    active_poll: &mut Option<Poll>,
) {
    if !role_ok(chat, &settings.poll_creator_role) {
        info!(
            "[events] '{}' denied poll close (poll_creator_role '{}')",
            handle(chat),
            settings.poll_creator_role
        );
        return;
    }
    if active_poll.as_ref().is_none() {
        info!("[events] '{}' tried to close a poll but none is open", handle(chat));
        return;
    }
    let Some(mut poll) = active_poll.take() else {
        return;
    };
    let winner = poll.close();
    save_poll_state(&settings.poll_state_path, None);
    broadcast_poll(write_shared, identity, &poll).await;
    broadcast_event_update(write_shared, identity, &poll_event(&poll, poll.revision)).await;
    send_platform_poll_command(write_shared, identity, settings, &poll, "end", &chat.platform, &chat.channel_id, &chat.user_uuid7).await;
    let counts = poll.combined_counts();
    let results = poll
        .options
        .iter()
        .enumerate()
        .map(|(i, opt)| format!("{}: {}", opt, counts.get(i).copied().unwrap_or(0)))
        .collect::<Vec<_>>()
        .join(", ");
    let msg = match winner {
        Some(i) => format!(
            "Poll '{}' closed — winner: {} ({} votes). Results: {}.",
            poll.prompt,
            poll.options[i],
            counts.get(i).copied().unwrap_or(0),
            results
        ),
        None => format!(
            "Poll '{}' closed — no winner (tie). Results: {}.",
            poll.prompt, results
        ),
    };
    send_system_message(write_shared, identity, chat, &msg).await;
    info!(
        "[events] '{}' closed poll '{}' — winner {:?}",
        handle(chat),
        poll.prompt,
        winner
    );
}

async fn handle_poll_delete(
    write_shared: &Arc<AsyncMutex<WsWriteHalf>>,
    identity: &Arc<AsyncMutex<EngineIdentity>>,
    settings: &ModuleSettings,
    chat: &ChatMessage,
    active_poll: &mut Option<Poll>,
) {
    if !role_ok(chat, &settings.poll_creator_role) {
        info!(
            "[events] '{}' denied poll delete (poll_creator_role '{}')",
            handle(chat),
            settings.poll_creator_role
        );
        return;
    }
    let Some(mut poll) = active_poll.take() else {
        info!("[events] '{}' tried to delete a poll but none is open", handle(chat));
        return;
    };
    let _ = poll.close();
    save_poll_state(&settings.poll_state_path, None);
    // Do NOT broadcast a closed PollUpdate here: it would reveal the results
    // of a hidden poll on delete. The removal below tells displays to clear.
    let removed_rev = poll.revision.saturating_add(1);
    broadcast_event_update(
        write_shared,
        identity,
        &removed_event(&poll.id, EventState::Closed, removed_rev),
    )
    .await;
    send_platform_poll_command(write_shared, identity, settings, &poll, "delete", &chat.platform, &chat.channel_id, &chat.user_uuid7).await;
    let prompt = if poll.prompt.trim().is_empty() {
        "Poll"
    } else {
        poll.prompt.as_str()
    };
    send_system_message(
        write_shared,
        identity,
        chat,
        &format!("Poll '{prompt}' deleted."),
    )
    .await;
    info!("[events] '{}' deleted poll '{}'", handle(chat), poll.prompt);
}

async fn debit_score(
    write_shared: &Arc<AsyncMutex<WsWriteHalf>>,
    identity: &Arc<AsyncMutex<EngineIdentity>>,
    user: &str,
    amount: i32,
    reason: &str,
) {
    if amount <= 0 {
        return;
    }
    let sql = serde_json::json!({
        "uuid7": user,
        "delta": -amount,
        "reason": reason,
    })
    .to_string();
    send_query(write_shared, identity, "userdb_adjust_score", sql).await;
}

/// Keep the poller's view of the active poll id in sync with state.
fn sync_active_poll_id(
    active_poll: &Option<Poll>,
    slot: &Arc<std::sync::Mutex<Option<String>>>,
) {
    *slot.lock().unwrap() = active_poll
        .as_ref()
        .filter(|p| p.status == PollStatus::Open)
        .map(|p| p.id.clone());
}

/// Resolve the display binary. The engine launches prebuilt modules with the
/// module data dir as cwd, so a relative `target/release/event_display` from
/// the manifest/config would not exist from there; prefer the sibling of the
/// running brain binary, then the path relative to cwd (cargo run / install dir).
fn resolve_display_bin(configured: &str) -> PathBuf {
    let p = Path::new(configured);
    if p.is_absolute() || p.exists() {
        return p.to_path_buf();
    }
    if let Ok(exe) = std::env::current_exe() {
        if let Some(dir) = exe.parent() {
            if let Some(name) = p.file_name() {
                let sibling = dir.join(name);
                if sibling.exists() {
                    return sibling;
                }
            }
            let mut ancestor = Some(dir);
            for _ in 0..3 {
                if let Some(d) = ancestor {
                    let candidate = d.join(p);
                    if candidate.exists() {
                        return candidate;
                    }
                    ancestor = d.parent();
                }
            }
        }
    }
    p.to_path_buf()
}

/// Write the display's connection config and keep the display window alive:
/// respawn it (with backoff) if the binary is missing or dies. Inherited env
/// carries COCKATIEL_PIN / COCKATIEL_TLS_CERT to the child.
async fn display_supervisor(settings: &ModuleSettings) {
    let mut backoff = settings.reconnect_base_secs;
    loop {
        let cfg = serde_json::json!({
            "ip": settings.engine_ip,
            "port": settings.engine_port,
            "module_name": "event-display",
            "position": 1,
            "priority": 100,
            "module_specific": {
                "hold_after_resolve_secs": settings.hold_after_resolve_secs,
            },
        });
        let _ = std::fs::write(
            &settings.display_config,
            serde_json::to_string_pretty(&cfg).unwrap(),
        );
        // The engine launches event_brain with a per-launch COCKATIEL_SECRET JWT
        // minted for the `events` module. The display is a separate identity
        // (`event-display`), so it must authenticate with the PIN, not inherit
        // the parent's name-bound token.
        // The display config lives at the plain `event_display.json` (written
        // below); don't let dev-mode config prefixes make the child look for a
        // different file and fall back to an unnamed default config.
        match std::process::Command::new(resolve_display_bin(&settings.display_bin))
            .env_remove("COCKATIEL_SECRET")
            .env_remove("COCKATIEL_DEV")
            .env_remove("COCKATIEL_NOCLEAR")
            .spawn()
        {
            Ok(mut child) => {
                info!("[events] display spawned (pid {})", child.id());
                backoff = settings.reconnect_base_secs;
                let _ = child.wait();
                warn!("[events] display exited — respawning...");
            }
            Err(e) => {
                warn!(
                    "[events] display spawn failed ({}): retrying in {}s",
                    e, backoff
                );
            }
        }
        tokio::time::sleep(Duration::from_secs(backoff)).await;
        backoff = (backoff * 2).min(settings.reconnect_max_secs);
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let subscriber = FmtSubscriber::builder()
        .with_max_level(tracing::Level::INFO)
        .with_ansi(false)
        .with_writer(std::io::stderr)
        .finish();
    tracing::subscriber::set_global_default(subscriber).unwrap();

    let settings = ensure_defaults();
    cleanup_legacy_double_down_state(LEGACY_DOUBLE_DOWN_STATE_PATH);
    let client = CockatielClient::connect(CONFIG_PATH).await?;
    let (write, read) = client.stream.split();
    let write_shared: Arc<AsyncMutex<WsWriteHalf>> = Arc::new(AsyncMutex::new(write));
    info!("events module connected as '{}'", client.config.module_name);
    let identity: Arc<AsyncMutex<EngineIdentity>> = Arc::new(AsyncMutex::new(EngineIdentity {
        auth: client.auth_token.clone(),
        instance: client.instance_uuid7.clone(),
        module: client.config.module_name.clone(),
    }));

    // Display supervisor: write event_display.json and keep the window
    // alive (respawn with backoff on exit). Runs for the lifetime of the brain.
    let display_settings = settings.clone();
    tokio::spawn(async move {
        display_supervisor(&display_settings).await;
    });

    let settings_for_task = settings.clone();
    let write_for_task = Arc::clone(&write_shared);
    let identity_for_task = Arc::clone(&identity);

    // Read loop + engine-session supervisor. Poll and timer state live here
    // and survive socket drops.
    tokio::spawn(async move {
        let mut read = read;
        let mut active_poll: Option<Poll> =
            load_poll_state(&settings_for_task.poll_state_path);
        if let Some(poll) = &active_poll {
            info!(
                "[events] restored open poll '{}' ({} option(s))",
                poll.prompt,
                poll.options.len()
            );
        }
        let mut pending_poll: Option<PendingPoll> = None;
        let mut last_poll_event_id: Option<String> = None;
        let active_timer: Arc<std::sync::Mutex<Option<ActiveTimer>>> =
            Arc::new(std::sync::Mutex::new(None));
        // The pending timer-completion post. A new timer or !timer cancel
        // aborts it, so only the current timer can announce completion.
        let mut timer_task: Option<tokio::task::JoinHandle<()>> = None;
        let active_poll_id: Arc<std::sync::Mutex<Option<String>>> = Arc::new(
            std::sync::Mutex::new(
                active_poll
                    .as_ref()
                    .filter(|p| p.status == PollStatus::Open)
                    .map(|p| p.id.clone()),
            ),
        );
        // Periodic native poll status polling while a poll is open.
        {
            let write = Arc::clone(&write_for_task);
            let identity = Arc::clone(&identity_for_task);
            let slot = Arc::clone(&active_poll_id);
            let enabled = settings_for_task.platform_integration_enabled;
            let secs = u64::from(settings_for_task.platform_poll_poll_secs.max(1));
            tokio::spawn(async move {
                if !enabled {
                    return;
                }
                loop {
                    tokio::time::sleep(Duration::from_secs(secs)).await;
                    let pid = slot.lock().unwrap().clone();
                    if let Some(pid) = pid {
                        let sql = serde_json::json!({ "poll_id": pid }).to_string();
                        send_query(&write, &identity, "platform_poll_status", sql).await;
                    }
                }
            });
        }
        // Keep the active poll's event card fresh so the event-window does not
        // drop it as stale while the poll is still open. It stays on screen
        // until the poll is resolved (closed/deleted).
        {
            let write = Arc::clone(&write_for_task);
            let identity = Arc::clone(&identity_for_task);
            let path = settings_for_task.poll_state_path.clone();
            tokio::spawn(async move {
                loop {
                    tokio::time::sleep(Duration::from_secs(30)).await;
                    if let Some(poll) = load_poll_state(&path) {
                        if poll.status == PollStatus::Open {
                            broadcast_event_update(
                                &write,
                                &identity,
                                &poll_event(&poll, poll.revision),
                            )
                            .await;
                            broadcast_poll(&write, &identity, &poll).await;
                        }
                    }
                }
            });
        }
        loop {
            // Fresh session (initial connect + every reconnect): register the
            // command — the engine forgets commands when a socket drops.
            register_commands(&write_for_task, &identity_for_task).await;
            let timer_snapshot = active_timer.lock().unwrap().clone();
            let snapshot = sync_events(
                active_poll.as_ref(),
                timer_snapshot.as_ref(),
            );
            broadcast_event_sync(&write_for_task, &identity_for_task, snapshot).await;
            if let Some(poll) = &active_poll {
                broadcast_poll(&write_for_task, &identity_for_task, poll).await;
            }
            loop {
                let Some(msg) = read.next().await else { break };
                let data = match msg {
                    Ok(WsMessage::Binary(d)) => d,
                    Ok(WsMessage::Close(_)) => {
                        info!("Engine closed connection");
                        break;
                    }
                    Ok(_) => continue,
                    Err(e) => {
                        warn!("Engine WebSocket error: {}", e);
                        break;
                    }
                };
                let Ok(container) = ContainerForModule::decode(data.as_ref()) else { continue };
                let id = identity_for_task.lock().await.clone();
                match container.payload {
                    Some(ModulePayload::AuthVerify(_)) => {
                        let reply = ContainerForEngine {
                            version: 3,
                            auth_token: id.auth.clone(),
                            module_name: id.module.clone(),
                            module_instance_uuid7: id.instance.clone(),
                            payload: Some(EnginePayload::AuthVerify(AuthVerify {
                                cur_auth: id.auth.clone(),
                            })),
                        };
                        send_container(&write_for_task, reply).await;
                    }
                    Some(ModulePayload::DatabaseQueryResult(res)) => {
                        match res.query_id.as_str() {
                            "userdb_adjust_score" if !res.success => {
                                warn!("[events] userdb_adjust_score failed: {}", res.error);
                            }
                            "platform_poll_command" => {
                                if res.success {
                                    info!("[events] platform_poll_command accepted");
                                } else {
                                    warn!("[events] platform_poll_command failed: {}", res.error);
                                }
                            }
                            q if q.starts_with("platform_poll_status") => {
                                if !res.success {
                                    warn!("[events] platform_poll_status failed: {}", res.error);
                                    continue;
                                }
                                let blob = String::from_utf8_lossy(&res.result_blob);
                                let reports = logic::parse_platform_reports(&blob);
                                let mut changed = false;
                                let mut close_local = false;
                                if let Some(poll) = active_poll.as_mut() {
                                    if poll.status == PollStatus::Open {
                                        for report in &reports {
                                            if report.poll_id != poll.id {
                                                continue;
                                            }
                                            if !report.ok || !report.error.is_empty() {
                                                warn!(
                                                    "[events] platform poll report failed for '{}': ok={} error='{}'",
                                                    report.platform, report.ok, report.error
                                                );
                                                continue;
                                            }
                                            if poll.apply_platform_report(report) {
                                                changed = true;
                                            }
                                        }
                                        if changed {
                                            if poll.all_platforms_closed() {
                                                poll.close();
                                                close_local = true;
                                            }
                                            let closed_event = poll_event(poll, poll.revision);
                                            broadcast_poll(&write_for_task, &identity_for_task, poll).await;
                                            broadcast_event_update(
                                                &write_for_task,
                                                &identity_for_task,
                                                &closed_event,
                                            )
                                            .await;

                                            info!(
                                                "[events] platform poll report updated '{}' (total {})",
                                                poll.prompt,
                                                poll.total()
                                            );
                                        }
                                    }
                                }
                                if close_local {
                                    save_poll_state(&settings_for_task.poll_state_path, None);
                                    active_poll = None;
                                } else if changed {
                                    if let Some(poll) = active_poll.as_ref() {
                                        save_poll_state(
                                            &settings_for_task.poll_state_path,
                                            Some(poll),
                                        );
                                    }
                                }
                                sync_active_poll_id(&active_poll, &active_poll_id);
                            }
                            _ => {}
                        }
                    }
                    Some(ModulePayload::MessagePreProcess(pre)) => {
                        let MessagePreProcess {
                            message_uuid7: uuid,
                            raw_message,
                            audio,
                            audio_type,
                        } = pre;
                        // Receipt ping: confirm delivery to the engine
                        // IMMEDIATELY (pure ack, separate from the stage echo
                        // below) so the engine doesn't resend.
                        if !uuid.is_empty() {
                            let receipt = ContainerForEngine {
                                version: 3,
                                auth_token: id.auth.clone(),
                                module_name: id.module.clone(),
                                module_instance_uuid7: id.instance.clone(),
                                payload: Some(EnginePayload::MessageAck(MessageAck {
                                    message_uuid7: uuid.clone(),
                                })),
                            };
                            send_container(&write_for_task, receipt).await;
                        }
                        if let Some(chat) = &raw_message {
                            // Pending 5+ option poll confirmation: only the creator
                            // in the origin channel can answer; any other message
                            // from them (or an invalid reply) cancels the poll.
                            if let Some(pending) = pending_poll.clone() {
                                let same_context = chat.platform == pending.platform
                                    && chat.channel_id == pending.channel_id
                                    && !pending.user_uuid7.is_empty()
                                    && chat.user_uuid7 == pending.user_uuid7;
                                if same_context {
                                    pending_poll = None;
                                    let reply = chat.raw_message.trim().to_lowercase();
                                    let yes = matches!(
                                        reply.as_str(),
                                        "yes" | "yee" | "y" | "yis" | "yur"
                                    );
                                    let no = matches!(
                                        reply.as_str(),
                                        "no" | "nu" | "n" | "nop" | "nope" | "noe"
                                    );
                                    if yes {
                                        handle_poll_create(
                                            &write_for_task,
                                            &identity_for_task,
                                            &settings_for_task,
                                            chat,
                                            pending.prompt,
                                            pending.options,
                                            pending.hide_counts,
                                            pending.multi,
                                            pending.cost,
                                            true,
                                            true,
                                            &mut active_poll,
                                            &mut last_poll_event_id,
                                        )
                                        .await;
                                        sync_active_poll_id(&active_poll, &active_poll_id);
                                    } else {
                                        let msg = if no {
                                            "Poll cancelled."
                                        } else {
                                            "Poll cancelled — expected yes/y or no/n."
                                        };
                                        send_system_message(
                                            &write_for_task,
                                            &identity_for_task,
                                            chat,
                                            msg,
                                        )
                                        .await;
                                    }
                                    continue;
                                }
                            }
                            if let Some(cmd) = &chat.command {
                                if cmd.command_name == POLL_COMMAND_NAME {
                                    // `!poll` — simple single/multi-choice polls.
                                    // The engine flags carry create options/flags,
                                    // bare -N vote flags, and -close/-end/-delete.
                                    let flags: Vec<(String, String)> = cmd
                                        .command_flags
                                        .iter()
                                        .map(|f| (f.flag_name.clone(), f.value.clone()))
                                        .collect();
                                    let raw_args = cmd.raw_args.as_str();
                                    let parsed = logic::parse_poll_command(raw_args, &flags);
                                    if parsed == PollCommand::None {
                                        if let Some(warning) =
                                            logic::poll_create_error(raw_args, &flags)
                                        {
                                            send_system_message(
                                                &write_for_task,
                                                &identity_for_task,
                                                chat,
                                                &warning,
                                            )
                                            .await;
                                        } else if let Some(hint) =
                                            logic::wager_deprecation_hint(raw_args, &flags)
                                        {
                                            send_system_message(
                                                &write_for_task,
                                                &identity_for_task,
                                                chat,
                                                &hint,
                                            )
                                            .await;
                                        }
                                    }
                                    match parsed {
                                        PollCommand::Create {
                                            prompt,
                                            options,
                                            hide_counts,
                                            multi,
                                            cost,
                                        } => {
                                            if !role_ok(chat, &settings_for_task.poll_creator_role) {
                                                info!(
                                                    "[events] '{}' denied poll create (poll_creator_role '{}')",
                                                    handle(chat),
                                                    settings_for_task.poll_creator_role
                                                );
                                            } else if options.len() < 2 {
                                                send_system_message(
                                                    &write_for_task,
                                                    &identity_for_task,
                                                    chat,
                                                    "A poll needs at least 2 options — add -2 <option>.",
                                                )
                                                .await;
                                            } else if options.len() > 4 {
                                                pending_poll = Some(PendingPoll {
                                                    platform: chat.platform.clone(),
                                                    channel_id: chat.channel_id.clone(),
                                                    user_uuid7: chat.user_uuid7.clone(),
                                                    prompt,
                                                    options,
                                                    hide_counts,
                                                    multi,
                                                    cost,
                                                });
                                                send_system_message(
                                                    &write_for_task,
                                                    &identity_for_task,
                                                    chat,
                                                    "Most platforms can't support this many options, would you like to omit embedded polls (yes/y) or no, cancel this poll? (n)",
                                                )
                                                .await;
                                            } else {
                                                handle_poll_create(
                                                    &write_for_task,
                                                    &identity_for_task,
                                                    &settings_for_task,
                                                    chat,
                                                    prompt,
                                                    options,
                                                    hide_counts,
                                                    multi,
                                                    cost,
                                                    true,
                                                    false,
                                                    &mut active_poll,
                                                    &mut last_poll_event_id,
                                                )
                                                .await;
                                                sync_active_poll_id(&active_poll, &active_poll_id);
                                            }
                                        }
                                        PollCommand::Vote {
                                            option_indices,
                                            additive,
                                        } => {
                                            handle_poll_vote(
                                                &write_for_task,
                                                &identity_for_task,
                                                &settings_for_task,
                                                chat,
                                                option_indices,
                                                additive,
                                                &mut active_poll,
                                            )
                                            .await;
                                            sync_active_poll_id(&active_poll, &active_poll_id);
                                        }
                                        PollCommand::End => {
                                            handle_poll_close(
                                                &write_for_task,
                                                &identity_for_task,
                                                &settings_for_task,
                                                chat,
                                                &mut active_poll,
                                            )
                                            .await;
                                            sync_active_poll_id(&active_poll, &active_poll_id);
                                        }
                                        PollCommand::Delete => {
                                            handle_poll_delete(
                                                &write_for_task,
                                                &identity_for_task,
                                                &settings_for_task,
                                                chat,
                                                &mut active_poll,
                                            )
                                            .await;
                                            sync_active_poll_id(&active_poll, &active_poll_id);
                                        }
                                        PollCommand::None => {}
                                    }
                                } else if cmd.command_name == TIMER_COMMAND_NAME {
                                    let arg = cmd.raw_args.trim().to_lowercase();
                                    if arg == "cancel" || arg == "stop" {
                                        if let Some(task) = timer_task.take() {
                                            task.abort();
                                        }
                                        let prev = active_timer.lock().unwrap().take();
                                        let clear_id = prev
                                            .as_ref()
                                            .map(|t| t.event_id.clone())
                                            .unwrap_or_else(logic::new_uuid7);
                                        broadcast_timer(
                                            &write_for_task,
                                            &identity_for_task,
                                            clear_id,
                                            String::new(),
                                            0,
                                            true,
                                        )
                                        .await;
                                        if let Some(prev) = prev {
                                            let removed_rev = prev.revision.saturating_add(1);
                                            broadcast_event_update(
                                                &write_for_task,
                                                &identity_for_task,
                                                &removed_event(
                                                    &prev.event_id,
                                                    EventState::Cancelled,
                                                    removed_rev,
                                                ),
                                            )
                                            .await;
                                        }
                                        send_to_chat(
                                            &write_for_task,
                                            &identity_for_task,
                                            chat,
                                            "⏳ timer cleared",
                                        )
                                        .await;
                                    } else if let Some(secs) = parse_duration(&arg) {
                                        if let Some(task) = timer_task.take() {
                                            task.abort();
                                        }
                                        let prev = active_timer.lock().unwrap().take();
                                        if let Some(prev) = prev {
                                            let removed_rev = prev.revision.saturating_add(1);
                                            broadcast_event_update(
                                                &write_for_task,
                                                &identity_for_task,
                                                &removed_event(
                                                    &prev.event_id,
                                                    EventState::Cancelled,
                                                    removed_rev,
                                                ),
                                            )
                                            .await;
                                        }
                                        let ends = now_ms() + (secs as i64) * 1000;
                                        let event_id = logic::new_uuid7();
                                        broadcast_timer(
                                            &write_for_task,
                                            &identity_for_task,
                                            event_id.clone(),
                                            String::new(),
                                            ends,
                                            false,
                                        )
                                        .await;
                                        let timer = ActiveTimer {
                                            event_id: event_id.clone(),
                                            label: String::new(),
                                            ends_at_ms: ends,
                                            revision: 1,
                                        };
                                        *active_timer.lock().unwrap() = Some(timer.clone());
                                        broadcast_event_update(
                                            &write_for_task,
                                            &identity_for_task,
                                            &timer_event(&timer, EventState::Active),
                                        )
                                        .await;
                                        send_to_chat(
                                            &write_for_task,
                                            &identity_for_task,
                                            chat,
                                            &format!("⏳ timer set for {}", fmt_dur(secs)),
                                        )
                                        .await;
                                        // Completion is announced on EVERY
                                        // platform and mentions the initiator.
                                        // The task is aborted if this timer is
                                        // replaced or cancelled.
                                        let actor_uuid7 = chat.user_uuid7.clone();
                                        let actor_platform = chat.platform.clone();
                                        let actor_handle = handle(chat).to_string();
                                        let message = timer_end_message(&actor_handle);
                                        let write = write_for_task.clone();
                                        let identity = identity_for_task.clone();
                                        let active_timer_task = Arc::clone(&active_timer);
                                        let expired = ActiveTimer {
                                            event_id: event_id.clone(),
                                            revision: timer.revision.saturating_add(1),
                                            ..timer
                                        };
                                        timer_task = Some(tokio::spawn(async move {
                                            tokio::time::sleep(Duration::from_secs(secs)).await;
                                            send_to_all_platforms(
                                                &write,
                                                &identity,
                                                &actor_uuid7,
                                                &actor_platform,
                                                &actor_handle,
                                                &message,
                                            )
                                            .await;
                                            broadcast_event_update(
                                                &write,
                                                &identity,
                                                &timer_event(&expired, EventState::Expired),
                                            )
                                            .await;
                                            let mut guard = active_timer_task.lock().unwrap();
                                            if guard
                                                .as_ref()
                                                .map(|t| t.event_id.as_str())
                                                == Some(event_id.as_str())
                                            {
                                                *guard = None;
                                            }
                                        }));
                                    } else {
                                        send_to_chat(
                                            &write_for_task,
                                            &identity_for_task,
                                            chat,
                                            "invalid duration — max 10 years (e.g. 5m, 90s, 1h30m)",
                                        )
                                        .await;
                                    }
                                }
                            }
                        }
                        // ALWAYS ack the pre-process stage: echo the raw
                        // ChatMessage back with the same message_uuid7 so the
                        // engine advances instead of stalling until the timeout
                        // sweep — on every path, command or not.
                        let ack = ContainerForEngine {
                            version: 3,
                            auth_token: id.auth.clone(),
                            module_name: id.module.clone(),
                            module_instance_uuid7: id.instance.clone(),
                            payload: Some(EnginePayload::MessagePreProcess(MessagePreProcess {
                                message_uuid7: uuid,
                                raw_message,
                                audio,
                                audio_type,
                            })),
                        };
                        send_container(&write_for_task, ack).await;
                    }
                    Some(ModulePayload::MessageInProcess(process)) => {
                        // Receipt ping: confirm delivery to the engine
                        // IMMEDIATELY (pure ack, separate from the stage echo
                        // below) so the engine doesn't resend.
                        if !process.message_uuid7.is_empty() {
                            let receipt = ContainerForEngine {
                                version: 3,
                                auth_token: id.auth.clone(),
                                module_name: id.module.clone(),
                                module_instance_uuid7: id.instance.clone(),
                                payload: Some(EnginePayload::MessageAck(MessageAck {
                                    message_uuid7: process.message_uuid7.clone(),
                                })),
                            };
                            send_container(&write_for_task, receipt).await;
                        }
                        // Pass-through ack of the in-process stage so it never
                        // stalls.
                        let ack = ContainerForEngine {
                            version: 3,
                            auth_token: id.auth.clone(),
                            module_name: id.module.clone(),
                            module_instance_uuid7: id.instance.clone(),
                            payload: Some(EnginePayload::MessageInProcess(MessageInProcess {
                                message_uuid7: process.message_uuid7,
                                raw_message: process.raw_message,
                                processed_message: process.processed_message,
                                abandon_message: process.abandon_message,
                                audio: process.audio,
                                audio_type: process.audio_type,
                            })),
                        };
                        send_container(&write_for_task, ack).await;
                    }
                    Some(ModulePayload::Shutdown(_)) => {
                        info!("Engine requested shutdown — exiting");
                        std::process::exit(0);
                    }
                    _ => {}
                }
            }

            // The engine connection dropped — reconnect with backoff instead
            // of leaving the module unresponsive.
            info!("Engine disconnected — reconnecting...");
            let mut backoff = settings_for_task.reconnect_base_secs;
            loop {
                tokio::time::sleep(Duration::from_secs(backoff)).await;
                match CockatielClient::connect(CONFIG_PATH).await {
                    Ok(conn) => {
                        info!("Reconnected to engine");
                        let (w, r) = conn.stream.split();
                        *write_for_task.lock().await = w;
                        *identity_for_task.lock().await = EngineIdentity {
                            auth: conn.auth_token,
                            instance: conn.instance_uuid7,
                            module: conn.config.module_name,
                        };
                        read = r;
                        break; // back to outer loop → re-register the command
                    }
                    Err(e) => {
                        warn!("Engine reconnect failed: {} — retrying in {}s", e, backoff);
                        backoff = (backoff * 2).min(settings_for_task.reconnect_max_secs);
                    }
                }
            }
        }
    });

    // The read-loop task owns the socket + state; main just keeps the process
    // alive.
    loop {
        tokio::time::sleep(Duration::from_secs(3600)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cockatiel_client::proto::{UserData, UserStylingTemplate};
    use std::collections::HashMap;

    fn poll(options: &[&str]) -> Poll {
        Poll::new(
            "poll-1".to_string(),
            "Best game?".to_string(),
            options.iter().map(|s| s.to_string()).collect(),
            false,
        )
    }

    fn chat_with_css(platform: &str, channel: &str, css: Option<Vec<(&str, &str)>>) -> ChatMessage {
        let styling = css.map(|pairs| {
            let mut props = HashMap::new();
            for (k, v) in pairs {
                props.insert(k.to_string(), v.to_string());
            }
            UserStylingTemplate {
                css_properties: props,
            }
        });
        ChatMessage {
            platform: platform.to_string(),
            raw_data: vec![1, 2, 3],
            raw_message: "!poll -1".to_string(),
            user_uuid7: "u1".to_string(),
            command: None,
            channel_id: channel.to_string(),
            user_data: Some(UserData {
                username: "alice".to_string(),
                styling,
                ..Default::default()
            }),
        }
    }

    #[test]
    fn poll_update_projection_maps_open_poll() {
        let mut p = poll(&["A", "B"]);
        p.hide_counts = true;
        p.cast_vote("u1", &[0]).unwrap();
        let upd = poll_update_for(&p);
        assert_eq!(upd.poll_id, "poll-1");
        assert_eq!(upd.prompt, "Best game?");
        assert_eq!(upd.options, vec!["A".to_string(), "B".to_string()]);
        assert_eq!(upd.vote_counts, vec![1, 0]);
        assert_eq!(upd.total_votes, 1);
        assert_eq!(upd.status, poll_update::Status::Open as i32);
        assert_eq!(upd.winner_index, -1);
        assert!(upd.hide_counts);
    }

    #[test]
    fn poll_update_projection_maps_closed_poll_with_winner() {
        let mut p = poll(&["A", "B"]);
        p.cast_vote("u1", &[1]).unwrap();
        p.close();
        let upd = poll_update_for(&p);
        assert_eq!(upd.status, poll_update::Status::Closed as i32);
        assert_eq!(upd.winner_index, 1);
        assert_eq!(upd.vote_counts, vec![0, 1]);
        assert_eq!(upd.total_votes, 1);
    }

    #[test]
    fn system_chat_message_builds_empty_uuid_system_message() {
        let chat = chat_with_css("twitch", "chan-1", None);
        let msg = system_chat_message(&chat, "Vote counted: A");
        assert_eq!(msg.platform, "twitch");
        assert_eq!(msg.channel_id, "chan-1");
        assert!(msg.raw_data.is_empty());
        assert_eq!(msg.raw_message, "Vote counted: A");
        assert!(msg.user_uuid7.is_empty());
        assert!(msg.command.is_none());
        let ud = msg.user_data.expect("system user_data");
        assert_eq!(ud.username, "System");
    }

    #[test]
    fn vote_stats_reads_css_and_defaults_missing_to_zero() {
        let chat = chat_with_css(
            "twitch",
            "c",
            Some(vec![
                ("rank_value", "0.6"),
                ("score", "120"),
                ("merits", "9"),
                ("demerits", "2"),
            ]),
        );
        let stats = vote_stats(&chat);
        assert_eq!(stats.rank, 0.6);
        assert_eq!(stats.score, 120);
        assert_eq!(stats.merits, 9);
        assert_eq!(stats.demerits, 2);

        let bare = chat_with_css("twitch", "c", None);
        let stats = vote_stats(&bare);
        assert_eq!(stats.rank, 0.0);
        assert_eq!(stats.score, 0);
        assert_eq!(stats.merits, 0);
        assert_eq!(stats.demerits, 0);
    }

    #[test]
    fn vote_confirmation_reflects_outcome_and_cost() {
        let mut p = Poll::new_configured(
            "poll-1".to_string(),
            "Best game?".to_string(),
            vec!["A".to_string(), "B".to_string()],
            false,
            false,
            10,
        );
        let first = p.cast_vote("u1", &[0]).unwrap();
        assert_eq!(first.outcome, logic::VoteOutcome::FirstVote);
        let msg = logic::vote_confirmation(&p, &first, 10);
        assert!(msg.contains("counted"));
        assert!(msg.contains("A"));
        assert!(msg.contains("cost: 10 points"));

        let changed = p.cast_vote("u1", &[1]).unwrap();
        assert_eq!(changed.outcome, logic::VoteOutcome::Changed);
        let msg = logic::vote_confirmation(&p, &changed, 0);
        assert!(msg.contains("updated"));
        assert!(msg.contains("B"));
        assert!(!msg.contains("cost"));

        let unchanged = p.cast_vote("u1", &[1]).unwrap();
        assert_eq!(unchanged.outcome, logic::VoteOutcome::Unchanged);
        let msg = logic::vote_confirmation(&p, &unchanged, 0);
        assert!(msg.contains("unchanged"));
        assert!(msg.contains("B"));
    }

    #[test]
    fn poll_state_persists_and_roundtrips_multi_poll() {
        let path = std::env::temp_dir()
            .join(format!("cockatiel-poll-state-{}.json", logic::new_uuid7()))
            .to_string_lossy()
            .to_string();
        let mut p = Poll::new_configured(
            "poll-42".to_string(),
            "Which map?".to_string(),
            vec!["Dust2".to_string(), "Mirage".to_string(), "Inferno".to_string()],
            true,
            true,
            7,
        );
        p.cast_vote("u1", &[0, 2]).unwrap();
        p.cast_vote("u2", &[1]).unwrap();
        p.cast_vote("u1", &[1, 2]).unwrap();

        save_poll_state(&path, Some(&p));
        let loaded = load_poll_state(&path).expect("open poll should load");
        assert_eq!(loaded, p);
        assert_eq!(loaded.revision, p.revision);
        assert_eq!(loaded.votes, vec![0, 2, 1]);
        assert!(loaded.multi);
        assert_eq!(loaded.cost, 7);
        assert!(loaded.hide_counts);

        save_poll_state(&path, None);
        assert!(!std::path::Path::new(&path).exists());
        assert!(load_poll_state(&path).is_none());
    }

    #[test]
    fn poll_state_load_recomputes_counts_and_ignores_closed_or_malformed() {
        let path = std::env::temp_dir()
            .join(format!("cockatiel-poll-state-{}.json", logic::new_uuid7()))
            .to_string_lossy()
            .to_string();
        let p = poll(&["A", "B"]);
        // Tampered counts must not win over the voters map.
        let mut p2 = p.clone();
        p2.cast_vote("u1", &[1]).unwrap();
        let mut v = poll_to_json(&p2);
        v["votes"] = serde_json::json!([99, 99]);
        std::fs::write(&path, serde_json::to_string(&v).unwrap()).unwrap();
        let loaded = load_poll_state(&path).unwrap();
        assert_eq!(loaded.votes, vec![0, 1]);

        v["status"] = serde_json::json!("closed");
        std::fs::write(&path, serde_json::to_string(&v).unwrap()).unwrap();
        assert!(load_poll_state(&path).is_none());

        std::fs::write(&path, "not json").unwrap();
        assert!(load_poll_state(&path).is_none());
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn legacy_wager_poll_state_is_not_loaded_and_file_is_removed() {
        let path = temp_file("legacy-wager-poll-state");
        let legacy = serde_json::json!({
            "id": "poll-1",
            "prompt": "Wager?",
            "options": ["A", "B"],
            "status": "open",
            "wager": true,
            "wagers": {"u1": {"option_index": 0, "amount": 100}},
            "votes": [1, 0]
        });
        let raw = serde_json::to_string_pretty(&legacy).unwrap();
        std::fs::write(&path, &raw).unwrap();
        assert!(poll_from_json(&legacy).is_none());
        assert!(load_poll_state(&path).is_none());
        assert!(
            !std::path::Path::new(&path).exists(),
            "legacy wager state file must be removed, not left behind"
        );

        // A non-empty wagers map alone also marks legacy wager state.
        let only_wagers = serde_json::json!({
            "id": "poll-2",
            "prompt": "Wager?",
            "options": ["A", "B"],
            "status": "open",
            "wagers": {"u1": 100}
        });
        assert!(poll_from_json(&only_wagers).is_none());

        // Normal simple poll state still loads.
        let normal = poll(&["A", "B"]);
        let normal_json = poll_to_json(&normal);
        std::fs::write(&path, serde_json::to_string(&normal_json).unwrap()).unwrap();
        let loaded = load_poll_state(&path).expect("normal poll loads");
        assert_eq!(loaded.prompt, "Best game?");
        assert_eq!(loaded.options, vec!["A".to_string(), "B".to_string()]);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn legacy_double_down_scratch_file_is_removed_best_effort() {
        let path = temp_file("legacy-dd-state");
        // Missing file is a no-op.
        assert!(!cleanup_legacy_double_down_state(&path));
        std::fs::write(&path, "{}").unwrap();
        assert!(std::path::Path::new(&path).exists());
        assert!(cleanup_legacy_double_down_state(&path));
        assert!(!std::path::Path::new(&path).exists());
        // Second call is a no-op once removed.
        assert!(!cleanup_legacy_double_down_state(&path));
        // Explicit events-era default stays separate from the predictions file.
        assert_eq!(
            LEGACY_DOUBLE_DOWN_STATE_PATH,
            "~/.cockatiel/events/double_down_state.json"
        );
        assert!(!LEGACY_DOUBLE_DOWN_STATE_PATH.contains("predictions"));
    }

    #[test]
    fn expand_tilde_expands_home_prefix() {
        if let Ok(home) = std::env::var("HOME") {
            assert_eq!(expand_tilde("~/x/y.json"), format!("{home}/x/y.json"));
        }
        assert_eq!(expand_tilde("/abs/path.json"), "/abs/path.json");
    }
    #[test]
    fn poll_event_maps_open_hidden_multi_poll() {
        let mut p = Poll::new_configured(
            "poll-1".to_string(),
            "Best game?".to_string(),
            vec!["A".to_string(), "B".to_string()],
            true,
            true,
            5,
        );
        p.cast_vote("u1", &[0]).unwrap();
        let upd = poll_event(&p, p.revision);
        assert_eq!(upd.event_id, "poll-1");
        assert_eq!(upd.revision, p.revision);
        assert_eq!(upd.state, EventState::Active as i32);
        assert_eq!(upd.priority, 10);
        assert_eq!(upd.title, "Best game?");
        assert_eq!(upd.schema_version, 1);
        assert!(!upd.removed);
        assert!(upd.markdown.contains("1. A: ?"));
        assert!(upd.markdown.contains("Total votes: hidden"));
        assert!(upd.markdown.contains("Multiple choices allowed"));
        assert!(upd.markdown.contains("Cost: 5 points"));
        assert!(upd.markdown.contains("!poll -1.. -2"));
        let blocks: serde_json::Value = serde_json::from_str(&upd.blocks_json).unwrap();
        assert_eq!(blocks[0]["type"], "bar");
        assert_eq!(blocks[0]["hidden"], true);
        assert!(blocks[0].get("segments").is_none());
        assert!(blocks[0].get("items").is_none());
    }

    #[test]
    fn poll_event_two_option_visible_is_head_to_head_bar() {
        let mut p = Poll::new_configured(
            "poll-1".to_string(),
            "Best game?".to_string(),
            vec!["A".to_string(), "B".to_string()],
            false,
            false,
            0,
        );
        p.cast_vote("u1", &[0]).unwrap();
        p.cast_vote("u2", &[0]).unwrap();
        p.cast_vote("u3", &[1]).unwrap();
        let upd = poll_event(&p, p.revision);
        let blocks: serde_json::Value = serde_json::from_str(&upd.blocks_json).unwrap();
        assert_eq!(blocks[0]["type"], "bar");
        assert!(blocks[0].get("hidden").is_none());
        assert_eq!(blocks[0]["segments"][0]["label"], "A");
        assert_eq!(blocks[0]["segments"][0]["value"], 2);
        assert_eq!(blocks[0]["segments"][1]["label"], "B");
        assert_eq!(blocks[0]["segments"][1]["value"], 1);
        assert_eq!(blocks[0]["total"], 3);
    }

    #[test]
    fn poll_event_more_than_two_options_stays_bar_list() {
        let mut p = poll(&["A", "B", "C"]);
        p.cast_vote("u1", &[0]).unwrap();
        let upd = poll_event(&p, p.revision);
        let blocks: serde_json::Value = serde_json::from_str(&upd.blocks_json).unwrap();
        assert_eq!(blocks[0]["type"], "bar_list");
        assert_eq!(blocks[0]["items"].as_array().unwrap().len(), 3);
    }

    #[test]
    fn poll_event_maps_closed_resolved_and_tie() {
        let mut p = poll(&["A", "B"]);
        p.cast_vote("u1", &[1]).unwrap();
        p.close();
        let upd = poll_event(&p, p.revision);
        assert_eq!(upd.state, EventState::Resolved as i32);
        assert_eq!(upd.priority, 5);
        assert!(upd.markdown.contains("Winner: B"));
        assert!(upd.markdown.contains("Total votes: 1"));
        let blocks: serde_json::Value = serde_json::from_str(&upd.blocks_json).unwrap();
        assert_eq!(blocks[0]["type"], "bar");
        assert!(blocks[0].get("hidden").is_none());
        assert_eq!(blocks[0]["segments"][1]["value"], 1);

        let mut tie = poll(&["A", "B"]);
        tie.close();
        let upd = poll_event(&tie, tie.revision);
        assert_eq!(upd.state, EventState::Closed as i32);
        assert!(upd.markdown.contains("No winner"));
    }

    #[test]
    fn poll_event_hidden_poll_reveals_results_when_closed() {
        let mut p = Poll::new_configured(
            "poll-1".to_string(),
            "Best game?".to_string(),
            vec!["A".to_string(), "B".to_string()],
            true,
            false,
            0,
        );
        p.cast_vote("u1", &[0]).unwrap();
        let open = poll_event(&p, p.revision);
        let open_blocks: serde_json::Value = serde_json::from_str(&open.blocks_json).unwrap();
        assert_eq!(open_blocks[0]["type"], "bar");
        assert_eq!(open_blocks[0]["hidden"], true);
        assert!(open_blocks[0].get("segments").is_none());

        p.close();
        let closed = poll_event(&p, p.revision);
        let closed_blocks: serde_json::Value = serde_json::from_str(&closed.blocks_json).unwrap();
        assert_eq!(closed_blocks[0]["type"], "bar");
        assert!(closed_blocks[0].get("hidden").is_none());
        assert_eq!(closed_blocks[0]["segments"][0]["value"], 1);
        assert_eq!(closed_blocks[0]["segments"][1]["value"], 0);
    }

    #[test]
    fn poll_revision_increments_on_vote_change_and_close() {
        let mut p = poll(&["A", "B"]);
        assert_eq!(p.revision, 1);
        p.cast_vote("u1", &[0]).unwrap();
        assert_eq!(p.revision, 2);
        p.cast_vote("u1", &[1]).unwrap();
        assert_eq!(p.revision, 3);
        p.cast_vote("u1", &[1]).unwrap();
        assert_eq!(p.revision, 3);
        p.close();
        assert_eq!(p.revision, 4);
    }

    #[test]
    fn timer_event_maps_countdown_and_removal() {
        let timer = ActiveTimer {
            event_id: "timer-1".to_string(),
            label: "Break".to_string(),
            ends_at_ms: 123_456,
            revision: 1,
        };
        let upd = timer_event(&timer, EventState::Active);
        assert_eq!(upd.event_id, "timer-1");
        assert_eq!(upd.state, EventState::Active as i32);
        assert_eq!(upd.priority, 8);
        assert_eq!(upd.title, "Break");
        assert!(upd.markdown.contains("123456"));
        let blocks: serde_json::Value = serde_json::from_str(&upd.blocks_json).unwrap();
        assert_eq!(blocks[0]["type"], "countdown");
        assert_eq!(blocks[0]["ends_at_ms"], 123_456);

        let expired = ActiveTimer {
            revision: 2,
            ..timer.clone()
        };
        let upd = timer_event(&expired, EventState::Expired);
        assert_eq!(upd.state, EventState::Expired as i32);
        assert!(upd.markdown.contains("ended"));

        let removed = removed_event("timer-1", EventState::Cancelled, 3);
        assert!(removed.removed);
        assert_eq!(removed.event_id, "timer-1");
        assert_eq!(removed.state, EventState::Cancelled as i32);
    }

    #[test]
    fn sync_events_snapshots_active_events_only() {
        assert!(sync_events(None, None).is_empty());

        let p = poll(&["A", "B"]);
        let timer = ActiveTimer {
            event_id: "timer-1".to_string(),
            label: String::new(),
            ends_at_ms: 1000,
            revision: 1,
        };
        let events = sync_events(Some(&p), Some(&timer));
        let ids: Vec<&str> = events.iter().map(|e| e.event_id.as_str()).collect();
        assert_eq!(ids, vec!["poll-1", "timer-1"]);
        assert_eq!(events[0].state, EventState::Active as i32);
        assert_eq!(events[1].state, EventState::Active as i32);
    }


    fn temp_file(prefix: &str) -> String {
        std::env::temp_dir()
            .join(format!("{prefix}-{}.json", logic::new_uuid7()))
            .to_string_lossy()
            .to_string()
    }

    fn test_settings() -> ModuleSettings {
        ModuleSettings {
            engine_ip: "127.0.0.1".to_string(),
            engine_port: 9734,
            poll_creator_role: "mod".to_string(),
            poll_required_role: "user".to_string(),
            poll_min_rank: DEFAULT_POLL_MIN_RANK,
            poll_min_rep: None,
            chat_voting_enabled: DEFAULT_CHAT_VOTING_ENABLED,
            platform_integration_enabled: DEFAULT_PLATFORM_INTEGRATION_ENABLED,
            poll_platforms: Vec::new(),
            poll_duration_secs: DEFAULT_POLL_DURATION_SECS,
            platform_poll_poll_secs: DEFAULT_PLATFORM_POLL_POLL_SECS,
            poll_state_path: temp_file("poll-state"),
            display_bin: DEFAULT_DISPLAY_BIN.to_string(),
            display_config: DEFAULT_DISPLAY_CONFIG.to_string(),
            reconnect_base_secs: DEFAULT_RECONNECT_BASE_SECS,
            reconnect_max_secs: DEFAULT_RECONNECT_MAX_SECS,
            hold_after_resolve_secs: DEFAULT_HOLD_AFTER_RESOLVE_SECS,
        }
    }

    #[test]
    fn ensure_defaults_backfills_new_keys_and_preserves_existing_min_rank() {
        let path = temp_file("events-config");
        std::fs::write(
            &path,
            serde_json::json!({ "module_specific": { "poll_min_rank": 0.0 } }).to_string(),
        )
        .unwrap();
        let settings = ensure_defaults_at(&path);
        assert_eq!(settings.poll_min_rank, 0.0, "existing 0.0 must be preserved");
        assert!(settings.chat_voting_enabled);
        assert!(settings.platform_integration_enabled);
        assert!(settings.poll_platforms.is_empty());
        assert_eq!(settings.poll_duration_secs, 300);
        assert_eq!(settings.platform_poll_poll_secs, 2);

        let saved: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        let ms = &saved["module_specific"];
        assert_eq!(ms["poll_min_rank"], 0.0);
        assert!(ms.get("double_down_state_path").is_none());
        assert!(ms.get("command_flag").is_none());
        assert!(ms.get("wager_exponent").is_none());
        assert!(ms.get("creator_role").is_none());
        assert!(ms.get("bet_min").is_none());
        assert!(ms.get("bet_max").is_none());
        assert_eq!(ms["chat_voting_enabled"], true);
        assert_eq!(ms["platform_integration_enabled"], true);
        assert_eq!(ms["poll_platforms"], serde_json::json!([]));
        assert_eq!(ms["poll_duration_secs"], 300);
        assert_eq!(ms["platform_poll_poll_secs"], 2);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn ensure_defaults_fills_missing_min_rank_and_clamps_nonpositive_durations() {
        let path = temp_file("events-config");
        std::fs::write(
            &path,
            serde_json::json!({
                "module_specific": {
                    "poll_duration_secs": 0,
                    "platform_poll_poll_secs": 0
                }
            })
            .to_string(),
        )
        .unwrap();
        let settings = ensure_defaults_at(&path);
        assert_eq!(settings.poll_min_rank, 0.3);
        assert_eq!(settings.poll_duration_secs, 300);
        assert_eq!(settings.platform_poll_poll_secs, 2);
        let _ = std::fs::remove_file(&path);

        let path = temp_file("events-config");
        std::fs::write(
            &path,
            serde_json::json!({
                "module_specific": {
                    "poll_min_rank": 0.5,
                    "chat_voting_enabled": false,
                    "platform_integration_enabled": false,
                    "poll_platforms": ["twitch", "discord"],
                    "poll_duration_secs": 45,
                    "platform_poll_poll_secs": 5
                }
            })
            .to_string(),
        )
        .unwrap();
        let settings = ensure_defaults_at(&path);
        assert_eq!(settings.poll_min_rank, 0.5);
        assert!(!settings.chat_voting_enabled);
        assert!(!settings.platform_integration_enabled);
        assert_eq!(settings.poll_platforms, vec!["twitch", "discord"]);
        assert_eq!(settings.poll_duration_secs, 45);
        assert_eq!(settings.platform_poll_poll_secs, 5);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn default_vote_gate_rank_is_point_three() {
        assert_eq!(DEFAULT_POLL_MIN_RANK, 0.3);
        let basic = UserInfo::default();
        assert_eq!(
            logic::vote_gate(
                Some(&basic),
                0.29,
                0,
                0,
                "user",
                DEFAULT_POLL_MIN_RANK,
                None
            ),
            Err(logic::VoteGateError::Rank)
        );
        assert_eq!(
            logic::vote_gate(
                Some(&basic),
                0.3,
                0,
                0,
                "user",
                DEFAULT_POLL_MIN_RANK,
                None
            ),
            Ok(())
        );
    }

    #[test]
    fn chat_voting_toggle_replies_with_exact_message() {
        assert_eq!(chat_voting_rejection(true), None);
        assert_eq!(
            chat_voting_rejection(false),
            Some("chat voting is disabled.")
        );
    }

    #[test]
    fn combined_counts_projection_updates_poll_update_and_event() {
        let mut p = poll(&["A", "B"]);
        p.cast_vote("u1", &[0]).unwrap();
        let report = logic::PlatformPollReport::from_json(&serde_json::json!({
            "platform": "twitch",
            "poll_id": "poll-1",
            "ok": true,
            "status": "active",
            "counts": [3, 7]
        }))
        .unwrap();
        assert!(p.apply_platform_report(&report));

        let upd = poll_update_for(&p);
        assert_eq!(upd.vote_counts, vec![4, 7]);
        assert_eq!(upd.total_votes, 11);

        let ev = poll_event(&p, p.revision);
        assert!(ev.markdown.contains("1. A: 4"));
        assert!(ev.markdown.contains("2. B: 7"));
        assert!(ev.markdown.contains("Total votes: 11"));
        let blocks: serde_json::Value = serde_json::from_str(&ev.blocks_json).unwrap();
        assert_eq!(blocks[0]["type"], "bar");
        assert_eq!(blocks[0]["segments"][0]["value"], 4);
        assert_eq!(blocks[0]["segments"][1]["value"], 7);
        assert_eq!(blocks[0]["total"], 11);
    }

    #[test]
    fn poll_state_roundtrips_vote_log_and_platform_counts() {
        let path = temp_file("poll-state");
        let mut p = poll(&["A", "B"]);
        p.cast_vote("u1", &[0]).unwrap();
        p.cast_additive_vote("u2", &[1], 12345).unwrap();
        let report = logic::PlatformPollReport::from_json(&serde_json::json!({
            "platform": "twitch",
            "poll_id": "poll-1",
            "ok": true,
            "status": "active",
            "counts": [2, 3]
        }))
        .unwrap();
        p.apply_platform_report(&report);

        save_poll_state(&path, Some(&p));
        let loaded = load_poll_state(&path).expect("poll loads");
        assert_eq!(loaded, p);
        assert_eq!(loaded.votes, vec![1, 1]);
        assert_eq!(loaded.vote_log.len(), 1);
        assert_eq!(loaded.vote_log[0].timestamp_ms, 12345);
        assert_eq!(loaded.platform_counts["twitch"], vec![2, 3]);
        assert_eq!(loaded.combined_counts(), vec![3, 4]);
        assert_eq!(loaded.total(), 7);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn platform_poll_command_payload_actions_toggle_and_supersede() {
        let settings = test_settings();
        let mut old = poll(&["A", "B"]);
        old.id = "old-poll".to_string();
        let mut new_poll = Poll::new_configured(
            "new-poll".to_string(),
            "New?".to_string(),
            vec!["Yes".to_string(), "No".to_string()],
            false,
            true,
            0,
        );
        new_poll.prompt = "New?".to_string();

        let end_old = platform_poll_command_payload(&settings, &old, "end", "discord", "chan-1", "user-1").unwrap();
        let create_new = platform_poll_command_payload(&settings, &new_poll, "create", "discord", "chan-1", "user-1").unwrap();
        assert_eq!(end_old["action"], "end");
        assert_eq!(end_old["poll_id"], "old-poll");
        assert_eq!(create_new["action"], "create");
        assert_eq!(create_new["poll_id"], "new-poll");
        assert_eq!(create_new["title"], "New?");
        assert_eq!(create_new["options"], serde_json::json!(["Yes", "No"]));
        assert_eq!(create_new["duration_secs"], 300);
        assert_eq!(create_new["multiple"], true);
        assert_eq!(create_new["platforms"], serde_json::json!([]));

        let del = platform_poll_command_payload(&settings, &old, "delete", "discord", "chan-1", "user-1").unwrap();
        assert_eq!(del["action"], "delete");
        assert_eq!(del["poll_id"], "old-poll");

        let mut disabled = test_settings();
        disabled.platform_integration_enabled = false;
        assert!(platform_poll_command_payload(&disabled, &old, "end", "discord", "chan-1", "user-1").is_none());
        assert!(platform_poll_command_payload(&disabled, &new_poll, "create", "discord", "chan-1", "user-1").is_none());

        let mut custom = test_settings();
        custom.poll_platforms = vec!["twitch".to_string()];
        custom.poll_duration_secs = 90;
        let payload = platform_poll_command_payload(&custom, &new_poll, "create", "discord", "chan-1", "user-1").unwrap();
        assert_eq!(payload["platforms"], serde_json::json!(["twitch"]));
        assert_eq!(payload["duration_secs"], 90);
    }

}
