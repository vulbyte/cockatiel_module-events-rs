//! event_brain — the chat-command half of the predictions module.
//!
//! Registers `!pred`, owns the one in-memory prediction, answers the actor's
//! score via `prediction_get_score` (correlating each DatabaseQueryResult back
//! to the pending bet), applies parimutuel payouts / refunds through
//! `userdb_adjust_score`, and broadcasts a `PredictionUpdate` bar after every
//! state change so every connected module (the display window) re-renders.
//! Modeled on cockatiel_module-commend-rs: split the stream, spawn a read loop
//! that answers AuthVerify, surfaces DatabaseQueryResult failures, acks every
//! pre/in-process stage, and reconnects with backoff — re-registering the
//! command on each fresh session. All pure logic lives in `logic`.

use futures_util::{SinkExt, StreamExt};
use prost::Message;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::Mutex as AsyncMutex;
use tokio_tungstenite::tungstenite::protocol::Message as WsMessage;
use tracing::{info, warn};
use tracing_subscriber::FmtSubscriber;

use cockatiel_client::{
    proto::container_for_engine::Payload as EnginePayload,
    proto::container_for_module::Payload as ModulePayload,
    proto::{prediction_update, *},
    CockatielClient,
};
use cockatiel_events::logic::{
    self, ParsedCommand, Poll, PollCommand, PollStatus, Prediction, Side, Status, UserInfo,
};

type WsWriteHalf = futures_util::stream::SplitSink<
    tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    WsMessage,
>;

const COMMAND_NAME: &str = "pred";
const POLL_COMMAND_NAME: &str = "poll";
const TIMER_COMMAND_NAME: &str = "timer";
const DEFAULT_MODULE_NAME: &str = "events";
const DEFAULT_FLAG: &str = "!";
const DEFAULT_CREATOR_ROLE: &str = "mod";
const DEFAULT_POLL_CREATOR_ROLE: &str = "mod";
const DEFAULT_BET_MIN: i32 = 1;
const DEFAULT_BET_MAX: i32 = 0; // 0 = unlimited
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
    command_flag: String,
    creator_role: String,
    poll_creator_role: String,
    bet_min: i32,
    bet_max: i32,
    display_bin: String,
    display_config: String,
    reconnect_base_secs: u64,
    reconnect_max_secs: u64,
    hold_after_resolve_secs: u64,
}

fn ensure_defaults() -> ModuleSettings {
    let root: Option<serde_json::Value> = std::fs::read_to_string("config.json")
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
    let command_flag = ms_read
        .get("command_flag")
        .and_then(|v| v.as_str())
        .map(String::from)
        .unwrap_or_else(|| DEFAULT_FLAG.to_string());
    let creator_role = ms_read
        .get("creator_role")
        .and_then(|v| v.as_str())
        .map(String::from)
        .unwrap_or_else(|| DEFAULT_CREATOR_ROLE.to_string());
    let poll_creator_role = ms_read
        .get("poll_creator_role")
        .and_then(|v| v.as_str())
        .map(String::from)
        .unwrap_or_else(|| DEFAULT_POLL_CREATOR_ROLE.to_string());
    let bet_min = ms_read
        .get("bet_min")
        .and_then(|v| v.as_i64())
        .map(|v| v as i32)
        .unwrap_or(DEFAULT_BET_MIN);
    let bet_max = ms_read
        .get("bet_max")
        .and_then(|v| v.as_i64())
        .map(|v| v as i32)
        .unwrap_or(DEFAULT_BET_MAX);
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
            ms.entry("command_flag".to_string())
                .or_insert_with(|| serde_json::json!(command_flag));
            ms.entry("creator_role".to_string())
                .or_insert_with(|| serde_json::json!(creator_role));
            ms.entry("poll_creator_role".to_string())
                .or_insert_with(|| serde_json::json!(poll_creator_role));
            ms.entry("bet_min".to_string()).or_insert_with(|| serde_json::json!(bet_min));
            ms.entry("bet_max".to_string()).or_insert_with(|| serde_json::json!(bet_max));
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
        let _ = std::fs::write("config.json", serde_json::to_string_pretty(&root).unwrap());
    }

    ModuleSettings {
        engine_ip,
        engine_port,
        command_flag,
        creator_role,
        poll_creator_role,
        bet_min,
        bet_max,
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
    command_flag: &str,
) {
    let id = identity.lock().await.clone();
    let commands = ContainerForEngine {
        version: 3,
        auth_token: id.auth,
        module_name: id.module,
        module_instance_uuid7: id.instance,
        payload: Some(EnginePayload::Commands(Commands {
            commands: vec![Command {
                command_name: COMMAND_NAME.to_string(),
                command_flag: command_flag.to_string(),
                command_description: "start/stop a zero-sum prediction and bet score (parimutuel)"
                    .to_string(),
                command_flags: vec![
                    Flag {
                        flag_name: "l".to_string(),
                        flag_description: "bet <amount> on the left (or -l <label> on start)"
                            .to_string(),
                        limiting_type: 0,
                        min_val: 0.0,
                        max_val: 0.0,
                        options: vec![],
                        value: String::new(),
                    },
                    Flag {
                        flag_name: "r".to_string(),
                        flag_description: "bet <amount> on the right (or -r <label> on start)"
                            .to_string(),
                        limiting_type: 0,
                        min_val: 0.0,
                        max_val: 0.0,
                        options: vec![],
                        value: String::new(),
                    },
                    Flag {
                        flag_name: "w".to_string(),
                        flag_description: "stop -w l|r resolves to that side (absent = refund)"
                            .to_string(),
                        limiting_type: 0,
                        min_val: 0.0,
                        max_val: 0.0,
                        options: vec![],
                        value: String::new(),
                    },
                ],
            },
            Command {
                command_name: POLL_COMMAND_NAME.to_string(),
                command_flag: command_flag.to_string(),
                command_description: "create/close a free-vote poll and vote (!poll -1..-6)"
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
                ],
            },
            Command {
                command_name: TIMER_COMMAND_NAME.to_string(),
                command_flag: command_flag.to_string(),
                command_description:
                    "start a countdown timer — !timer <duration> (e.g. 5m, 90s, 1h30m), or !timer cancel"
                        .to_string(),
                command_flags: vec![],
            },
        ],
            alert_on_unknown_command: false,
        })),
    };
    send_container(write_shared, commands).await;
    info!(
        "registered !{}, !{} and !{} commands",
        COMMAND_NAME, POLL_COMMAND_NAME, TIMER_COMMAND_NAME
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

/// Everything after `<flag><command>`.
fn strip_command(raw: &str, flag: &str, name: &str) -> String {
    let mut rest = raw.trim().to_string();
    if let Some(idx) = rest.find(flag) {
        rest = rest[idx + flag.len()..].trim_start().to_string();
    }
    if rest.starts_with(name) {
        rest = rest[name.len()..].trim_start().to_string();
    }
    rest
}

/// Ten years (365-day years). A timer beyond this is almost certainly a typo
/// or an attempt to pin a countdown nobody will ever see expire.
const MAX_TIMER_SECS: u64 = 10 * 365 * 24 * 60 * 60;

fn valid_timer_secs(secs: u64) -> Option<u64> {
    (secs > 0 && secs <= MAX_TIMER_SECS).then_some(secs)
}

/// Parse a duration into seconds: `90`/`90s`, `5m`, `1h`, `1h30m`, `2m30s`.
/// Zero, overflow, and anything over [`MAX_TIMER_SECS`] is invalid.
fn parse_duration(arg: &str) -> Option<u64> {
    let a = arg.trim().split_whitespace().next()?.to_lowercase();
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
            timer_id: format!("{}", now_ms()),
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

/// Project the brain's prediction state onto the wire PredictionUpdate shape.
fn update_for(pred: &Prediction) -> PredictionUpdate {
    let (status, winner_side) = match pred.status {
        Status::Open => (prediction_update::Status::Open as i32, String::new()),
        Status::Resolved => (
            prediction_update::Status::Resolved as i32,
            match pred.winner {
                Some(Side::Left) => "left".to_string(),
                Some(Side::Right) => "right".to_string(),
                None => String::new(),
            },
        ),
        Status::Cancelled => (prediction_update::Status::Cancelled as i32, String::new()),
    };
    PredictionUpdate {
        prediction_id: pred.id.clone(),
        prompt: pred.prompt.clone(),
        side_left_label: pred.left_label.clone(),
        side_right_label: pred.right_label.clone(),
        side_left_total: wire_total(pred.side_total(Side::Left)),
        side_right_total: wire_total(pred.side_total(Side::Right)),
        pot: wire_total(pred.pot()),
        status,
        winner_side,
    }
}

/// Clamp an internal (i64) total onto the wire's i32 field. Totals are
/// non-negative; anything past i32::MAX saturates rather than wrapping.
fn wire_total(v: i64) -> i32 {
    i32::try_from(v).unwrap_or(i32::MAX)
}

/// Broadcast a PredictionUpdate after every state change. The engine relays it
/// to every other connected module (the display window renders it).
async fn broadcast_prediction(
    write_shared: &Arc<AsyncMutex<WsWriteHalf>>,
    identity: &Arc<AsyncMutex<EngineIdentity>>,
    pred: &Prediction,
) {
    let id = identity.lock().await.clone();
    let container = ContainerForEngine {
        version: 3,
        auth_token: id.auth,
        module_name: id.module,
        module_instance_uuid7: id.instance,
        payload: Some(EnginePayload::PredictionUpdate(update_for(pred))),
    };
    send_container(write_shared, container).await;
}

/// Project the brain's poll state onto the wire PollUpdate shape.
fn poll_update_for(poll: &Poll) -> PollUpdate {
    let status = match poll.status {
        PollStatus::Open => poll_update::Status::Open as i32,
        PollStatus::Closed => poll_update::Status::Closed as i32,
    };
    PollUpdate {
        poll_id: poll.id.clone(),
        prompt: poll.prompt.clone(),
        options: poll.options.clone(),
        vote_counts: poll.votes.clone(),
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

/// Send a confirmation to the chat via SendToPlatforms. The engine verifies
/// the actor (uuid7 lookup) is a verified moderator/admin/owner — so this is
/// only used for start/stop confirmations (the actor is role-gated), never for
/// bets (a non-mod actor would be denied).
async fn send_to_chat(
    write_shared: &Arc<AsyncMutex<WsWriteHalf>>,
    identity: &Arc<AsyncMutex<EngineIdentity>>,
    chat: &ChatMessage,
    msg: &str,
) {
    let Some(ud) = &chat.user_data else { return };
    let id = identity.lock().await.clone();
    let send = SendToPlatforms {
        msg: msg.to_string(),
        level: 0, // PlatformSendLevel::Unspecified — routing is by platform string
        module_uuid7: id.instance.clone(),
        pid: String::new(),
        platform: chat.platform.clone(),
        actor_platform: chat.platform.clone(),
        actor_handle: ud.username.clone(),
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

/// Role gate for start/stop: the actor must meet `creator_role`.
fn role_ok(chat: &ChatMessage, creator_role: &str) -> bool {
    logic::role_gate(user_info(chat).as_ref(), creator_role)
}

/// Best-effort username for logs.
fn handle(chat: &ChatMessage) -> &str {
    chat.user_data
        .as_ref()
        .map(|u| u.username.as_str())
        .unwrap_or("<unknown>")
}

/// A bet awaiting its score lookup. Exactly one can be in flight at a time:
/// the read loop stashes it before sending `prediction_get_score`, and the
/// correlated DatabaseQueryResult completes it (a second bet while one is
/// pending is rejected).
struct PendingBet {
    user_uuid7: String,
    handle: String,
    side: Side,
    amount: i32,
}

// 8 args: the async orchestration touches the socket halves, identity, config,
// the chat message, the parsed command and the shared prediction state. A
// context struct would hide the read-loop's dataflow, not simplify it.
#[allow(clippy::too_many_arguments)]
async fn handle_start(
    write_shared: &Arc<AsyncMutex<WsWriteHalf>>,
    identity: &Arc<AsyncMutex<EngineIdentity>>,
    settings: &ModuleSettings,
    chat: &ChatMessage,
    prompt: String,
    left_label: Option<String>,
    right_label: Option<String>,
    active: &mut Option<Prediction>,
) {
    if !role_ok(chat, &settings.creator_role) {
        info!("[events] '{}' denied start (creator_role '{}')", handle(chat), settings.creator_role);
        return;
    }
    if active.is_some() {
        info!("[events] '{}' tried to start a prediction but one is already open", handle(chat));
        return;
    }
    if prompt.trim().is_empty() {
        info!("[events] '{}' start rejected: empty prompt", handle(chat));
        return;
    }
    let (ll, rl) = logic::start_labels(left_label.as_deref(), right_label.as_deref());
    let created_at = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
        .to_string();
    let pred = Prediction::new(logic::new_uuid7(), prompt, ll, rl, created_at);
    *active = Some(pred);
    broadcast_prediction(write_shared, identity, active.as_ref().unwrap()).await;
    let a = active.as_ref().unwrap();
    send_to_chat(
        write_shared,
        identity,
        chat,
        &format!(
            "Prediction started: {} ({} vs {}). Bet with !pred -l <amt> or -r <amt>.",
            a.prompt, a.left_label, a.right_label
        ),
    )
    .await;
    info!(
        "[events] '{}' started '{}' ({} vs {})",
        handle(chat),
        a.prompt,
        a.left_label,
        a.right_label
    );
}

// 8 args: same orchestration shape as handle_start — socket halves, identity,
// config, the chat message, the side/amount, and the shared active + pending
// state. A struct would obscure the flow, not clarify it.
#[allow(clippy::too_many_arguments)]
async fn handle_bet(
    write_shared: &Arc<AsyncMutex<WsWriteHalf>>,
    identity: &Arc<AsyncMutex<EngineIdentity>>,
    settings: &ModuleSettings,
    chat: &ChatMessage,
    side: Side,
    amount: i32,
    active: &Option<Prediction>,
    pending_bet: &mut Option<PendingBet>,
) {
    let Some(pred) = active.as_ref() else {
        info!("[events] '{}' bet but no prediction is open", handle(chat));
        return;
    };
    if pred.status != Status::Open {
        info!("[events] '{}' bet but the prediction is not open", handle(chat));
        return;
    }
    let uuid = chat.user_uuid7.clone();
    if uuid.is_empty() {
        info!("[events] '{}' bet rejected: no user_uuid7", handle(chat));
        return;
    }
    if amount <= 0 {
        info!("[events] '{}' bet rejected: amount must be positive", handle(chat));
        return;
    }
    if settings.bet_max > 0 && amount > settings.bet_max {
        info!("[events] '{}' bet rejected: amount {} > bet_max {}", handle(chat), amount, settings.bet_max);
        return;
    }
    if pending_bet.is_some() {
        info!("[events] '{}' bet rejected: a previous bet is still being scored", handle(chat));
        return;
    }
    // Stash the pending bet, then ask the engine for the actor's current score.
    // The correlated DatabaseQueryResult("prediction_get_score") completes it —
    // no blocking here, the read loop just keeps processing.
    *pending_bet = Some(PendingBet {
        user_uuid7: uuid.clone(),
        handle: handle(chat).to_string(),
        side,
        amount,
    });
    let sql = serde_json::json!({ "uuid7": uuid }).to_string();
    send_query(write_shared, identity, "prediction_get_score", sql).await;
}

async fn handle_stop(
    write_shared: &Arc<AsyncMutex<WsWriteHalf>>,
    identity: &Arc<AsyncMutex<EngineIdentity>>,
    settings: &ModuleSettings,
    chat: &ChatMessage,
    winner: Option<Side>,
    active: &mut Option<Prediction>,
) {
    if !role_ok(chat, &settings.creator_role) {
        info!("[events] '{}' denied stop (creator_role '{}')", handle(chat), settings.creator_role);
        return;
    }
    let Some(mut pred) = active.take() else {
        info!("[events] '{}' tried to stop but no prediction is open", handle(chat));
        return;
    };
    match winner {
        None => {
            // Cancel: refund every bet in full.
            let refunds = pred.cancel();
            for r in &refunds {
                let sql = serde_json::json!({
                    "uuid7": r.user,
                    "delta": r.amount,
                    "reason": "prediction refund",
                })
                .to_string();
                send_query(write_shared, identity, "userdb_adjust_score", sql).await;
            }
            broadcast_prediction(write_shared, identity, &pred).await;
            send_to_chat(write_shared, identity, chat, "prediction cancelled — all bets refunded.").await;
            info!(
                "[events] '{}' cancelled '{}' — {} bet(s) refunded",
                handle(chat),
                pred.prompt,
                refunds.len()
            );
        }
        Some(side) => {
            // Resolve: parimutuel payout to the winners (zero-sum, integer floor).
            let pot = pred.pot();
            let payouts = pred.resolve(side);
            for p in &payouts {
                let sql = serde_json::json!({
                    "uuid7": p.user,
                    "delta": p.amount,
                    "reason": "prediction payout",
                })
                .to_string();
                send_query(write_shared, identity, "userdb_adjust_score", sql).await;
            }
            broadcast_prediction(write_shared, identity, &pred).await;
            let (side_name, label) = match side {
                Side::Left => ("Left", pred.left_label.as_str()),
                Side::Right => ("Right", pred.right_label.as_str()),
            };
            send_to_chat(
                write_shared,
                identity,
                chat,
                &format!(
                    "{} [{}] wins — {} winner(s) split {} points.",
                    side_name,
                    label,
                    payouts.len(),
                    pot
                ),
            )
            .await;
            info!(
                "[events] '{}' resolved {} for '{}' — {} payout(s), pot {}",
                handle(chat),
                side_name,
                pred.prompt,
                payouts.len(),
                pot
            );
        }
    }
}

// 8 args: same orchestration shape as handle_start — socket halves, identity,
// config, the chat message, the prompt/options/hide-counts, and the shared
// active-poll state. A struct would obscure the flow, not clarify it.
#[allow(clippy::too_many_arguments)]
async fn handle_poll_create(
    write_shared: &Arc<AsyncMutex<WsWriteHalf>>,
    identity: &Arc<AsyncMutex<EngineIdentity>>,
    settings: &ModuleSettings,
    chat: &ChatMessage,
    prompt: String,
    options: Vec<String>,
    hide_counts: bool,
    active_poll: &mut Option<Poll>,
) {
    if !role_ok(chat, &settings.poll_creator_role) {
        info!(
            "[events] '{}' denied poll create (poll_creator_role '{}')",
            handle(chat),
            settings.poll_creator_role
        );
        return;
    }
    if active_poll.is_some() {
        info!("[events] '{}' tried to create a poll but one is already open", handle(chat));
        return;
    }
    if prompt.trim().is_empty() {
        info!("[events] '{}' poll create rejected: empty prompt", handle(chat));
        return;
    }
    let poll = Poll::new(logic::new_uuid7(), prompt, options, hide_counts);
    *active_poll = Some(poll);
    broadcast_poll(write_shared, identity, active_poll.as_ref().unwrap()).await;
    let a = active_poll.as_ref().unwrap();
    send_to_chat(
        write_shared,
        identity,
        chat,
        &format!(
            "Poll started: {} — vote with !poll -1 .. -{}.",
            a.prompt,
            a.options.len()
        ),
    )
    .await;
    info!(
        "[events] '{}' created poll '{}' with {} option(s){}",
        handle(chat),
        a.prompt,
        a.options.len(),
        if a.hide_counts { " (counts hidden)" } else { "" }
    );
}

async fn handle_poll_vote(
    write_shared: &Arc<AsyncMutex<WsWriteHalf>>,
    identity: &Arc<AsyncMutex<EngineIdentity>>,
    chat: &ChatMessage,
    option_index: usize,
    active_poll: &mut Option<Poll>,
) {
    let Some(poll) = active_poll.as_mut() else {
        info!("[events] '{}' voted but no poll is open", handle(chat));
        return;
    };
    if poll.status != PollStatus::Open {
        info!("[events] '{}' voted but the poll is not open", handle(chat));
        return;
    }
    let uuid = chat.user_uuid7.clone();
    if uuid.is_empty() {
        info!("[events] '{}' vote rejected: no user_uuid7", handle(chat));
        return;
    }
    match poll.cast_vote(&uuid, option_index) {
        Ok(idx) => {
            broadcast_poll(write_shared, identity, poll).await;
            info!(
                "[events] '{}' voted option {} on '{}'",
                handle(chat),
                idx + 1,
                poll.prompt
            );
        }
        Err(logic::PollError::AlreadyVoted) => {
            info!(
                "[events] '{}' repeat vote on '{}' ignored (first vote kept)",
                handle(chat),
                poll.prompt
            );
        }
        Err(logic::PollError::InvalidOption) => {
            info!(
                "[events] '{}' vote rejected: invalid option {}",
                handle(chat),
                option_index + 1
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
    let Some(mut poll) = active_poll.take() else {
        info!("[events] '{}' tried to close a poll but none is open", handle(chat));
        return;
    };
    let winner = poll.close();
    broadcast_poll(write_shared, identity, &poll).await;
    let msg = match winner {
        Some(i) => format!(
            "Poll '{}' closed — winner: {} ({} votes).",
            poll.prompt,
            poll.options[i],
            poll.votes[i]
        ),
        None => format!("Poll '{}' closed — no winner (tie).", poll.prompt),
    };
    send_to_chat(write_shared, identity, chat, &msg).await;
    info!(
        "[events] '{}' closed poll '{}' — winner {:?}",
        handle(chat),
        poll.prompt,
        winner
    );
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
        match std::process::Command::new(&settings.display_bin).spawn() {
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
    let client = CockatielClient::connect("config.json").await?;
    let (write, read) = client.stream.split();
    let write_shared: Arc<AsyncMutex<WsWriteHalf>> = Arc::new(AsyncMutex::new(write));
    info!("predictions module connected as '{}'", client.config.module_name);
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
    let command_flag = settings.command_flag.clone();
    let write_for_task = Arc::clone(&write_shared);
    let identity_for_task = Arc::clone(&identity);

    // Read loop + engine-session supervisor. Prediction and poll state (active +
    // the pending bet) live here and survive socket drops.
    tokio::spawn(async move {
        let mut read = read;
        let mut active: Option<Prediction> = None;
        let mut active_poll: Option<Poll> = None;
        let mut pending_bet: Option<PendingBet> = None;
        // The pending timer-completion post. A new timer or !timer cancel
        // aborts it, so only the current timer can announce completion.
        let mut timer_task: Option<tokio::task::JoinHandle<()>> = None;
        loop {
            // Fresh session (initial connect + every reconnect): register the
            // command — the engine forgets commands when a socket drops.
            register_commands(&write_for_task, &identity_for_task, &command_flag).await;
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
                            "prediction_get_score" => {
                                // Correlated bet completion: the pending bet's
                                // score lookup answered. Deduct, record, broadcast.
                                let Some(pb) = pending_bet.take() else {
                                    warn!("[events] stray prediction_get_score result (no pending bet)");
                                    continue;
                                };
                                if !res.success {
                                    warn!("[events] score query failed for '{}': {}", pb.handle, res.error);
                                    continue;
                                }
                                let score = String::from_utf8(res.result_blob)
                                    .ok()
                                    .and_then(|blob| {
                                        serde_json::from_str::<serde_json::Value>(&blob).ok()
                                    })
                                    .and_then(|v| v.get("score").and_then(|s| s.as_i64()))
                                    .map(|s| s as i32)
                                    .unwrap_or(0);
                                let Some(pred) = active.as_mut() else {
                                    warn!("[events] bet scored for '{}' but the prediction vanished", pb.handle);
                                    continue;
                                };
                                match pred.place_bet(
                                    &pb.user_uuid7,
                                    pb.side,
                                    pb.amount,
                                    score,
                                    settings_for_task.bet_min,
                                    settings_for_task.bet_max,
                                ) {
                                    Ok(_) => {
                                        let sql = serde_json::json!({
                                            "uuid7": pb.user_uuid7,
                                            "delta": -pb.amount,
                                            "reason": "prediction bet",
                                        })
                                        .to_string();
                                        send_query(
                                            &write_for_task,
                                            &identity_for_task,
                                            "userdb_adjust_score",
                                            sql,
                                        )
                                        .await;
                                        broadcast_prediction(&write_for_task, &identity_for_task, pred).await;
                                        let side_name = match pb.side {
                                            Side::Left => "left",
                                            Side::Right => "right",
                                        };
                                        info!(
                                            "[events] '{}' bet {} on {} (score {} -> {})",
                                            pb.handle,
                                            pb.amount,
                                            side_name,
                                            score,
                                            score - pb.amount
                                        );
                                    }
                                    Err(e) => {
                                        info!("[events] '{}' bet rejected: {:?}", pb.handle, e);
                                    }
                                }
                            }
                            "userdb_adjust_score" if !res.success => {
                                warn!("[events] userdb_adjust_score failed: {}", res.error);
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
                            if let Some(cmd) = &chat.command {
                                if cmd.command_name == COMMAND_NAME {
                                    // The engine parses flags into command_flags
                                    // (each Flag = flag_name + value); the logic
                                    // parser also inspects the raw text for the
                                    // subcommand token after `!pred`.
                                    let flags: Vec<(String, String)> = cmd
                                        .command_flags
                                        .iter()
                                        .map(|f| (f.flag_name.clone(), f.value.clone()))
                                        .collect();
                                    let parsed = logic::parse_command(
                                        &chat.raw_message,
                                        &cmd.command_flag,
                                        &cmd.command_name,
                                        &flags,
                                    );
                                    match parsed {
                                        ParsedCommand::Start {
                                            prompt,
                                            left_label,
                                            right_label,
                                        } => {
                                            handle_start(
                                                &write_for_task,
                                                &identity_for_task,
                                                &settings_for_task,
                                                chat,
                                                prompt,
                                                left_label,
                                                right_label,
                                                &mut active,
                                            )
                                            .await;
                                        }
                                        ParsedCommand::Bet { side, amount } => {
                                            handle_bet(
                                                &write_for_task,
                                                &identity_for_task,
                                                &settings_for_task,
                                                chat,
                                                side,
                                                amount,
                                                &active,
                                                &mut pending_bet,
                                            )
                                            .await;
                                        }
                                        ParsedCommand::Stop { winner } => {
                                            handle_stop(
                                                &write_for_task,
                                                &identity_for_task,
                                                &settings_for_task,
                                                chat,
                                                winner,
                                                &mut active,
                                            )
                                            .await;
                                        }
                                        ParsedCommand::None => {}
                                    }
                                } else if cmd.command_name == POLL_COMMAND_NAME {
                                    // `!poll` — free-vote polls. The engine
                                    // flags carry -p/-1..-6/-h on a create, a
                                    // bare -N is a vote, and the raw text's
                                    // `stop` subcommand closes the poll.
                                    let flags: Vec<(String, String)> = cmd
                                        .command_flags
                                        .iter()
                                        .map(|f| (f.flag_name.clone(), f.value.clone()))
                                        .collect();
                                    let parsed = logic::parse_poll_command(
                                        &chat.raw_message,
                                        &cmd.command_flag,
                                        &cmd.command_name,
                                        &flags,
                                    );
                                    match parsed {
                                        PollCommand::Create {
                                            prompt,
                                            options,
                                            hide_counts,
                                        } => {
                                            handle_poll_create(
                                                &write_for_task,
                                                &identity_for_task,
                                                &settings_for_task,
                                                chat,
                                                prompt,
                                                options,
                                                hide_counts,
                                                &mut active_poll,
                                            )
                                            .await;
                                        }
                                        PollCommand::Vote { option_index } => {
                                            handle_poll_vote(
                                                &write_for_task,
                                                &identity_for_task,
                                                chat,
                                                option_index,
                                                &mut active_poll,
                                            )
                                            .await;
                                        }
                                        PollCommand::Stop => {
                                            handle_poll_close(
                                                &write_for_task,
                                                &identity_for_task,
                                                &settings_for_task,
                                                chat,
                                                &mut active_poll,
                                            )
                                            .await;
                                        }
                                        PollCommand::None => {}
                                    }
                                } else if cmd.command_name == TIMER_COMMAND_NAME {
                                    let arg = strip_command(
                                        &chat.raw_message,
                                        &cmd.command_flag,
                                        &cmd.command_name,
                                    );
                                    let arg = arg.trim().to_lowercase();
                                    if arg == "cancel" || arg == "stop" {
                                        if let Some(task) = timer_task.take() {
                                            task.abort();
                                        }
                                        broadcast_timer(
                                            &write_for_task,
                                            &identity_for_task,
                                            String::new(),
                                            0,
                                            true,
                                        )
                                        .await;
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
                                        let ends = now_ms() + (secs as i64) * 1000;
                                        broadcast_timer(
                                            &write_for_task,
                                            &identity_for_task,
                                            String::new(),
                                            ends,
                                            false,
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

            // The engine connection dropped — a pending score lookup will never
            // be answered, so clear it; reconnect with backoff instead of
            // leaving the module unresponsive.
            pending_bet = None;
            info!("Engine disconnected — reconnecting...");
            let mut backoff = settings_for_task.reconnect_base_secs;
            loop {
                tokio::time::sleep(Duration::from_secs(backoff)).await;
                match CockatielClient::connect("config.json").await {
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

    fn poll(options: &[&str]) -> Poll {
        Poll::new(
            "poll-1".to_string(),
            "Best game?".to_string(),
            options.iter().map(|s| s.to_string()).collect(),
            false,
        )
    }

    #[test]
    fn poll_update_projection_maps_open_poll() {
        let mut p = poll(&["A", "B"]);
        p.hide_counts = true;
        p.cast_vote("u1", 0).unwrap();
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
        p.cast_vote("u1", 1).unwrap();
        p.close();
        let upd = poll_update_for(&p);
        assert_eq!(upd.status, poll_update::Status::Closed as i32);
        assert_eq!(upd.winner_index, 1);
        assert_eq!(upd.vote_counts, vec![0, 1]);
        assert_eq!(upd.total_votes, 1);
    }
}