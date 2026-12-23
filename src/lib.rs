//! Cockatiel events module — simple chat polls and timers.
//!
//! Two binaries share this crate:
//!   * `event_brain` — the chat-command module that owns poll and timer state,
//!     handles `!poll create/vote/close/delete` and `!timer`, applies poll vote
//!     costs, and broadcasts updates to every connected module.
//!   * `event_display` — a minimal terminal window that renders poll/timer state.
//!
//! The pure, socket-free logic lives in [`logic`] so command parsing, voting,
//! role gating and rendering are all unit-testable without an engine.

pub mod logic;
