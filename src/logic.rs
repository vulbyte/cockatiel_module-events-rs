//! Pure event logic — no sockets, no engine types, fully unit-testable.
//!
//! Everything the brain needs that can be expressed as a function over plain
//! data lives here: poll/timer helpers, poll command parsing, vote gating,
//! vote cost and confirmation lines, and rendering. The brain's async read
//! loop is a thin shell over these.

use std::collections::HashMap;

/// Lifecycle of a poll.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PollStatus {
    Open,
    Closed,
}

/// Why a vote was rejected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PollError {
    /// option_index is not a valid option (0..options.len()).
    InvalidOption,
    /// no option indices were supplied.
    NoSelection,
    /// multiple option indices were supplied for a single-choice poll.
    MultipleNotAllowed,
    /// the poll is already closed.
    Closed,
    /// the user already used their two votes on this poll.
    VoteLimit,
}

impl PollError {
    pub fn message(&self, option_count: usize) -> String {
        match self {
            PollError::InvalidOption => {
                format!("invalid option — choose 1..{option_count}")
            }
            PollError::NoSelection => "pick at least one option".to_string(),
            PollError::MultipleNotAllowed => {
                "this poll is single-choice — pick one option".to_string()
            }
            PollError::Closed => "this poll is closed".to_string(),
            PollError::VoteLimit => "you can only vote twice on this poll".to_string(),
        }
    }
}

/// How a vote changed the user's selection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VoteOutcome {
    FirstVote,
    Changed,
    Unchanged,
}

/// The result of an accepted vote: what changed and the normalized selection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VoteResult {
    pub outcome: VoteOutcome,
    pub selected: Vec<usize>,
}

/// One additive (yes/no) vote log entry. Additive votes never replace an
/// earlier vote; each message appends a record and adds to the option counts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VoteRecord {
    pub user: String,
    pub option_indices: Vec<usize>,
    pub timestamp_ms: i64,
}

/// One adapter's report for a poll, as returned inside `platform_poll_status`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlatformPollReport {
    pub platform: String,
    pub poll_id: String,
    pub revision: u32,
    pub ok: bool,
    pub error: String,
    pub status: String,
    pub platform_poll_id: String,
    pub title: String,
    pub options: Vec<String>,
    pub counts: Vec<i32>,
    pub multiple: bool,
    pub updated_at_ms: i64,
}

impl PlatformPollReport {
    pub fn from_json(v: &serde_json::Value) -> Option<Self> {
        let platform = v.get("platform")?.as_str()?.to_string();
        let poll_id = v
            .get("poll_id")
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string();
        let revision = v
            .get("revision")
            .and_then(|x| x.as_u64())
            .map(|r| r as u32)
            .unwrap_or(0);
        let ok = v.get("ok").and_then(|x| x.as_bool()).unwrap_or(false);
        let error = v
            .get("error")
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string();
        let status = v
            .get("status")
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string();
        let platform_poll_id = v
            .get("platform_poll_id")
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string();
        let title = v
            .get("title")
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string();
        let options = v
            .get("options")
            .and_then(|x| x.as_array())
            .map(|arr| {
                arr.iter()
                    .filter_map(|o| o.as_str().map(String::from))
                    .collect()
            })
            .unwrap_or_default();
        let counts = v
            .get("counts")
            .and_then(|x| x.as_array())
            .map(|arr| {
                arr.iter()
                    .filter_map(|c| c.as_i64().map(|n| n.clamp(0, i32::MAX as i64) as i32))
                    .collect()
            })
            .unwrap_or_default();
        let multiple = v
            .get("multiple")
            .and_then(|x| x.as_bool())
            .unwrap_or(false);
        let updated_at_ms = v
            .get("updated_at_ms")
            .and_then(|x| x.as_i64())
            .unwrap_or(0);
        Some(Self {
            platform,
            poll_id,
            revision,
            ok,
            error,
            status,
            platform_poll_id,
            title,
            options,
            counts,
            multiple,
            updated_at_ms,
        })
    }
}

/// Parse the JSON blob of a `platform_poll_status` query result.
pub fn parse_platform_reports(blob: &str) -> Vec<PlatformPollReport> {
    let Ok(v) = serde_json::from_str::<serde_json::Value>(blob) else {
        return Vec::new();
    };
    v.get("reports")
        .and_then(|r| r.as_array())
        .map(|arr| arr.iter().filter_map(PlatformPollReport::from_json).collect())
        .unwrap_or_default()
}

/// A poll with up to six options. Single-choice by default; multi-choice
/// (`-m`) lets a voter select any non-empty subset. `cost` > 0 charges a
/// user's FIRST vote only (revotes are free). `votes` is parallel to
/// `options` and holds local votes (revote-replace plus additive yes/no);
/// `voters` maps user_uuid7 → their sorted, deduped selection. `platform_counts`
/// holds the latest counts reported by each native platform adapter;
/// `platform_status` holds each adapter's latest reported status.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Poll {
    pub id: String,
    pub prompt: String,
    pub options: Vec<String>,
    pub votes: Vec<i32>,
    pub voters: HashMap<String, Vec<usize>>,
    pub platform_counts: HashMap<String, Vec<i32>>,
    pub platform_status: HashMap<String, String>,
    pub vote_log: Vec<VoteRecord>,
    /// Per-user additive vote attempts (max 2; the second vote updates the
    /// user's existing selection instead of stacking another count).
    pub additive_attempts: HashMap<String, u8>,
    pub status: PollStatus,
    pub winner_index: i32,
    pub hide_counts: bool,
    pub multi: bool,
    pub cost: i32,
    pub revision: u32,
}

impl Poll {
    pub fn new(id: String, prompt: String, options: Vec<String>, hide_counts: bool) -> Self {
        Self::new_configured(id, prompt, options, hide_counts, false, 0)
    }

    pub fn new_configured(
        id: String,
        prompt: String,
        options: Vec<String>,
        hide_counts: bool,
        multi: bool,
        cost: i32,
    ) -> Self {
        let votes = vec![0; options.len()];
        Poll {
            id,
            prompt,
            options,
            votes,
            voters: HashMap::new(),
            platform_counts: HashMap::new(),
            platform_status: HashMap::new(),
            vote_log: Vec::new(),
            additive_attempts: HashMap::new(),
            status: PollStatus::Open,
            winner_index: -1,
            hide_counts,
            multi,
            cost: cost.max(0),
            revision: 1,
        }
    }

    pub fn has_voted(&self, user: &str) -> bool {
        self.voters.contains_key(user)
    }

    /// Normalize option indices: sort + dedupe. Returns InvalidOption if any
    /// index is outside the options.
    fn normalize_selection(&self, option_indices: &[usize]) -> Result<Vec<usize>, PollError> {
        if option_indices.is_empty() {
            return Err(PollError::NoSelection);
        }
        let mut out = option_indices.to_vec();
        out.sort_unstable();
        out.dedup();
        if out.iter().any(|&i| i >= self.options.len()) {
            return Err(PollError::InvalidOption);
        }
        Ok(out)
    }

    /// Record (or replace) `user`'s selection with `option_indices`. Single
    /// polls reject more than one index; multi polls replace the whole set.
    /// Repeat of the same selection is accepted as Unchanged (no count moves).
    /// Pure: mutates only this poll's state.
    pub fn cast_vote(
        &mut self,
        user: &str,
        option_indices: &[usize],
    ) -> Result<VoteResult, PollError> {
        if self.status != PollStatus::Open {
            return Err(PollError::Closed);
        }
        let selected = self.normalize_selection(option_indices)?;
        if !self.multi && selected.len() > 1 {
            return Err(PollError::MultipleNotAllowed);
        }
        let previous = self.voters.get(user).cloned();
        if previous.as_ref() == Some(&selected) {
            return Ok(VoteResult {
                outcome: VoteOutcome::Unchanged,
                selected,
            });
        }
        let outcome = if let Some(old) = previous {
            for &i in &old {
                if let Some(c) = self.votes.get_mut(i) {
                    *c = (*c - 1).max(0);
                }
            }
            VoteOutcome::Changed
        } else {
            VoteOutcome::FirstVote
        };
        for &i in &selected {
            self.votes[i] += 1;
        }
        self.voters.insert(user.to_string(), selected.clone());
        self.revision = self.revision.saturating_add(1);
        Ok(VoteResult { outcome, selected })
    }

    /// Record an additive yes/no vote. Each user may vote at most TWICE per
    /// poll: the first vote counts, the second updates/replaces their existing
    /// selection (rather than stacking another count), and a third is rejected
    /// with VoteLimit. Keeps one active selection per user in the vote log so
    /// a single viewer cannot spam votes and override everyone else.
    pub fn cast_additive_vote(
        &mut self,
        user: &str,
        option_indices: &[usize],
        timestamp_ms: i64,
    ) -> Result<VoteResult, PollError> {
        if self.status != PollStatus::Open {
            return Err(PollError::Closed);
        }
        let selected = self.normalize_selection(option_indices)?;
        if !self.multi && selected.len() > 1 {
            return Err(PollError::MultipleNotAllowed);
        }
        let attempts = self.additive_attempts.get(user).copied().unwrap_or(0);
        if attempts >= 2 {
            return Err(PollError::VoteLimit);
        }
        // Collapse any prior additive records for this user (including legacy
        // spam logs) so only their latest selection remains counted.
        let mut previous: Option<Vec<usize>> = None;
        let mut kept = Vec::with_capacity(self.vote_log.len() + 1);
        for record in self.vote_log.drain(..) {
            if record.user == user {
                for &i in &record.option_indices {
                    if let Some(c) = self.votes.get_mut(i) {
                        *c = (*c - 1).max(0);
                    }
                }
                if previous.is_none() {
                    previous = Some(record.option_indices);
                }
            } else {
                kept.push(record);
            }
        }
        self.vote_log = kept;
        for &i in &selected {
            if let Some(c) = self.votes.get_mut(i) {
                *c = c.saturating_add(1);
            }
        }
        self.vote_log.push(VoteRecord {
            user: user.to_string(),
            option_indices: selected.clone(),
            timestamp_ms,
        });
        self.additive_attempts.insert(user.to_string(), attempts.saturating_add(1));
        let outcome = match &previous {
            None => VoteOutcome::FirstVote,
            Some(old) if old == &selected => VoteOutcome::Unchanged,
            Some(_) => VoteOutcome::Changed,
        };
        if outcome != VoteOutcome::Unchanged {
            self.revision = self.revision.saturating_add(1);
        }
        Ok(VoteResult { outcome, selected })
    }

    /// Local votes plus every platform's latest counts, aligned by option
    /// index. Chat and native double-counting is accepted by design.
    pub fn combined_counts(&self) -> Vec<i32> {
        (0..self.options.len())
            .map(|i| {
                let mut total = self.votes.get(i).copied().unwrap_or(0);
                for counts in self.platform_counts.values() {
                    total = total.saturating_add(counts.get(i).copied().unwrap_or(0));
                }
                total
            })
            .collect()
    }

    pub fn total(&self) -> i32 {
        self.combined_counts()
            .into_iter()
            .fold(0i32, i32::saturating_add)
    }

    /// Apply one successful adapter report: replace that platform's counts
    /// (padded/truncated to the option count) and its status. Returns true if
    /// anything changed (and bumps the revision).
    pub fn apply_platform_report(&mut self, report: &PlatformPollReport) -> bool {
        if !report.ok {
            return false;
        }
        let mut counts: Vec<i32> = report.counts.iter().map(|&c| c.max(0)).collect();
        counts.resize(self.options.len(), 0);
        let status = report.status.trim().to_lowercase();
        let counts_changed = self.platform_counts.get(&report.platform) != Some(&counts);
        let status_changed = self.platform_status.get(&report.platform).map(String::as_str)
            != Some(status.as_str());
        if !counts_changed && !status_changed {
            return false;
        }
        self.platform_counts.insert(report.platform.clone(), counts);
        self.platform_status.insert(report.platform.clone(), status);
        self.revision = self.revision.saturating_add(1);
        true
    }

    /// True when at least one platform has reported and every reporting
    /// platform is non-active (closed/deleted). The brain closes the local poll
    /// when this holds.
    pub fn all_platforms_closed(&self) -> bool {
        !self.platform_status.is_empty()
            && self.platform_status.values().all(|s| {
                let s = s.trim().to_lowercase();
                !(s.is_empty() || s == "active" || s == "open")
            })
    }

    /// Close the poll and compute the winner from the combined counts: the
    /// option with the highest count, only when it holds the strict maximum. A
    /// tie for the top (or an all-zero poll) yields no winner. Sets status
    /// Closed and winner_index (0-based, or -1 when there is no winner).
    pub fn close(&mut self) -> Option<usize> {
        let counts = self.combined_counts();
        let winner = (0..self.options.len())
            .max_by_key(|&i| counts.get(i).copied().unwrap_or(0))
            .filter(|&i| {
                let top = counts.get(i).copied().unwrap_or(0);
                top > 0
                    && !counts
                        .iter()
                        .enumerate()
                        .any(|(j, &c)| j != i && c == top)
            });
        self.status = PollStatus::Closed;
        self.winner_index = winner.map(|i| i as i32).unwrap_or(-1);
        self.revision = self.revision.saturating_add(1);
        winner
    }

}

/// Why a vote failed the configured gates.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VoteGateError {
    Role,
    Rank,
    Reputation,
}

impl VoteGateError {
    pub fn message(&self) -> &'static str {
        match self {
            VoteGateError::Role => "you do not have permission to vote in this poll",
            VoteGateError::Rank => "your rank is too low to vote in this poll",
            VoteGateError::Reputation => "your reputation is too low to vote in this poll",
        }
    }
}

/// Voting gate: role (existing `role_gate`), numeric rank floor, and optional
/// reputation floor (rep = merits - demerits). Missing stats are 0.
pub fn vote_gate(
    user: Option<&UserInfo>,
    rank: f32,
    merits: i32,
    demerits: i32,
    required_role: &str,
    min_rank: f32,
    min_rep: Option<i32>,
) -> Result<(), VoteGateError> {
    if !role_gate(user, required_role) {
        return Err(VoteGateError::Role);
    }
    if rank < min_rank {
        return Err(VoteGateError::Rank);
    }
    if let Some(min_rep) = min_rep {
        let rep = merits.saturating_sub(demerits);
        if rep < min_rep {
            return Err(VoteGateError::Reputation);
        }
    }
    Ok(())
}

/// Parse a CSS numeric property (`rank_value`, `score`, ...).
pub fn parse_css_f32(props: &HashMap<String, String>, key: &str) -> Option<f32> {
    props.get(key).and_then(|v| v.trim().parse::<f32>().ok())
}

pub fn parse_css_i32(props: &HashMap<String, String>, key: &str) -> Option<i32> {
    props.get(key).and_then(|v| v.trim().parse::<i32>().ok())
}

/// Error for the optional score cost gate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VoteCostError {
    InsufficientScore,
}

/// Charge `cost` only for a user's first vote on a costed poll; revotes and
/// free polls charge 0. Returns the points to deduct, or InsufficientScore if
/// the voter's current score cannot cover a first vote.
pub fn vote_cost(
    is_first_vote: bool,
    cost: i32,
    score: i32,
) -> Result<i32, VoteCostError> {
    if !is_first_vote || cost <= 0 {
        return Ok(0);
    }
    if score < cost {
        return Err(VoteCostError::InsufficientScore);
    }
    Ok(cost)
}

/// Vote confirmation line for platform + chat displays.
pub fn vote_confirmation(poll: &Poll, result: &VoteResult, charged: i32) -> String {
    let labels: Vec<&str> = result
        .selected
        .iter()
        .filter_map(|&i| poll.options.get(i).map(String::as_str))
        .collect();
    let label_text = if labels.is_empty() {
        "(none)".to_string()
    } else {
        labels.join(", ")
    };
    let action = match result.outcome {
        VoteOutcome::FirstVote => "counted",
        VoteOutcome::Changed => "updated",
        VoteOutcome::Unchanged => "unchanged",
    };
    let cost = if charged > 0 {
        format!(
            " (cost: {} point{})",
            charged,
            if charged == 1 { "" } else { "s" }
        )
    } else {
        String::new()
    };
    format!(
        "Vote {} on poll \"{}\": {}{}",
        action, poll.prompt, label_text, cost
    )
}

/// The user's platform role, from coarsest to most privileged.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Role {
    User,
    Sponsor,
    Moderator,
    Admin,
    Owner,
}

/// Minimal projection of `UserData` so the role gate stays proto-free.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct UserInfo {
    pub is_sponsor: bool,
    pub is_moderator: bool,
    pub is_admin: bool,
    pub is_owner: bool,
}

impl UserInfo {
    pub fn role(&self) -> Role {
        if self.is_owner {
            Role::Owner
        } else if self.is_admin {
            Role::Admin
        } else if self.is_moderator {
            Role::Moderator
        } else if self.is_sponsor {
            Role::Sponsor
        } else {
            Role::User
        }
    }
}

/// Map a configured role name onto its [`Role`] level. Unknown requirements
/// default to `Moderator` so a typo'd role requirement never opens the door to
/// unprivileged users.
pub fn required_role_level(required: &str) -> Role {
    match required.trim().to_lowercase().as_str() {
        "owner" => Role::Owner,
        "admin" => Role::Admin,
        "mod" | "moderator" => Role::Moderator,
        "sponsor" => Role::Sponsor,
        "user" | "" => Role::User,
        _ => Role::Moderator,
    }
}

/// Role gate for start/stop: the actor (if present) must meet `required_role`.
/// A missing user always fails closed.
pub fn role_gate(user: Option<&UserInfo>, required: &str) -> bool {
    match user {
        Some(u) => u.role() >= required_role_level(required),
        None => false,
    }
}

/// A fully-parsed `!poll` invocation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PollCommand {
    Create {
        prompt: String,
        options: Vec<String>,
        hide_counts: bool,
        multi: bool,
        cost: i32,
    },
    /// Vote for one or more option indices. `additive` is true for the
    /// yes/no/y/n/true/false form (append a vote record, allow double voting);
    /// numeric `-N` votes are revote-replaces.
    Vote {
        option_indices: Vec<usize>,
        additive: bool,
    },
    /// Close the poll and compute its winner.
    End,
    /// Delete the active poll and remove its event.
    Delete,
    /// Not a recognizable poll invocation (empty, unknown subcommand, no flags).
    None,
}

fn flag_present(flags: &[(String, String)], name: &str) -> bool {
    flags.iter().any(|(n, _)| n == name)
}

fn flag_present_any(flags: &[(String, String)], names: &[&str]) -> bool {
    flags.iter().any(|(n, _)| names.contains(&n.as_str()))
}

fn strip_dash(name: &str) -> &str {
    name.trim_start_matches('-')
}

fn flag_value_alias<'a>(flags: &'a [(String, String)], names: &[&str]) -> Option<&'a str> {
    flags
        .iter()
        .find(|(n, _)| names.contains(&strip_dash(n)))
        .map(|(_, v)| v.as_str())
}

/// Parse the poll cost from flags. `-cost <n>` is the explicit form (invalid /
/// negative rejects create). `-c` doubles as the create trigger: a numeric
/// value token (`-c 1000`) is a cost, while non-numeric / absent means cost 0.
/// Negative numeric cost rejects create.
fn parse_poll_cost(flags: &[(String, String)]) -> Option<i32> {
    if let Some(v) = flag_value_alias(flags, &["cost"]) {
        let v = v.trim();
        if v.is_empty() || v.eq_ignore_ascii_case("true") {
            return None;
        }
        return v.parse::<i32>().ok().filter(|&n| n >= 0);
    }
    match flag_value_alias(flags, &["c"]) {
        None => Some(0),
        Some(v) => {
            let v = v.trim();
            if v.is_empty() || v.eq_ignore_ascii_case("true") {
                Some(0)
            } else if let Ok(n) = v.parse::<i32>() {
                if n >= 0 {
                    Some(n)
                } else {
                    None
                }
            } else {
                Some(0)
            }
        }
    }
}

/// Split a raw token `-name` / `-name:value` into its flag name and optional
/// inline colon value. Non-flags (and a bare `-`) yield None.
fn split_flag_token(t: &str) -> Option<(&str, Option<&str>)> {
    let body = t.strip_prefix('-')?;
    if body.is_empty() {
        return None;
    }
    match body.split_once(':') {
        Some((name, val)) if !name.is_empty() => Some((name, Some(val))),
        _ => Some((body, None)),
    }
}

/// Whether a flag token consumes the following token as its value.
fn flag_consumes_next(name: &str, next: Option<&str>) -> bool {
    let next = match next {
        Some(n) if !n.starts_with('-') => n,
        _ => return false,
    };
    match name {
        "h" | "m" | "create" | "new" | "close" | "end" | "delete" | "e" => false,
        // `-c` only takes the next token as a cost when it is numeric;
        // otherwise the token is free text (prompt words / create trigger).
        "c" => next.parse::<i32>().is_ok(),
        "cost" | "p" | "prompt" => true,
        _ => name.len() == 1
            && matches!(name.as_bytes()[0], b'1'..=b'6'),
    }
}

fn find_prompt_flag<'a>(tokens: &'a [&'a str]) -> Option<(usize, Option<&'a str>)> {
    for (i, t) in tokens.iter().enumerate() {
        if let Some((name, inline)) = split_flag_token(t) {
            if name == "p" || name == "prompt" {
                return Some((i, inline));
            }
        }
    }
    None
}

/// Collect the prompt starting at the `-p`/`-prompt` token: inline value plus
/// every following non-flag word, dropping later flags and their values.
fn collect_prompt_words(tokens: &[&str], prompt_idx: usize, inline: Option<&str>) -> String {
    let mut words: Vec<String> = Vec::new();
    if let Some(v) = inline {
        if !v.trim().is_empty() {
            words.push(v.trim().to_string());
        }
    }
    let mut i = prompt_idx + 1;
    while i < tokens.len() {
        let t = tokens[i];
        if let Some((name, val)) = split_flag_token(t) {
            if val.is_some() {
                i += 1;
                continue;
            }
            if flag_consumes_next(name, tokens.get(i + 1).copied()) {
                i += 2;
            } else {
                i += 1;
            }
            continue;
        }
        words.push(t.to_string());
        i += 1;
    }
    words.join(" ").trim().to_string()
}

/// Collect the trailing positional text after dropping flags and option
/// labels. Used when create is triggered without an explicit prompt flag.
fn collect_positional_prompt(tokens: &[&str]) -> String {
    let mut words: Vec<&str> = Vec::new();
    let mut i = 0;
    if tokens
        .first()
        .is_some_and(|t| t.eq_ignore_ascii_case("create"))
    {
        i = 1;
    }
    while i < tokens.len() {
        let t = tokens[i];
        if let Some((name, val)) = split_flag_token(t) {
            if val.is_some() {
                i += 1;
                continue;
            }
            if flag_consumes_next(name, tokens.get(i + 1).copied()) {
                i += 2;
            } else {
                i += 1;
            }
            continue;
        }
        words.push(t);
        i += 1;
    }
    words.join(" ").trim().to_string()
}

/// Strip surrounding straight/curly quotes around a recovered prompt (handles
/// doubled quotes like `""question""` from the `-new` examples).
fn strip_prompt_quotes(raw: &str) -> String {
    raw.trim()
        .trim_matches(|c: char| matches!(c, '"' | '\'' | '\u{201c}' | '\u{201d}' | '\u{2018}' | '\u{2019}'))
        .trim()
        .to_string()
}

/// Specific warning for a rejected create (used by the brain so an invalid
/// cost gets a clear chat reply instead of silently becoming None).
pub fn poll_create_error(
    raw_args: &str,
    flags: &[(String, String)],
) -> Option<String> {
    if flag_present_any(flags, &["delete", "close", "end", "e"]) {
        return None;
    }
    let rest = raw_args.trim();
    let tokens: Vec<&str> = rest.split_whitespace().collect();
    let first_word = tokens.first().copied().unwrap_or("");
    let create_requested = flag_present_any(flags, &["create", "c", "new", "p", "prompt"])
        || first_word.eq_ignore_ascii_case("create");
    if !create_requested {
        return None;
    }
    if parse_poll_cost(flags).is_none() {
        return Some("Invalid poll cost.".to_string());
    }
    None
}

/// Removed wager-poll flags that now belong to `!prediction`.
const REMOVED_WAGER_FLAGS: &[&str] = &[
    "w", "dd", "cancel", "f", "min", "minimum", "max", "maximum", "t", "a",
];

/// One-line hint when a `!poll` that parsed as [`PollCommand::None`] contains
/// flags left over from the removed wager-poll mode. Unknown flags return
/// None so arbitrary mistakes do not produce this hint.
pub fn wager_deprecation_hint(
    raw_args: &str,
    flags: &[(String, String)],
) -> Option<String> {
    let from_flags = flags
        .iter()
        .any(|(n, _)| REMOVED_WAGER_FLAGS.contains(&strip_dash(n)));
    let rest = raw_args.trim();
    let from_tokens = rest.split_whitespace().any(|t| {
        split_flag_token(t)
            .is_some_and(|(n, _)| REMOVED_WAGER_FLAGS.contains(&n))
    });
    if from_flags || from_tokens {
        Some("Wager polls moved to !prediction — see !prediction help.".to_string())
    } else {
        None
    }
}

/// Whether a persisted poll JSON came from the legacy wager-poll era
/// (`"wager": true` or a non-empty `wagers` collection). Such state cannot be
/// loaded as a simple poll without silently dropping wagers/refunds.
pub fn is_legacy_wager_state(v: &serde_json::Value) -> bool {
    if v.get("wager").and_then(|w| w.as_bool()) == Some(true) {
        return true;
    }
    match v.get("wagers") {
        Some(serde_json::Value::Array(a)) => !a.is_empty(),
        Some(serde_json::Value::Object(o)) => !o.is_empty(),
        Some(serde_json::Value::Bool(b)) => *b,
        Some(serde_json::Value::String(s)) => !s.is_empty(),
        Some(serde_json::Value::Number(n)) => n.as_i64().unwrap_or(0) != 0,
        _ => false,
    }
}

/// Parse a routed `!poll` invocation from the engine-provided command arguments.
///
/// Create triggers: `-create`, `-c`, or the legacy `-p`/`-prompt` (also bare
/// `create`). Options come from `-1`..`-6` (at least 2 required). Prompt comes
/// from `-p`/`-prompt` (multi-word recovered from raw text) or, if omitted,
/// from the trailing positional text after removing flags/options; an empty
/// prompt is allowed (adapters substitute a default title). `-h` hides counts,
/// `-m` allows multiple selections, `-cost <n>` sets the first-vote cost, and
/// `-c <numeric>` is the legacy create+cost form (non-numeric/absent = cost 0).
///
/// Close: dashed `-close`/`-end`/`-e` close the poll, and `-delete` removes
/// its event (bare words and `-d` are ignored). Voting: `yes|y|true` /
/// `no|n|false` are additive votes for options 0/1; bare `-1`..`-6` is a
/// revote-replacing vote.
pub fn parse_poll_command(
    raw_args: &str,
    flags: &[(String, String)],
) -> PollCommand {
    let rest = raw_args.trim();
    let tokens: Vec<&str> = rest.split_whitespace().collect();
    let first_word = tokens.first().copied().unwrap_or("");
    let create_requested = flag_present_any(flags, &["create", "c", "new", "p", "prompt"])
        || first_word.eq_ignore_ascii_case("create");
    // Strict close/delete: ONLY the dashed flags are accepted. Bare
    // end/close/delete and legacy -d must fall through to PollCommand::None.
    let delete_requested = flag_present(flags, "delete");
    let close_requested = flag_present(flags, "close");
    let end_requested = flag_present(flags, "end");
    let e_requested = flag_present(flags, "e");

    if delete_requested {
        return PollCommand::Delete;
    }
    if close_requested || end_requested || e_requested {
        return PollCommand::End;
    }

    if create_requested {
        let mut options = Vec::new();
        for n in 1..=6 {
            if let Some(v) = flag_value_alias(flags, &[&n.to_string()]) {
                if !v.trim().is_empty() {
                    options.push(v.trim().to_string());
                }
            }
        }
        if options.is_empty() {
            // No -1..-6 supplied: convenience default is a yes/no poll.
            options = vec!["Yes".to_string(), "No".to_string()];
        }
        let Some(cost) = parse_poll_cost(flags) else {
            return PollCommand::None;
        };
        let multi = flag_present(flags, "m");
        let prompt = strip_prompt_quotes(&match find_prompt_flag(&tokens) {
            Some((idx, inline)) => collect_prompt_words(&tokens, idx, inline),
            None => {
                let positional = collect_positional_prompt(&tokens);
                if positional.is_empty() {
                    flag_value_alias(flags, &["p", "prompt"])
                        .map(|s| s.trim().to_string())
                        .unwrap_or_default()
                } else {
                    positional
                }
            }
        });
        return PollCommand::Create {
            prompt,
            options,
            hide_counts: flag_present(flags, "h"),
            multi,
            cost,
        };
    }

    // Additive yes/no voting (case-insensitive, first word).
    if let Some(first) = tokens.first() {
        let word = first.to_ascii_lowercase();
        match word.as_str() {
            "yes" | "y" | "true" => {
                return PollCommand::Vote {
                    option_indices: vec![0],
                    additive: true,
                };
            }
            "no" | "n" | "false" => {
                return PollCommand::Vote {
                    option_indices: vec![1],
                    additive: true,
                };
            }
            _ => {}
        }
    }

    // Revote-replace voting: one or more bare `-N` (1-6).
    let mut option_indices = Vec::new();
    for n in 1..=6 {
        if flag_present(flags, &n.to_string()) {
            option_indices.push(n - 1);
        }
    }
    if !option_indices.is_empty() {
        return PollCommand::Vote {
            option_indices,
            additive: false,
        };
    }
    PollCommand::None
}

/// Render a poll display screen (ANSI clear + title + one line per option +
/// total + winner line) from plain fields, so the display window and the tests
/// share one pure renderer with no wire types. While a poll is OPEN and
/// `hide_counts`, counts render as `?` to prevent bandwagon bias; closing
/// always reveals them. A CLOSED poll ends with the winner line (or a
/// "no winner (tie)" line when winner_index < 0).
pub fn render_poll_screen(
    prompt: &str,
    options: &[String],
    counts: &[i32],
    total: i32,
    status: PollStatus,
    winner_index: i32,
    hide_counts: bool,
) -> String {
    let mut s = String::new();
    s.push_str("\x1b[2J\x1b[H");
    s.push_str(&format!("Poll: {}\n", prompt));
    for (i, opt) in options.iter().enumerate() {
        let count = match status {
            PollStatus::Open if hide_counts => "?".to_string(),
            _ => counts.get(i).copied().unwrap_or(0).to_string(),
        };
        s.push_str(&format!("{}. {} : {}\n", i + 1, opt, count));
    }
    s.push_str(&format!("Total votes: {}\n", total));
    if status == PollStatus::Closed {
        let i = winner_index as usize;
        if winner_index >= 0 && i < options.len() {
            s.push_str(&format!(">>> winner: {} <<<\n", options[i]));
        } else {
            s.push_str(">>> no winner (tie) <<<\n");
        }
    }
    s
}

/// The display's idle screen: no active poll.
pub fn render_poll_idle() -> String {
    "\x1b[2J\x1b[HNo active poll.\n".to_string()
}

/// Minimal UUIDv7 generator (no uuid dependency): 48-bit unix-ms timestamp,
/// version 7, RFC 4122 variant, 62 random bits seeded from the platform RNG.
/// Not security-sensitive — the id only needs to be unique per poll/timer.
pub fn new_uuid7() -> String {
    use std::collections::hash_map::RandomState;
    use std::hash::{BuildHasher, Hasher};
    use std::time::{SystemTime, UNIX_EPOCH};

    let ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);
    // Two independent hashers → 128 bits of system-seeded randomness.
    let r1 = RandomState::new().build_hasher().finish();
    let r2 = RandomState::new().build_hasher().finish();

    let mut b = [0u8; 16];
    b[0] = (ms >> 40) as u8;
    b[1] = (ms >> 32) as u8;
    b[2] = (ms >> 24) as u8;
    b[3] = (ms >> 16) as u8;
    b[4] = (ms >> 8) as u8;
    b[5] = ms as u8;
    b[6] = ((r1 >> 56) as u8 & 0x0F) | 0x70; // version 7
    b[7] = (r1 >> 48) as u8;
    b[8] = ((r1 >> 40) as u8 & 0x3F) | 0x80; // variant 10
    b[9] = (r1 >> 32) as u8;
    b[10] = (r1 >> 24) as u8;
    b[11] = (r1 >> 16) as u8;
    b[12] = (r1 >> 8) as u8;
    b[13] = r1 as u8;
    b[14] = (r2 >> 8) as u8;
    b[15] = r2 as u8;

    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7], b[8], b[9], b[10], b[11], b[12], b[13],
        b[14], b[15]
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn user(owner: bool, admin: bool, mod_: bool, sponsor: bool) -> UserInfo {
        UserInfo {
            is_owner: owner,
            is_admin: admin,
            is_moderator: mod_,
            is_sponsor: sponsor,
        }
    }

    fn pairs(v: &[(&str, &str)]) -> Vec<(String, String)> {
        v.iter()
            .map(|(n, val)| (n.to_string(), val.to_string()))
            .collect()
    }

    // ── uuid7 generator ───────────────────────────────────────────────

    #[test]
    fn uuid7_is_well_formed() {
        let id = new_uuid7();
        assert_eq!(id.len(), 36);
        // "xxxxxxxx-xxxx-Mxxx-Nxxx-xxxxxxxxxxxx": version nibble at index 14,
        // variant nibble at index 19 (RFC 4122).
        assert_eq!(&id[14..15], "7");
        assert!(matches!(&id[19..20], "8" | "9" | "a" | "b"));
        assert!(new_uuid7() != new_uuid7());
    }

    // ── 7. Poll command parsing ────────────────────────────────────────

    fn poll(opt: &[&str]) -> Poll {
        Poll::new(
            "poll-1".to_string(),
            "Best game?".to_string(),
            opt.iter().map(|s| s.to_string()).collect(),
            false,
        )
    }

    #[test]
    fn poll_create_parse() {
        assert_eq!(
            parse_poll_command(
                "-p Best game? -1 A -2 B",
                &pairs(&[("p", "Best game?"), ("1", "A"), ("2", "B")]),
            ),
            PollCommand::Create {
                prompt: "Best game?".to_string(),
                options: vec!["A".to_string(), "B".to_string()],
                hide_counts: false,
                multi: false,
                cost: 0,
            }
        );
    }

    #[test]
    fn poll_create_recovers_multi_word_prompt_from_raw_text() {
        // The engine's flag parser assigns a flag ONE token, so a real message
        // `!poll -p Will we hit 1k? -1 Yes -2 No` arrives with flags = [("p",
        // "Will"), ("1", "Yes"), ("2", "No")] and the raw text intact. The
        // prompt must recover "Will we hit 1k?" from the raw tokens, not just
        // the single flag value "Will".
        assert_eq!(
            parse_poll_command(
                "-p Will we hit 1k? -1 Yes -2 No",
                &pairs(&[("p", "Will"), ("1", "Yes"), ("2", "No")]),
            ),
            PollCommand::Create {
                prompt: "Will we hit 1k?".to_string(),
                options: vec!["Yes".to_string(), "No".to_string()],
                hide_counts: false,
                multi: false,
                cost: 0,
            }
        );
    }

    #[test]
    fn poll_create_prompt_ignores_option_and_hide_flags() {
        // A prompt with the hide flag and numeric option flags interspersed
        // still recovers the full free text and drops the flags.
        assert_eq!(
            parse_poll_command(
                "-p Which map -h -1 Dust2 -2 Mirage -3 Inferno",
                &pairs(&[("p", "Which"), ("1", "Dust2"), ("2", "Mirage"), ("3", "Inferno"), ("h", "")]),
            ),
            PollCommand::Create {
                prompt: "Which map".to_string(),
                options: vec!["Dust2".to_string(), "Mirage".to_string(), "Inferno".to_string()],
                hide_counts: true,
                multi: false,
                cost: 0,
            }
        );
    }

    #[test]
    fn poll_create_up_to_six_options_in_order() {
        let labels = ["A", "B", "C", "D", "E", "F"];
        let flags = pairs(&[
            ("p", "Q"),
            ("1", "A"),
            ("2", "B"),
            ("3", "C"),
            ("4", "D"),
            ("5", "E"),
            ("6", "F"),
        ]);
        assert_eq!(
            parse_poll_command(
                "-p Q -1 A -2 B -3 C -4 D -5 E -6 F",
                &flags,
            ),
            PollCommand::Create {
                prompt: "Q".to_string(),
                options: labels.iter().map(|s| s.to_string()).collect(),
                hide_counts: false,
                multi: false,
                cost: 0,
            }
        );
    }

    #[test]
    fn poll_create_single_option_is_returned_for_request_more() {
        assert_eq!(
            parse_poll_command(
                "-p Q -1 A",
                &pairs(&[("p", "Q"), ("1", "A")]),
            ),
            PollCommand::Create {
                prompt: "Q".to_string(),
                options: vec!["A".to_string()],
                hide_counts: false,
                multi: false,
                cost: 0,
            }
        );
    }

    #[test]
    fn poll_create_defaults_to_yes_no_without_options() {
        assert_eq!(
            parse_poll_command("-c \"are you jolly?\"", &pairs(&[("c", "\"are")])),
            PollCommand::Create {
                prompt: "are you jolly?".to_string(),
                options: vec!["Yes".to_string(), "No".to_string()],
                hide_counts: false,
                multi: false,
                cost: 0,
            }
        );
        assert_eq!(
            parse_poll_command("-new \"\"double quoted?\"\"", &pairs(&[("new", "")])),
            PollCommand::Create {
                prompt: "double quoted?".to_string(),
                options: vec!["Yes".to_string(), "No".to_string()],
                hide_counts: false,
                multi: false,
                cost: 0,
            }
        );
        assert_eq!(
            parse_poll_command(
                "-create -1 Yes -2 No Will we nut to santas jolly cheeks?",
                &pairs(&[("create", ""), ("1", "Yes"), ("2", "No")]),
            ),
            PollCommand::Create {
                prompt: "Will we nut to santas jolly cheeks?".to_string(),
                options: vec!["Yes".to_string(), "No".to_string()],
                hide_counts: false,
                multi: false,
                cost: 0,
            }
        );
    }

    #[test]
    fn poll_create_hide_counts() {
        assert_eq!(
            parse_poll_command(
                "-p Q -1 A -2 B -h",
                &pairs(&[("p", "Q"), ("1", "A"), ("2", "B"), ("h", "")]),
            ),
            PollCommand::Create {
                prompt: "Q".to_string(),
                options: vec!["A".to_string(), "B".to_string()],
                hide_counts: true,
                multi: false,
                cost: 0,
            }
        );
    }

    #[test]
    fn poll_vote_parse() {
        assert_eq!(
            parse_poll_command("-1", &pairs(&[("1", "")])),
            PollCommand::Vote {
                option_indices: vec![0],
                additive: false,
            }
        );
        assert_eq!(
            parse_poll_command("-6", &pairs(&[("6", "")])),
            PollCommand::Vote {
                option_indices: vec![5],
                additive: false,
            }
        );
        assert_eq!(
            parse_poll_command("-7", &pairs(&[("7", "")])),
            PollCommand::None
        );
    }

    #[test]
    fn poll_end_requires_dashed_flags() {
        assert_eq!(parse_poll_command("-end", &pairs(&[("end", "")])), PollCommand::End);
        assert_eq!(parse_poll_command("-close", &pairs(&[("close", "")])), PollCommand::End);
        assert_eq!(parse_poll_command("-delete", &pairs(&[("delete", "")])), PollCommand::Delete);
        assert_eq!(parse_poll_command("stop", &[]), PollCommand::None);
        assert_eq!(parse_poll_command("end", &[]), PollCommand::None);
        assert_eq!(parse_poll_command("close", &[]), PollCommand::None);
        assert_eq!(parse_poll_command("delete", &[]), PollCommand::None);
    }

    #[test]
    fn removed_flags_are_not_valid_poll_commands() {
        assert_eq!(
            parse_poll_command("-w", &pairs(&[("w", "true")])),
            PollCommand::None
        );
        assert_eq!(
            parse_poll_command("-min 5", &pairs(&[("min", "5")])),
            PollCommand::None
        );
        assert_eq!(
            parse_poll_command("-dd", &pairs(&[("dd", "true")])),
            PollCommand::None
        );
        assert_eq!(
            parse_poll_command("-cancel", &pairs(&[("cancel", "true")])),
            PollCommand::None
        );
        assert_eq!(
            parse_poll_command("-create -w -1 A -2 B", &pairs(&[("create", ""), ("w", "true"), ("1", "A"), ("2", "B")])),
            PollCommand::Create {
                prompt: String::new(),
                options: vec!["A".to_string(), "B".to_string()],
                hide_counts: false,
                multi: false,
                cost: 0,
            }
        );
    }

    #[test]
    fn poll_bare_invocation_is_none() {
        assert_eq!(parse_poll_command("", &[]), PollCommand::None);
        assert_eq!(
            parse_poll_command("hello there", &[]),
            PollCommand::None
        );
    }

    #[test]
    fn poll_create_parses_multi_and_cost_flags_without_leaking_prompt() {
        assert_eq!(
            parse_poll_command(
                "-p Which map -m -c 5 -1 Dust2 -2 Mirage",
                &pairs(&[
                    ("p", "Which"),
                    ("m", "true"),
                    ("c", "5"),
                    ("1", "Dust2"),
                    ("2", "Mirage"),
                ]),
            ),
            PollCommand::Create {
                prompt: "Which map".to_string(),
                options: vec!["Dust2".to_string(), "Mirage".to_string()],
                hide_counts: false,
                multi: true,
                cost: 5,
            }
        );
    }

    #[test]
    fn poll_create_prompt_drops_cost_value_and_m_flag_between_words() {
        assert_eq!(
            parse_poll_command(
                "-p Which -c 10 map -m -1 A -2 B",
                &pairs(&[
                    ("p", "Which"),
                    ("c", "10"),
                    ("m", "true"),
                    ("1", "A"),
                    ("2", "B"),
                ]),
            ),
            PollCommand::Create {
                prompt: "Which map".to_string(),
                options: vec!["A".to_string(), "B".to_string()],
                hide_counts: false,
                multi: true,
                cost: 10,
            }
        );
    }

    #[test]
    fn poll_create_prompt_retains_words_after_boolean_m() {
        assert_eq!(
            parse_poll_command(
                "-p Best -m game -1 A -2 B",
                &pairs(&[("p", "Best"), ("m", "true"), ("1", "A"), ("2", "B")]),
            ),
            PollCommand::Create {
                prompt: "Best game".to_string(),
                options: vec!["A".to_string(), "B".to_string()],
                hide_counts: false,
                multi: true,
                cost: 0,
            }
        );
    }

    #[test]
    fn poll_create_cost_parsing_and_invalid_costs() {
        let expected = |cost| PollCommand::Create {
            prompt: "Q".to_string(),
            options: vec!["A".to_string(), "B".to_string()],
            hide_counts: false,
            multi: false,
            cost,
        };
        // Legacy `-c <numeric>` = create + cost.
        assert_eq!(
            parse_poll_command(
                "-p Q -c 25 -1 A -2 B",
                &pairs(&[("p", "Q"), ("1", "A"), ("2", "B"), ("c", "25")]),
            ),
            expected(25)
        );
        assert_eq!(
            parse_poll_command(
                "-p Q -c 0 -1 A -2 B",
                &pairs(&[("p", "Q"), ("1", "A"), ("2", "B"), ("c", "0")]),
            ),
            expected(0)
        );
        // Inline -c:value is also accepted by the engine parser.
        assert_eq!(
            parse_poll_command(
                "-p Q -c:7 -1 A -2 B",
                &pairs(&[("p", "Q"), ("1", "A"), ("2", "B"), ("c", "7")]),
            ),
            expected(7)
        );
        // Explicit -cost <n>.
        assert_eq!(
            parse_poll_command(
                "-p Q -cost 12 -1 A -2 B",
                &pairs(&[("p", "Q"), ("1", "A"), ("2", "B"), ("cost", "12")]),
            ),
            expected(12)
        );
        // Non-numeric/absent -c = create with cost 0.
        assert_eq!(
            parse_poll_command(
                "-p Q -c -1 A -2 B",
                &pairs(&[("p", "Q"), ("1", "A"), ("2", "B"), ("c", "")]),
            ),
            expected(0)
        );
        assert_eq!(
            parse_poll_command(
                "-p Q -1 A -2 B",
                &pairs(&[("p", "Q"), ("1", "A"), ("2", "B")]),
            ),
            expected(0)
        );
        // Invalid/negative cost rejects create.
        for (raw, flags) in [
            (
                "-p Q -cost abc -1 A -2 B",
                pairs(&[("p", "Q"), ("1", "A"), ("2", "B"), ("cost", "abc")]),
            ),
            (
                "-p Q -cost -5 -1 A -2 B",
                pairs(&[("p", "Q"), ("1", "A"), ("2", "B"), ("cost", "-5")]),
            ),
            (
                "-p Q -cost -1 A -2 B",
                pairs(&[("p", "Q"), ("1", "A"), ("2", "B"), ("cost", "")]),
            ),
            (
                "-p Q -c -5 -1 A -2 B",
                pairs(&[("p", "Q"), ("1", "A"), ("2", "B"), ("c", "-5")]),
            ),
        ] {
            assert_eq!(
                parse_poll_command(raw, &flags),
                PollCommand::None,
                "should reject {raw}"
            );
        }
    }

    #[test]
    fn poll_vote_parses_multiple_indices_deduped() {
        assert_eq!(
            parse_poll_command(
                "-3 -1 -1",
                &pairs(&[("3", "true"), ("1", "true")]),
            ),
            PollCommand::Vote {
                option_indices: vec![0, 2],
                additive: false,
            }
        );
    }

    // ── 8. Poll voting ─────────────────────────────────────────────────

    #[test]
    fn poll_cast_vote_records_and_increments() {
        let mut p = poll(&["A", "B"]);
        assert_eq!(
            p.cast_vote("u1", &[0]),
            Ok(VoteResult {
                outcome: VoteOutcome::FirstVote,
                selected: vec![0],
            })
        );
        assert_eq!(
            p.cast_vote("u2", &[1]),
            Ok(VoteResult {
                outcome: VoteOutcome::FirstVote,
                selected: vec![1],
            })
        );
        assert_eq!(p.votes, vec![1, 1]);
        assert_eq!(p.total(), 2);
        assert_eq!(p.voters["u1"], vec![0]);
        assert_eq!(p.voters["u2"], vec![1]);
    }

    #[test]
    fn poll_cast_vote_out_of_range_is_invalid_option() {
        let mut p = poll(&["A", "B"]);
        assert_eq!(p.cast_vote("u1", &[2]), Err(PollError::InvalidOption));
        assert_eq!(p.cast_vote("u1", &[99]), Err(PollError::InvalidOption));
        assert_eq!(p.cast_vote("u1", &[]), Err(PollError::NoSelection));
    }

    #[test]
    fn poll_single_revote_replaces_old_option_and_updates_counts() {
        let mut p = poll(&["A", "B"]);
        p.cast_vote("u1", &[0]).unwrap();
        p.cast_vote("u2", &[0]).unwrap();
        assert_eq!(p.votes, vec![2, 0]);
        let res = p.cast_vote("u1", &[1]).unwrap();
        assert_eq!(res.outcome, VoteOutcome::Changed);
        assert_eq!(res.selected, vec![1]);
        assert_eq!(p.votes, vec![1, 1]);
        assert_eq!(p.total(), 2);
        assert_eq!(p.voters["u1"], vec![1]);
    }

    #[test]
    fn poll_single_repeat_same_option_is_unchanged() {
        let mut p = poll(&["A", "B"]);
        p.cast_vote("u1", &[0]).unwrap();
        let res = p.cast_vote("u1", &[0]).unwrap();
        assert_eq!(res.outcome, VoteOutcome::Unchanged);
        assert_eq!(res.selected, vec![0]);
        assert_eq!(p.votes, vec![1, 0]);
        assert_eq!(p.total(), 1);
    }

    #[test]
    fn poll_single_rejects_multiple_indices() {
        let mut p = poll(&["A", "B"]);
        assert_eq!(
            p.cast_vote("u1", &[0, 1]),
            Err(PollError::MultipleNotAllowed)
        );
        assert_eq!(p.votes, vec![0, 0]);
        assert!(!p.has_voted("u1"));
    }

    #[test]
    fn poll_multi_replaces_whole_selection_set() {
        let mut p = Poll::new_configured(
            "poll-1".to_string(),
            "Best game?".to_string(),
            vec!["A".to_string(), "B".to_string(), "C".to_string()],
            false,
            true,
            0,
        );
        let first = p.cast_vote("u1", &[2, 0, 2]).unwrap();
        assert_eq!(first.outcome, VoteOutcome::FirstVote);
        assert_eq!(first.selected, vec![0, 2]);
        assert_eq!(p.votes, vec![1, 0, 1]);
        assert_eq!(p.total(), 2);

        let changed = p.cast_vote("u1", &[1]).unwrap();
        assert_eq!(changed.outcome, VoteOutcome::Changed);
        assert_eq!(changed.selected, vec![1]);
        assert_eq!(p.votes, vec![0, 1, 0]);
        assert_eq!(p.total(), 1);

        let unchanged = p.cast_vote("u1", &[1, 1]).unwrap();
        assert_eq!(unchanged.outcome, VoteOutcome::Unchanged);
        assert_eq!(unchanged.selected, vec![1]);
        assert_eq!(p.votes, vec![0, 1, 0]);
    }

    #[test]
    fn poll_multi_validates_every_index() {
        let mut p = Poll::new_configured(
            "poll-1".to_string(),
            "Best game?".to_string(),
            vec!["A".to_string(), "B".to_string()],
            false,
            true,
            0,
        );
        assert_eq!(p.cast_vote("u1", &[0, 5]), Err(PollError::InvalidOption));
        assert_eq!(p.votes, vec![0, 0]);
        assert!(!p.has_voted("u1"));
    }

    #[test]
    fn poll_closed_rejects_votes() {
        let mut p = poll(&["A", "B"]);
        p.close();
        assert_eq!(p.cast_vote("u1", &[0]), Err(PollError::Closed));
    }

    // ── 8b. Poll gates, cost and confirmation ──────────────────────────

    #[test]
    fn vote_gate_checks_role_rank_and_rep() {
        let basic = user(false, false, false, false);
        let mod_ = user(false, false, true, false);
        // Default gating: plain user passes role, rank 0, no rep floor.
        assert_eq!(vote_gate(Some(&basic), 0.0, 0, 0, "user", 0.0, None), Ok(()));
        // Missing user fails role.
        assert_eq!(
            vote_gate(None, 1.0, 100, 0, "user", 0.0, None),
            Err(VoteGateError::Role)
        );
        // Role requirement.
        assert_eq!(
            vote_gate(Some(&basic), 1.0, 100, 0, "mod", 0.0, None),
            Err(VoteGateError::Role)
        );
        assert_eq!(vote_gate(Some(&mod_), 1.0, 100, 0, "mod", 0.0, None), Ok(()));
        // Rank floor (0.5 > 0.4 fails, equality passes).
        assert_eq!(
            vote_gate(Some(&basic), 0.4, 0, 0, "user", 0.5, None),
            Err(VoteGateError::Rank)
        );
        assert_eq!(vote_gate(Some(&basic), 0.5, 0, 0, "user", 0.5, None), Ok(()));
        // Reputation = merits - demerits.
        assert_eq!(
            vote_gate(Some(&basic), 1.0, 10, 6, "user", 0.0, Some(5)),
            Err(VoteGateError::Reputation)
        );
        assert_eq!(
            vote_gate(Some(&basic), 1.0, 10, 5, "user", 0.0, Some(5)),
            Ok(())
        );
        assert_eq!(
            vote_gate(Some(&basic), 1.0, 0, 5, "user", 0.0, Some(-5)),
            Ok(())
        );
        assert_eq!(
            vote_gate(Some(&basic), 1.0, 0, 10, "user", 0.0, Some(-5)),
            Err(VoteGateError::Reputation)
        );
    }

    #[test]
    fn vote_cost_charges_only_first_vote_when_cost_positive() {
        assert_eq!(vote_cost(true, 5, 4), Err(VoteCostError::InsufficientScore));
        assert_eq!(vote_cost(true, 5, 5), Ok(5));
        // Revotes/updates are free even with an empty score.
        assert_eq!(vote_cost(false, 5, 0), Ok(0));
        // Free polls charge nothing.
        assert_eq!(vote_cost(true, 0, 0), Ok(0));
        assert_eq!(vote_cost(true, -3, 0), Ok(0));
    }

    #[test]
    fn vote_confirmation_states_outcome_labels_and_cost() {
        let mut p = Poll::new_configured(
            "poll-1".to_string(),
            "Best game?".to_string(),
            vec!["Dust2".to_string(), "Mirage".to_string(), "Inferno".to_string()],
            false,
            true,
            5,
        );
        let r = p.cast_vote("u1", &[0, 2]).unwrap();
        let msg = vote_confirmation(&p, &r, 5);
        assert!(msg.contains("counted"));
        assert!(msg.contains("Dust2, Inferno"));
        assert!(msg.contains("cost: 5 points"));
        assert!(msg.contains("Best game?"));

        let changed = p.cast_vote("u1", &[1]).unwrap();
        let msg = vote_confirmation(&p, &changed, 0);
        assert!(msg.contains("updated"));
        assert!(msg.contains("Mirage"));
        assert!(!msg.contains("cost"));

        let unchanged = p.cast_vote("u1", &[1]).unwrap();
        let msg = vote_confirmation(&p, &unchanged, 0);
        assert!(msg.contains("unchanged"));
        assert!(msg.contains("Mirage"));
    }

    #[test]
    fn parse_css_helpers_default_to_none_on_missing_or_bad_values() {
        let mut css = HashMap::new();
        css.insert("rank_value".to_string(), "0.75".to_string());
        css.insert("score".to_string(), "42".to_string());
        css.insert("bad".to_string(), "nope".to_string());
        assert_eq!(parse_css_f32(&css, "rank_value"), Some(0.75));
        assert_eq!(parse_css_i32(&css, "score"), Some(42));
        assert_eq!(parse_css_f32(&css, "missing"), None);
        assert_eq!(parse_css_i32(&css, "bad"), None);
    }

    // ── 9. Poll close / winner ─────────────────────────────────────────

    #[test]
    fn poll_close_picks_strict_winner() {
        let mut p = poll(&["A", "B", "C"]);
        for (u, opt) in [("u1", 0), ("u2", 0), ("u3", 0), ("u4", 0), ("u5", 0)] {
            p.cast_vote(u, &[opt]).unwrap();
        }
        p.cast_vote("u6", &[1]).unwrap();
        p.cast_vote("u7", &[1]).unwrap();
        p.cast_vote("u8", &[2]).unwrap();
        assert_eq!(p.close(), Some(0));
        assert_eq!(p.status, PollStatus::Closed);
        assert_eq!(p.winner_index, 0);
    }

    #[test]
    fn poll_close_top_tie_has_no_winner() {
        let mut p = poll(&["A", "B", "C"]);
        for (u, opt) in [("u1", 0), ("u2", 0), ("u3", 0)] {
            p.cast_vote(u, &[opt]).unwrap();
        }
        for (u, opt) in [("u4", 1), ("u5", 1), ("u6", 1)] {
            p.cast_vote(u, &[opt]).unwrap();
        }
        p.cast_vote("u7", &[2]).unwrap();
        assert_eq!(p.close(), None);
        assert_eq!(p.status, PollStatus::Closed);
        assert_eq!(p.winner_index, -1);
    }

    #[test]
    fn poll_close_all_zero_has_no_winner() {
        let mut p = poll(&["A", "B", "C"]);
        assert_eq!(p.close(), None);
        assert_eq!(p.status, PollStatus::Closed);
        assert_eq!(p.winner_index, -1);
    }

    // ── 10. Poll renderer ──────────────────────────────────────────────

    #[test]
    fn poll_render_open_hidden_shows_question_marks() {
        let s = render_poll_screen(
            "Best game?",
            &["A".to_string(), "B".to_string()],
            &[5, 3],
            8,
            PollStatus::Open,
            -1,
            true,
        );
        assert!(s.contains("Poll: Best game?"));
        assert!(s.contains("1. A : ?"));
        assert!(s.contains("2. B : ?"));
        assert!(!s.contains(": 5"));
        assert!(!s.contains(">>>"));
    }

    #[test]
    fn poll_render_open_shown_shows_counts() {
        let s = render_poll_screen(
            "Best game?",
            &["A".to_string(), "B".to_string()],
            &[5, 3],
            8,
            PollStatus::Open,
            -1,
            false,
        );
        assert!(s.contains("1. A : 5"));
        assert!(s.contains("2. B : 3"));
        assert!(s.contains("Total votes: 8"));
        assert!(!s.contains(">>>"));
    }

    #[test]
    fn poll_render_closed_shows_counts_and_winner() {
        let s = render_poll_screen(
            "Best game?",
            &["A".to_string(), "B".to_string()],
            &[5, 3],
            8,
            PollStatus::Closed,
            0,
            false,
        );
        assert!(s.contains("1. A : 5"));
        assert!(s.contains("2. B : 3"));
        assert!(s.contains(">>> winner: A <<<"));
    }

    #[test]
    fn poll_render_closed_tie_shows_no_winner() {
        let s = render_poll_screen(
            "Best game?",
            &["A".to_string(), "B".to_string()],
            &[3, 3],
            6,
            PollStatus::Closed,
            -1,
            false,
        );
        assert!(s.contains(">>> no winner (tie) <<<"));
    }

    #[test]
    fn poll_render_idle_screen() {
        let s = render_poll_idle();
        assert!(s.contains("No active poll."));
    }

    // ── 11. New poll flags, additive voting, platform counts ───────────

    #[test]
    fn poll_create_flag_aliases_and_prompt_forms() {
        let base = |prompt: &str, cost: i32| PollCommand::Create {
            prompt: prompt.to_string(),
            options: vec!["A".to_string(), "B".to_string()],
            hide_counts: false,
            multi: false,
            cost,
        };
        // -create with trailing positional prompt after removing flags/options.
        assert_eq!(
            parse_poll_command(
                "-create Best game -1 A -2 B",
                &pairs(&[("create", ""), ("1", "A"), ("2", "B")]),
            ),
            base("Best game", 0)
        );
        // -c alone creates, non-numeric value is a prompt word, cost 0.
        assert_eq!(
            parse_poll_command(
                "-c Best game -1 A -2 B",
                &pairs(&[("c", "Best"), ("1", "A"), ("2", "B")]),
            ),
            base("Best game", 0)
        );
        // -c <numeric> = create + cost.
        assert_eq!(
            parse_poll_command(
                "-c 1000 Best game -1 A -2 B",
                &pairs(&[("c", "1000"), ("1", "A"), ("2", "B")]),
            ),
            base("Best game", 1000)
        );
        // -prompt alias with multi-word recovery.
        assert_eq!(
            parse_poll_command(
                "-prompt Will we hit 1k? -1 A -2 B",
                &pairs(&[("prompt", "Will"), ("1", "A"), ("2", "B")]),
            ),
            base("Will we hit 1k?", 0)
        );
        // -p silent (no value) still takes the trailing words as prompt.
        assert_eq!(
            parse_poll_command(
                "-p Will we hit 1k? -1 A -2 B",
                &pairs(&[("p", ""), ("1", "A"), ("2", "B")]),
            ),
            base("Will we hit 1k?", 0)
        );
        // Empty prompt is allowed when there is no prompt text.
        assert_eq!(
            parse_poll_command(
                "-create -1 A -2 B",
                &pairs(&[("create", ""), ("1", "A"), ("2", "B")]),
            ),
            base("", 0)
        );
        assert_eq!(
            parse_poll_command(
                "-p -1 A -2 B",
                &pairs(&[("p", ""), ("1", "A"), ("2", "B")]),
            ),
            base("", 0)
        );
        // Multiple + hide aliases/options.
        assert_eq!(
            parse_poll_command(
                "-create -m -h -cost 5 -1 A -2 B",
                &pairs(&[
                    ("create", ""),
                    ("m", "true"),
                    ("h", "true"),
                    ("cost", "5"),
                    ("1", "A"),
                    ("2", "B"),
                ]),
            ),
            PollCommand::Create {
                prompt: String::new(),
                options: vec!["A".to_string(), "B".to_string()],
                hide_counts: true,
                multi: true,
                cost: 5,
            }
        );
    }

    #[test]
    fn poll_end_and_delete_aliases() {
        assert_eq!(
            parse_poll_command("-end", &pairs(&[("end", "")])),
            PollCommand::End
        );
        assert_eq!(
            parse_poll_command("-close", &pairs(&[("close", "")])),
            PollCommand::End
        );
        assert_eq!(
            parse_poll_command("-delete", &pairs(&[("delete", "")])),
            PollCommand::Delete
        );
        // Bare words / legacy short flags are deliberately invalid now.
        assert_eq!(parse_poll_command("stop", &[]), PollCommand::None);
        assert_eq!(parse_poll_command("end", &[]), PollCommand::None);
        assert_eq!(parse_poll_command("close", &[]), PollCommand::None);
        assert_eq!(parse_poll_command("delete", &[]), PollCommand::None);
        assert_eq!(
            parse_poll_command("-e", &pairs(&[("e", "")])),
            PollCommand::End
        );
        assert_eq!(parse_poll_command("-d", &pairs(&[("d", "")])), PollCommand::None);
    }

    #[test]
    fn poll_yes_no_parses_case_insensitive_additive() {
        for raw in ["yes", "Y", "TRUE"] {
            assert_eq!(
                parse_poll_command(raw, &[]),
                PollCommand::Vote {
                    option_indices: vec![0],
                    additive: true,
                },
                "{raw}"
            );
        }
        for raw in ["no", "n", "False"] {
            assert_eq!(
                parse_poll_command(raw, &[]),
                PollCommand::Vote {
                    option_indices: vec![1],
                    additive: true,
                },
                "{raw}"
            );
        }
    }

    #[test]
    fn additive_yes_no_votes_limit_two_and_second_updates_selection() {
        let mut p = poll(&["A", "B"]);
        let r1 = p.cast_additive_vote("u1", &[0], 1000).unwrap();
        assert_eq!(r1.outcome, VoteOutcome::FirstVote);
        // Second vote by the same user replaces their selection instead of
        // stacking a second count.
        let r2 = p.cast_additive_vote("u1", &[1], 2000).unwrap();
        assert_eq!(r2.outcome, VoteOutcome::Changed);
        assert_eq!(p.votes, vec![0, 1]);
        assert_eq!(p.vote_log.len(), 1);
        assert_eq!(p.vote_log[0].timestamp_ms, 2000);
        // Third vote attempt is rejected.
        assert_eq!(
            p.cast_additive_vote("u1", &[0], 2500),
            Err(PollError::VoteLimit)
        );
        // Same-option repeat still counts as the second attempt (no stacking).
        let mut q = poll(&["A", "B"]);
        q.cast_additive_vote("u2", &[0], 1000).unwrap();
        let repeated = q.cast_additive_vote("u2", &[0], 2000).unwrap();
        assert_eq!(repeated.outcome, VoteOutcome::Unchanged);
        assert_eq!(q.votes, vec![1, 0]);
        assert_eq!(q.vote_log.len(), 1);
        assert_eq!(q.cast_additive_vote("u2", &[1], 3000), Err(PollError::VoteLimit));
        // Other users still have their own two-vote allowance.
        q.cast_additive_vote("u3", &[1], 3500).unwrap();
        assert_eq!(q.votes, vec![1, 1]);
        assert_eq!(q.vote_log.len(), 2);
    }

    #[test]
    fn additive_vote_rejects_when_closed() {
        let mut p = poll(&["Yes", "No"]);
        p.close();
        assert_eq!(
            p.cast_additive_vote("u1", &[0], 1000),
            Err(PollError::Closed)
        );
    }

    fn report(platform: &str, counts: Vec<i32>, status: &str) -> PlatformPollReport {
        PlatformPollReport {
            platform: platform.to_string(),
            poll_id: "poll-1".to_string(),
            revision: 1,
            ok: true,
            error: String::new(),
            status: status.to_string(),
            platform_poll_id: format!("native-{platform}"),
            title: String::new(),
            options: vec![],
            counts,
            multiple: false,
            updated_at_ms: 0,
        }
    }

    #[test]
    fn combined_counts_merge_local_and_platform_reports() {
        let mut p = poll(&["Yes", "No"]);
        p.cast_vote("u1", &[0]).unwrap();
        assert_eq!(p.combined_counts(), vec![1, 0]);

        // Platform counts are padded/truncated to options length.
        assert!(p.apply_platform_report(&report("twitch", vec![5, 2, 99], "active")));
        assert_eq!(p.combined_counts(), vec![6, 2]);
        assert_eq!(p.total(), 8);

        // A newer report for the same platform replaces its counts.
        assert!(p.apply_platform_report(&report("twitch", vec![1, 4], "active")));
        assert_eq!(p.combined_counts(), vec![2, 4]);

        // A second platform adds its own counts (double counting accepted).
        assert!(p.apply_platform_report(&report("discord", vec![10], "active")));
        assert_eq!(p.combined_counts(), vec![12, 4]);
        assert_eq!(p.total(), 16);

        // Failed reports are ignored; identical reports do not bump revision.
        let mut failed = report("youtube", vec![99, 99], "active");
        failed.ok = false;
        assert!(!p.apply_platform_report(&failed));
        assert_eq!(p.combined_counts(), vec![12, 4]);
        let rev = p.revision;
        assert!(!p.apply_platform_report(&report("discord", vec![10], "active")));
        assert_eq!(p.revision, rev);
    }

    #[test]
    fn platform_status_closes_local_only_when_every_report_is_closed() {
        let mut p = poll(&["A", "B"]);
        assert!(!p.all_platforms_closed());
        p.apply_platform_report(&report("twitch", vec![1, 0], "active"));
        assert!(!p.all_platforms_closed());
        p.apply_platform_report(&report("discord", vec![0, 1], "active"));
        assert!(!p.all_platforms_closed());
        p.apply_platform_report(&report("twitch", vec![1, 0], "closed"));
        assert!(!p.all_platforms_closed());
        p.apply_platform_report(&report("discord", vec![0, 1], "deleted"));
        assert!(p.all_platforms_closed());
    }

    #[test]
    fn close_winner_uses_combined_platform_counts() {
        let mut p = poll(&["A", "B"]);
        p.cast_vote("u1", &[0]).unwrap();
        p.apply_platform_report(&report("twitch", vec![0, 5], "active"));
        assert_eq!(p.close(), Some(1));
        assert_eq!(p.winner_index, 1);
    }

    #[test]
    fn parse_platform_reports_reads_status_payload() {
        let blob = serde_json::json!({
            "reports": [
                {
                    "platform": "twitch",
                    "poll_id": "poll-1",
                    "revision": 3,
                    "ok": true,
                    "error": "",
                    "status": "active",
                    "platform_poll_id": "tw-9",
                    "title": "Q?",
                    "options": ["A", "B"],
                    "counts": [4, 7],
                    "multiple": true,
                    "updated_at_ms": 123456,
                },
                {
                    "platform": "discord",
                    "poll_id": "poll-1",
                    "ok": false,
                    "error": "boom",
                    "status": "active",
                    "counts": [1, 1],
                }
            ]
        })
        .to_string();
        let reports = parse_platform_reports(&blob);
        assert_eq!(reports.len(), 2);
        assert_eq!(reports[0].platform, "twitch");
        assert_eq!(reports[0].revision, 3);
        assert!(reports[0].ok);
        assert_eq!(reports[0].counts, vec![4, 7]);
        assert_eq!(reports[0].platform_poll_id, "tw-9");
        assert!(reports[0].multiple);
        assert_eq!(reports[0].updated_at_ms, 123456);
        assert_eq!(reports[1].platform, "discord");
        assert!(!reports[1].ok);
        assert_eq!(reports[1].error, "boom");
        assert!(parse_platform_reports("not json").is_empty());
    }

    #[test]
    fn removed_wager_flags_produce_deprecation_hint() {
        for (raw, flags) in [
            ("-w", pairs(&[("w", "true")])),
            ("-dd", pairs(&[("dd", "true")])),
            ("-cancel", pairs(&[("cancel", "true")])),
            ("-f", pairs(&[("f", "true")])),
            ("-min 5", pairs(&[("min", "5")])),
            ("-minimum 5", pairs(&[("minimum", "5")])),
            ("-max 50", pairs(&[("max", "50")])),
            ("-maximum 50", pairs(&[("maximum", "50")])),
            ("-t 60", pairs(&[("t", "60")])),
            ("-a 100", pairs(&[("a", "100")])),
        ] {
            assert_eq!(parse_poll_command(raw, &flags), PollCommand::None, "{raw}");
            let hint = wager_deprecation_hint(raw, &flags);
            assert!(hint.is_some(), "expected hint for {raw}");
            assert!(hint.unwrap().contains("!prediction"));
        }
        // Arbitrary unknown flags and plain non-commands stay quiet.
        for (raw, flags) in [
            ("-foo", pairs(&[("foo", "true")])),
            ("", pairs(&[])),
            ("hello", pairs(&[])),
        ] {
            assert_eq!(wager_deprecation_hint(raw, &flags), None, "{raw}");
        }
    }

    #[test]
    fn legacy_wager_state_detection() {
        assert!(is_legacy_wager_state(&serde_json::json!({"wager": true})));
        assert!(is_legacy_wager_state(&serde_json::json!({
            "status": "open", "wagers": {"u1": 100}
        })));
        assert!(is_legacy_wager_state(&serde_json::json!({
            "status": "open", "wagers": [{"user": "u1"}]
        })));
        assert!(!is_legacy_wager_state(&serde_json::json!({
            "status": "open", "wager": false, "wagers": {}
        })));
        assert!(!is_legacy_wager_state(&serde_json::json!({
            "status": "open", "options": ["A", "B"]
        })));
    }

}
