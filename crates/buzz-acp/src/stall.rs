//! Stall rule for turns under an admission controller (delineatormedia/kettle#521).
//!
//! A turn that holds a slot and does nothing must be stopped, without killing
//! a long healthy turn (a 20-minute build that prints nothing to ACP). Each
//! worker is its own ACP child, so every signal here belongs to one turn:
//!
//! - the time of this child's latest JSON-RPC frame;
//! - the tool calls it opened and has not yet completed or failed;
//! - CPU time plus I/O bytes of the child's process tree, sampled every
//!   [`SAMPLE_EVERY`] by default.
//!
//! **Progress** is a frame, a tool opening or closing, or (while a tool is
//! open) tree growth of at least the configured CPU or I/O within the
//! progress window ([`PROGRESS_WINDOW`] by default).
//!
//! - **(A) model silence:** no tool open and no frame for `silence`.
//! - **(B) dead tool:** a tool open and no progress for `tool`.
//!
//! [`StallWatch`] is the pure rule; [`sample_tree`] reads `/proc` (Linux only;
//! elsewhere a tool turn never shows tree progress and rule B relies on
//! frames alone).

use std::collections::{HashSet, VecDeque};
use std::time::Duration;

use tokio::time::Instant;

/// Default for how often the process tree is sampled while a turn runs.
pub const SAMPLE_EVERY: Duration = Duration::from_secs(30);
/// Default window within which tree growth counts as progress.
pub const PROGRESS_WINDOW: Duration = Duration::from_secs(120);

/// Thresholds for the stall rule. Present only when an admission controller
/// is configured.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StallConfig {
    /// Rule A: no frame for this long with no tool open.
    pub silence: Duration,
    /// Rule B: no progress for this long with a tool open.
    pub tool: Duration,
    /// Tree CPU growth within `window` that counts as progress.
    pub min_cpu: Duration,
    /// Tree I/O growth (bytes read plus written) within `window` that
    /// counts as progress.
    pub min_io_bytes: u64,
    /// How often the process tree is sampled ([`SAMPLE_EVERY`]).
    pub sample_every: Duration,
    /// Window for tree growth ([`PROGRESS_WINDOW`]).
    pub window: Duration,
}

/// Which rule stopped the turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StallKind {
    /// Rule A: the model stopped responding.
    Silence,
    /// Rule B: an open tool made no progress.
    Tool,
}

impl StallKind {
    /// What the user is told in the turn's thread.
    pub fn notice(self) -> &'static str {
        match self {
            Self::Silence => {
                "I stopped because the model stopped responding for 5 minutes. Mention me to try again."
            }
            Self::Tool => {
                "I stopped because my tool made no progress for 15 minutes. Mention me to try again."
            }
        }
    }
}

/// Cumulative activity of one process tree.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TreeSample {
    /// User plus system CPU of the tree, including reaped children.
    pub cpu: Duration,
    /// Bytes read plus written (`rchar + wchar`) by the live tree.
    pub io_bytes: u64,
}

/// The stall rule for one prompt.
#[derive(Debug)]
pub struct StallWatch {
    cfg: StallConfig,
    last_frame: Instant,
    last_progress: Instant,
    open_tools: HashSet<String>,
    samples: VecDeque<(Instant, TreeSample)>,
    next_sample: Instant,
}

impl StallWatch {
    /// Start watching a prompt sent at `now`.
    pub fn new(cfg: StallConfig, now: Instant) -> Self {
        Self {
            cfg,
            last_frame: now,
            last_progress: now,
            open_tools: HashSet::new(),
            samples: VecDeque::new(),
            next_sample: now,
        }
    }

    /// Any JSON-RPC frame from the child.
    pub fn on_frame(&mut self, now: Instant) {
        self.last_frame = now;
        self.last_progress = now;
    }

    /// Track tool calls from a `session/update` frame (call after
    /// [`on_frame`](Self::on_frame)).
    pub fn on_update(&mut self, msg: &serde_json::Value) {
        let update = &msg["params"]["update"];
        let kind = update.get("sessionUpdate").and_then(|v| v.as_str());
        let Some(id) = update.get("toolCallId").and_then(|v| v.as_str()) else {
            return;
        };
        let done = matches!(
            update.get("status").and_then(|v| v.as_str()),
            Some("completed" | "failed")
        );
        match kind {
            Some("tool_call" | "tool_call_update") if done => {
                self.open_tools.remove(id);
            }
            Some("tool_call") => {
                self.open_tools.insert(id.to_string());
            }
            _ => {}
        }
    }

    /// True while any tool call is open.
    pub fn tool_open(&self) -> bool {
        !self.open_tools.is_empty()
    }

    /// True when a tree sample is due at `now`.
    pub fn sample_due(&self, now: Instant) -> bool {
        now >= self.next_sample
    }

    /// Record a tree sample (or `None` when it couldn't be read). Returns
    /// true when it shows progress: growth of at least the configured CPU or
    /// I/O within the progress window, while a tool is open.
    pub fn on_sample(&mut self, now: Instant, sample: Option<TreeSample>) -> bool {
        self.next_sample = now + self.cfg.sample_every;
        let Some(sample) = sample else {
            return false;
        };
        // The baseline is the oldest sample still inside the window.
        while self
            .samples
            .front()
            .is_some_and(|(t, _)| now.duration_since(*t) > self.cfg.window)
        {
            self.samples.pop_front();
        }
        let progressed = match self.samples.front() {
            Some((_, base)) if self.tool_open() => {
                sample.cpu.saturating_sub(base.cpu) >= self.cfg.min_cpu
                    || sample.io_bytes.saturating_sub(base.io_bytes) >= self.cfg.min_io_bytes
            }
            _ => false,
        };
        self.samples.push_back((now, sample));
        if progressed {
            // The growth happened since the baseline: restart the window so
            // one burst doesn't count again on the next samples.
            self.samples.retain(|(t, _)| *t == now);
            self.last_progress = now;
        }
        progressed
    }

    /// The rule that fires at `now`, if any.
    pub fn check(&self, now: Instant) -> Option<StallKind> {
        if self.tool_open() {
            (now.duration_since(self.last_progress) >= self.cfg.tool).then_some(StallKind::Tool)
        } else {
            (now.duration_since(self.last_frame) >= self.cfg.silence).then_some(StallKind::Silence)
        }
    }

    /// The next instant at which [`check`](Self::check) or a sample is due.
    pub fn next_wake(&self) -> Instant {
        let rule = if self.tool_open() {
            self.last_progress + self.cfg.tool
        } else {
            self.last_frame + self.cfg.silence
        };
        rule.min(self.next_sample)
    }
}

/// Sample the process tree rooted at `root` (Linux; `None` elsewhere or
/// when the root is gone).
pub fn sample_tree(root: u32) -> Option<TreeSample> {
    #[cfg(target_os = "linux")]
    {
        linux::sample_tree(root)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = root;
        None
    }
}

#[cfg(target_os = "linux")]
mod linux {
    use super::TreeSample;
    use std::collections::{HashMap, VecDeque};
    use std::time::Duration;

    /// Clock ticks per second for `/proc/<pid>/stat` times. Linux reports
    /// USER_HZ, which is 100 on every architecture it supports.
    const TICKS_PER_SEC: u64 = 100;

    struct Stat {
        ppid: u32,
        /// utime + stime + cutime + cstime, in ticks.
        ticks: u64,
    }

    fn stat(pid: u32) -> Option<Stat> {
        let raw = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
        // The command name is in parentheses and may contain spaces.
        let rest = &raw[raw.rfind(')')? + 1..];
        let fields: Vec<&str> = rest.split_whitespace().collect();
        // After the name: state(0) ppid(1) ... utime(11) stime(12) cutime(13) cstime(14).
        let num = |i: usize| fields.get(i).and_then(|f| f.parse::<i64>().ok());
        let ppid = u32::try_from(num(1)?).ok()?;
        let ticks = [11, 12, 13, 14]
            .iter()
            .map(|&i| num(i).map(|v| u64::try_from(v).unwrap_or(0)))
            .sum::<Option<u64>>()?;
        Some(Stat { ppid, ticks })
    }

    fn io_bytes(pid: u32) -> u64 {
        let Ok(raw) = std::fs::read_to_string(format!("/proc/{pid}/io")) else {
            return 0;
        };
        raw.lines()
            .filter_map(|l| {
                let (k, v) = l.split_once(':')?;
                matches!(k, "rchar" | "wchar").then(|| v.trim().parse::<u64>().ok())?
            })
            .sum()
    }

    pub(super) fn sample_tree(root: u32) -> Option<TreeSample> {
        let mut stats: HashMap<u32, Stat> = HashMap::new();
        let mut children: HashMap<u32, Vec<u32>> = HashMap::new();
        for entry in std::fs::read_dir("/proc").ok()?.flatten() {
            let Some(pid) = entry
                .file_name()
                .to_str()
                .and_then(|n| n.parse::<u32>().ok())
            else {
                continue;
            };
            if let Some(s) = stat(pid) {
                children.entry(s.ppid).or_default().push(pid);
                stats.insert(pid, s);
            }
        }
        stats.get(&root)?;
        let mut ticks = 0u64;
        let mut io = 0u64;
        let mut todo = VecDeque::from([root]);
        while let Some(pid) = todo.pop_front() {
            if let Some(s) = stats.get(&pid) {
                ticks = ticks.saturating_add(s.ticks);
                io = io.saturating_add(io_bytes(pid));
            }
            if let Some(kids) = children.get(&pid) {
                todo.extend(kids.iter().copied());
            }
        }
        Some(TreeSample {
            cpu: Duration::from_millis(ticks.saturating_mul(1000 / TICKS_PER_SEC)),
            io_bytes: io,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg() -> StallConfig {
        StallConfig {
            silence: Duration::from_secs(300),
            tool: Duration::from_secs(900),
            min_cpu: Duration::from_millis(500),
            min_io_bytes: 65536,
            sample_every: SAMPLE_EVERY,
            window: PROGRESS_WINDOW,
        }
    }

    fn tool(kind: &str, id: &str, status: Option<&str>) -> serde_json::Value {
        let mut update = serde_json::json!({"sessionUpdate": kind, "toolCallId": id});
        if let Some(s) = status {
            update["status"] = s.into();
        }
        serde_json::json!({"method": "session/update", "params": {"update": update}})
    }

    fn at(t0: Instant, secs: u64) -> Instant {
        t0 + Duration::from_secs(secs)
    }

    fn sample(cpu_ms: u64, io: u64) -> Option<TreeSample> {
        Some(TreeSample {
            cpu: Duration::from_millis(cpu_ms),
            io_bytes: io,
        })
    }

    #[test]
    fn rule_a_fires_after_300s_of_silence_with_no_tool_open() {
        let t0 = Instant::now();
        let mut w = StallWatch::new(cfg(), t0);
        assert_eq!(w.check(at(t0, 299)), None);
        w.on_frame(at(t0, 200));
        assert_eq!(w.check(at(t0, 499)), None);
        assert_eq!(w.check(at(t0, 500)), Some(StallKind::Silence));
        assert_eq!(w.next_wake().max(at(t0, 500)), at(t0, 500));
    }

    #[test]
    fn rule_b_waits_900s_while_a_tool_is_open() {
        let t0 = Instant::now();
        let mut w = StallWatch::new(cfg(), t0);
        w.on_frame(t0);
        w.on_update(&tool("tool_call", "t1", Some("pending")));
        assert!(w.tool_open());
        // Silence alone doesn't stop a tool turn.
        assert_eq!(w.check(at(t0, 899)), None);
        assert_eq!(w.check(at(t0, 900)), Some(StallKind::Tool));
        // Closing the tool returns to rule A.
        w.on_frame(at(t0, 901));
        w.on_update(&tool("tool_call_update", "t1", Some("completed")));
        assert!(!w.tool_open());
        assert_eq!(w.check(at(t0, 1200)), None);
        assert_eq!(w.check(at(t0, 1201)), Some(StallKind::Silence));
    }

    #[test]
    fn failed_tools_close_and_instant_tools_never_open() {
        let t0 = Instant::now();
        let mut w = StallWatch::new(cfg(), t0);
        w.on_update(&tool("tool_call", "a", None));
        w.on_update(&tool("tool_call", "b", Some("completed")));
        w.on_update(&tool("tool_call_update", "a", Some("in_progress")));
        assert!(w.tool_open());
        w.on_update(&tool("tool_call_update", "a", Some("failed")));
        assert!(!w.tool_open());
    }

    fn busy_tool_turn(step: impl Fn(u64) -> Option<TreeSample>) -> Option<(u64, StallKind)> {
        let t0 = Instant::now();
        let mut w = StallWatch::new(cfg(), t0);
        w.on_frame(t0);
        w.on_update(&tool("tool_call", "build", None));
        // Sample every 30 s for 20 minutes, with no frames.
        for i in 0..=40 {
            let now = at(t0, i * 30);
            if w.sample_due(now) {
                w.on_sample(now, step(i));
            }
            if let Some(kind) = w.check(now) {
                return Some((i * 30, kind));
            }
        }
        None
    }

    #[test]
    fn a_cpu_busy_tool_never_stalls() {
        // 0.2 CPU-s every 30 s: 0.8 s per 120 s window.
        assert_eq!(busy_tool_turn(|i| sample(i * 200, 0)), None);
    }

    #[test]
    fn a_download_at_near_zero_cpu_never_stalls() {
        assert_eq!(busy_tool_turn(|i| sample(0, i * 20_000)), None);
    }

    #[test]
    fn an_idle_tool_stalls_at_900s() {
        // A little CPU, under 0.5 s per 120 s.
        assert_eq!(
            busy_tool_turn(|i| sample(i * 50, i * 1000)),
            Some((900, StallKind::Tool))
        );
    }

    #[test]
    fn growth_spread_past_the_window_is_not_progress() {
        // 0.1 CPU-s per 30 s: 0.4 s per 120 s window, 0.5 s only over 150 s.
        assert_eq!(
            busy_tool_turn(|i| sample(i * 100, 0)),
            Some((900, StallKind::Tool))
        );
    }

    #[test]
    fn unreadable_tree_counts_as_no_progress() {
        assert_eq!(busy_tool_turn(|_| None), Some((900, StallKind::Tool)));
    }

    #[test]
    fn growth_older_than_the_window_is_not_progress() {
        let t0 = Instant::now();
        let mut w = StallWatch::new(cfg(), t0);
        w.on_update(&tool("tool_call", "x", None));
        assert!(!w.on_sample(t0, sample(0, 0)));
        assert!(
            w.on_sample(at(t0, 30), sample(1000, 0)),
            "a burst is progress"
        );
        // Flat afterwards: never progress again, however long the history.
        for i in 2..10 {
            assert!(!w.on_sample(at(t0, i * 30), sample(1000, 0)), "sample {i}");
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn sample_tree_reads_this_process() {
        let me = std::process::id();
        let s = sample_tree(me).expect("own tree readable");
        // Burn a little CPU and check the sum moves.
        let t = std::time::Instant::now();
        let mut x = 0u64;
        while t.elapsed() < Duration::from_millis(300) {
            x = x.wrapping_add(1);
        }
        std::hint::black_box(x);
        let s2 = sample_tree(me).expect("own tree readable");
        assert!(s2.cpu > s.cpu, "{s:?} → {s2:?}");
        assert!(sample_tree(u32::MAX).is_none());
    }
}
