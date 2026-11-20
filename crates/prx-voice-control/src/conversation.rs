//! Per-session conversation history for the realtime voice path.
//!
//! The history lives next to the other per-session / per-connection stream state, so it
//! survives across the turns of one session and is dropped with it. It holds completed
//! (or interrupted) exchanges only and is bounded both by exchange count and by an
//! approximate size budget in characters; the oldest exchanges are dropped first.

use std::collections::VecDeque;

/// Maximum number of exchanges kept per session.
pub const MAX_EXCHANGES: usize = 12;

/// Approximate size budget for the stored text, in characters (user plus assistant text).
/// Chosen so that history, system prompt and the new message stay well inside an 8k-token
/// context even for Chinese text (roughly 1 to 1.5 tokens per character).
pub const MAX_HISTORY_CHARS: usize = 4000;

/// Appended to an assistant message whose reply was cut short by an interrupt.
pub const INTERRUPTED_MARKER: &str = " [interrupted by the user]";

/// One chat message in OpenAI format.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChatMessage {
    pub role: &'static str,
    pub content: String,
}

impl ChatMessage {
    pub fn system(content: impl Into<String>) -> Self {
        Self { role: "system", content: content.into() }
    }
    pub fn user(content: impl Into<String>) -> Self {
        Self { role: "user", content: content.into() }
    }
    pub fn assistant(content: impl Into<String>) -> Self {
        Self { role: "assistant", content: content.into() }
    }
}

/// How a turn ended, as far as history is concerned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TurnOutcome {
    /// The reply was produced completely.
    Completed,
    /// The turn was cut short by an interrupt (or a new user message).
    Interrupted,
    /// The LLM request failed; nothing is recorded.
    Failed,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Exchange {
    user: String,
    /// `None` when nothing was produced for this user message.
    assistant: Option<String>,
    interrupted: bool,
}

impl Exchange {
    fn chars(&self) -> usize {
        self.user.chars().count() + self.assistant.as_ref().map_or(0, |a| a.chars().count())
    }
}

/// Bounded list of exchanges of one session.
#[derive(Debug, Clone, Default)]
pub struct ConversationHistory {
    exchanges: VecDeque<Exchange>,
}

impl ConversationHistory {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn len(&self) -> usize {
        self.exchanges.len()
    }

    pub fn is_empty(&self) -> bool {
        self.exchanges.is_empty()
    }

    /// Record a finished turn according to its outcome. `reply` is the text produced so
    /// far (the complete reply for `Completed`, the partial one for `Interrupted`).
    pub fn record(&mut self, outcome: TurnOutcome, user_text: &str, reply: &str) {
        match outcome {
            TurnOutcome::Failed => {}
            TurnOutcome::Completed => self.push(user_text, reply, false),
            TurnOutcome::Interrupted => self.push(user_text, reply, true),
        }
    }

    fn push(&mut self, user_text: &str, reply: &str, interrupted: bool) {
        let assistant = (!reply.trim().is_empty()).then(|| reply.to_string());
        self.exchanges.push_back(Exchange {
            user: user_text.to_string(),
            interrupted: interrupted && assistant.is_some(),
            assistant,
        });
        self.trim();
    }

    fn trim(&mut self) {
        while self.exchanges.len() > MAX_EXCHANGES {
            self.exchanges.pop_front();
        }
        let mut total: usize = self.exchanges.iter().map(Exchange::chars).sum();
        while total > MAX_HISTORY_CHARS {
            match self.exchanges.pop_front() {
                Some(e) => total -= e.chars(),
                None => break,
            }
        }
    }

    /// History as `user` / `assistant` messages, oldest first.
    pub fn messages(&self) -> Vec<ChatMessage> {
        let mut out = Vec::with_capacity(self.exchanges.len() * 2);
        for e in &self.exchanges {
            out.push(ChatMessage::user(e.user.clone()));
            if let Some(a) = &e.assistant {
                if e.interrupted {
                    out.push(ChatMessage::assistant(format!("{a}{INTERRUPTED_MARKER}")));
                } else {
                    out.push(ChatMessage::assistant(a.clone()));
                }
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_history_has_no_messages() {
        assert!(ConversationHistory::new().messages().is_empty());
    }

    #[test]
    fn completed_exchanges_come_out_in_order() {
        let mut h = ConversationHistory::new();
        h.record(TurnOutcome::Completed, "q1", "a1");
        h.record(TurnOutcome::Completed, "q2", "a2");
        let m = h.messages();
        let got: Vec<(&str, &str)> = m.iter().map(|m| (m.role, m.content.as_str())).collect();
        assert_eq!(
            got,
            vec![("user", "q1"), ("assistant", "a1"), ("user", "q2"), ("assistant", "a2")]
        );
    }

    #[test]
    fn count_bound_drops_oldest() {
        let mut h = ConversationHistory::new();
        for i in 0..(MAX_EXCHANGES + 3) {
            h.record(TurnOutcome::Completed, &format!("q{i}"), &format!("a{i}"));
        }
        assert_eq!(h.len(), MAX_EXCHANGES);
        let m = h.messages();
        assert_eq!(m[0].content, "q3");
        assert_eq!(m.last().unwrap().content, format!("a{}", MAX_EXCHANGES + 2));
    }

    #[test]
    fn size_bound_drops_oldest() {
        let mut h = ConversationHistory::new();
        let big = "x".repeat(MAX_HISTORY_CHARS / 2);
        h.record(TurnOutcome::Completed, "old", &big);
        h.record(TurnOutcome::Completed, "mid", &big);
        h.record(TurnOutcome::Completed, "new", "short");
        let m = h.messages();
        assert!(m.iter().all(|m| m.content != "old"));
        assert_eq!(m.last().unwrap().content, "short");
        let total: usize = m.iter().map(|m| m.content.chars().count()).sum();
        assert!(total <= MAX_HISTORY_CHARS);
    }

    #[test]
    fn interrupted_turn_stores_partial_reply_with_marker() {
        let mut h = ConversationHistory::new();
        h.record(TurnOutcome::Interrupted, "tell me a story", "Once upon");
        let m = h.messages();
        assert_eq!(m.len(), 2);
        assert_eq!(m[1].role, "assistant");
        assert_eq!(m[1].content, format!("Once upon{INTERRUPTED_MARKER}"));
    }

    #[test]
    fn interrupted_without_output_stores_only_user_message() {
        let mut h = ConversationHistory::new();
        h.record(TurnOutcome::Interrupted, "hello", "  ");
        let m = h.messages();
        assert_eq!(m, vec![ChatMessage::user("hello")]);
    }

    #[test]
    fn failed_turn_stores_nothing() {
        let mut h = ConversationHistory::new();
        h.record(TurnOutcome::Failed, "hello", "partial");
        assert!(h.is_empty());
    }
}
