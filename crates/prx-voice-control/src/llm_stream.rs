//! OpenAI-compatible chat completions helpers for the realtime voice path.
//!
//! Works with any server that implements `POST {base}/v1/chat/completions`
//! (llama.cpp `llama-server`, Ollama, vLLM, hosted endpoints). Only the pieces
//! the realtime path needs live here: the endpoint URL, the request body and a
//! incremental parser for the `text/event-stream` response.

use crate::conversation::{ChatMessage, ConversationHistory};

/// Build the chat completions endpoint from a configured base URL.
///
/// Trailing slashes and a trailing `/v1` on the base are tolerated so that both
/// `http://host:8080` and `http://host:8080/v1` work.
pub fn chat_completions_url(base: &str) -> String {
    let base = base.trim().trim_end_matches('/');
    let base = base.strip_suffix("/v1").unwrap_or(base);
    format!("{base}/v1/chat/completions")
}

/// System prompt of the assistant branch (one constant, kept in English).
pub const ASSISTANT_SYSTEM_PROMPT: &str = "You are a voice assistant in a spoken conversation. \
Always reply in Simplified Chinese, unless the user explicitly asks for another language. \
The user's messages come from speech recognition, so they may contain recognition errors, \
homophones or Traditional Chinese characters; interpret them by meaning and do not point out \
the mistakes. Your reply is read aloud by a text-to-speech engine, so use plain spoken \
sentences only: no markdown, no lists, no emoji and no special symbols. Keep replies short \
and conversational, within 2-3 sentences. Use the earlier conversation to understand \
follow-up questions. If an earlier reply of yours ends with \"[interrupted by the user]\", \
the user cut you off at that point.";

/// System prompt of the translate branch.
pub const TRANSLATE_SYSTEM_PROMPT: &str = "You are a translation assistant. The user speaks to you in Chinese; \
you must reply only in English. Do not use any Chinese. Keep replies \
concise and natural, 1-3 sentences.";

/// Messages for one turn. The assistant branch gets the session history between the
/// system prompt and the new user message; the translate branch never gets history, so it
/// keeps translating instead of continuing the conversation.
pub fn turn_messages(translate: bool, history: &ConversationHistory, user_text: &str) -> Vec<ChatMessage> {
    if translate {
        return vec![
            ChatMessage::system(TRANSLATE_SYSTEM_PROMPT),
            ChatMessage::user(format!(
                "Translate the following sentence into English and respond naturally: \"{user_text}\"\n(reply in English only)"
            )),
        ];
    }
    let mut messages = vec![ChatMessage::system(ASSISTANT_SYSTEM_PROMPT)];
    messages.extend(history.messages());
    messages.push(ChatMessage::user(user_text));
    merge_consecutive_roles(messages)
}

/// Merge neighbouring messages with the same role (joined by a newline). A history entry
/// without a reply is followed by the next user message, and some chat templates reject
/// two `user` messages in a row.
fn merge_consecutive_roles(messages: Vec<ChatMessage>) -> Vec<ChatMessage> {
    let mut out: Vec<ChatMessage> = Vec::with_capacity(messages.len());
    for m in messages {
        match out.last_mut() {
            Some(last) if last.role == m.role => {
                last.content.push('\n');
                last.content.push_str(&m.content);
            }
            _ => out.push(m),
        }
    }
    out
}

/// Streaming request body: system prompt plus one user message.
pub fn build_request_body(model: &str, system_prompt: &str, user_prompt: &str) -> serde_json::Value {
    build_request_body_with_messages(
        model,
        &[ChatMessage::system(system_prompt), ChatMessage::user(user_prompt)],
    )
}

/// Streaming request body for an explicit message list.
pub fn build_request_body_with_messages(model: &str, messages: &[ChatMessage]) -> serde_json::Value {
    let messages: Vec<serde_json::Value> = messages
        .iter()
        .map(|m| serde_json::json!({"role": m.role, "content": m.content}))
        .collect();
    serde_json::json!({
        "model": model,
        "messages": messages,
        "stream": true,
        "temperature": 0.7,
        "max_tokens": 256,
    })
}

/// Message sent to the client when the server answers with an error status.
pub fn http_error_message(status: reqwest::StatusCode) -> String {
    format!("LLM {status}")
}

/// Message sent to the client when the server cannot be reached.
pub fn unreachable_message(err: &impl std::fmt::Display) -> String {
    format!("LLM unreachable: {err}")
}

/// One meaningful event of the SSE stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SseEvent {
    /// A non-empty `choices[0].delta.content` fragment.
    Content(String),
    /// The `data: [DONE]` terminator.
    Done,
}

/// Incremental SSE parser. Feed raw network chunks in order; chunk boundaries
/// may fall anywhere, including inside a line, a JSON object or a multi-byte
/// UTF-8 character.
#[derive(Debug, Default)]
pub struct SseParser {
    buf: Vec<u8>,
}

impl SseParser {
    pub fn new() -> Self {
        Self::default()
    }

    /// Consume a chunk and return the events completed by it.
    pub fn push(&mut self, chunk: &[u8]) -> Vec<SseEvent> {
        self.buf.extend_from_slice(chunk);
        let mut events = Vec::new();
        while let Some(pos) = self.buf.iter().position(|&b| b == b'\n') {
            let line: Vec<u8> = self.buf.drain(..=pos).collect();
            if let Some(ev) = parse_line(&line) {
                events.push(ev);
            }
        }
        events
    }

    /// Flush a final line that was not terminated by a newline.
    pub fn finish(&mut self) -> Option<SseEvent> {
        let line = std::mem::take(&mut self.buf);
        parse_line(&line)
    }
}

fn parse_line(raw: &[u8]) -> Option<SseEvent> {
    let line = String::from_utf8_lossy(raw);
    let line = line.trim();
    let data = line.strip_prefix("data:")?.trim_start();
    if data == "[DONE]" {
        return Some(SseEvent::Done);
    }
    let value: serde_json::Value = serde_json::from_str(data).ok()?;
    let content = value
        .pointer("/choices/0/delta/content")?
        .as_str()
        .filter(|c| !c.is_empty())?;
    Some(SseEvent::Content(content.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::conversation::TurnOutcome;

    fn delta(text: &str) -> String {
        format!(
            "data: {}\n\n",
            serde_json::json!({"choices": [{"index": 0, "delta": {"content": text}}]})
        )
    }

    #[test]
    fn parses_content_and_done() {
        let mut p = SseParser::new();
        let input = format!("{}{}data: [DONE]\n\n", delta("Hel"), delta("lo"));
        assert_eq!(
            p.push(input.as_bytes()),
            vec![
                SseEvent::Content("Hel".into()),
                SseEvent::Content("lo".into()),
                SseEvent::Done
            ]
        );
    }

    #[test]
    fn deltas_split_across_chunks() {
        let mut p = SseParser::new();
        let a = delta("one");
        let b = delta("two");
        let mut out = p.push(a.as_bytes());
        out.extend(p.push(b.as_bytes()));
        assert_eq!(
            out,
            vec![SseEvent::Content("one".into()), SseEvent::Content("two".into())]
        );
    }

    #[test]
    fn line_split_in_the_middle_of_json() {
        let mut p = SseParser::new();
        let line = delta("split me");
        let (head, tail) = line.split_at(line.find("content").unwrap() + 3);
        assert!(p.push(head.as_bytes()).is_empty());
        assert_eq!(p.push(tail.as_bytes()), vec![SseEvent::Content("split me".into())]);
    }

    #[test]
    fn byte_by_byte_feed_yields_same_events() {
        let input = format!("{}{}data: [DONE]\n\n", delta("你好"), delta("世界"));
        let mut p = SseParser::new();
        let mut out = Vec::new();
        for b in input.as_bytes() {
            out.extend(p.push(std::slice::from_ref(b)));
        }
        assert_eq!(
            out,
            vec![
                SseEvent::Content("你好".into()),
                SseEvent::Content("世界".into()),
                SseEvent::Done
            ]
        );
    }

    #[test]
    fn empty_and_missing_delta_are_ignored() {
        let mut p = SseParser::new();
        let input = concat!(
            "data: {\"choices\":[{\"delta\":{\"content\":\"\"}}]}\n\n",
            "data: {\"choices\":[{\"delta\":{}}]}\n\n",
            "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n\n",
            "data: {\"choices\":[]}\n\n",
            "data: {\"choices\":[{\"delta\":{\"content\":null},\"finish_reason\":\"stop\"}]}\n\n",
        );
        assert!(p.push(input.as_bytes()).is_empty());
    }

    #[test]
    fn comments_blank_lines_and_garbage_are_ignored() {
        let mut p = SseParser::new();
        let input = format!(": keep-alive\n\nevent: message\ndata: not json\n\n{}", delta("ok"));
        assert_eq!(p.push(input.as_bytes()), vec![SseEvent::Content("ok".into())]);
    }

    #[test]
    fn crlf_and_no_space_after_colon() {
        let mut p = SseParser::new();
        let input = "data:{\"choices\":[{\"delta\":{\"content\":\"x\"}}]}\r\n\r\ndata: [DONE]\r\n\r\n";
        assert_eq!(
            p.push(input.as_bytes()),
            vec![SseEvent::Content("x".into()), SseEvent::Done]
        );
    }

    #[test]
    fn finish_flushes_unterminated_line() {
        let mut p = SseParser::new();
        assert!(p.push(b"data: [DONE]").is_empty());
        assert_eq!(p.finish(), Some(SseEvent::Done));
        assert_eq!(p.finish(), None);
    }

    #[test]
    fn http_error_message_matches_previous_style() {
        assert_eq!(
            http_error_message(reqwest::StatusCode::INTERNAL_SERVER_ERROR),
            "LLM 500 Internal Server Error"
        );
        assert_eq!(http_error_message(reqwest::StatusCode::NOT_FOUND), "LLM 404 Not Found");
        assert!(unreachable_message(&"connection refused").starts_with("LLM unreachable: "));
    }

    #[test]
    fn url_building() {
        for base in ["http://h:8080", "http://h:8080/", "http://h:8080/v1", "http://h:8080/v1/"] {
            assert_eq!(chat_completions_url(base), "http://h:8080/v1/chat/completions");
        }
    }

    #[test]
    fn request_body_shape() {
        let b = build_request_body("m", "sys", "hi");
        assert_eq!(b["stream"], true);
        assert_eq!(b["model"], "m");
        assert_eq!(b["messages"][0]["role"], "system");
        assert_eq!(b["messages"][1]["content"], "hi");
        assert_eq!(b["max_tokens"], 256);
        assert!(b.get("options").is_none());
    }

    fn roles(msgs: &[ChatMessage]) -> Vec<&str> {
        msgs.iter().map(|m| m.role).collect()
    }

    fn history_of(n: usize) -> ConversationHistory {
        let mut h = ConversationHistory::new();
        for i in 1..=n {
            h.record(TurnOutcome::Completed, &format!("q{i}"), &format!("a{i}"));
        }
        h
    }

    #[test]
    fn first_turn_is_system_plus_user() {
        let m = turn_messages(false, &ConversationHistory::new(), "hello");
        assert_eq!(roles(&m), vec!["system", "user"]);
        assert_eq!(m[1].content, "hello");
    }

    #[test]
    fn third_turn_contains_two_earlier_exchanges_in_order() {
        let m = turn_messages(false, &history_of(2), "q3");
        assert_eq!(roles(&m), vec!["system", "user", "assistant", "user", "assistant", "user"]);
        let contents: Vec<&str> = m[1..].iter().map(|m| m.content.as_str()).collect();
        assert_eq!(contents, vec!["q1", "a1", "q2", "a2", "q3"]);
    }

    #[test]
    fn assistant_request_contains_the_system_prompt() {
        let m = turn_messages(false, &ConversationHistory::new(), "hi");
        let b = build_request_body_with_messages("m", &m);
        assert_eq!(b["messages"][0]["role"], "system");
        assert_eq!(b["messages"][0]["content"], ASSISTANT_SYSTEM_PROMPT);
        for needle in ["Simplified Chinese", "speech recognition", "Traditional Chinese", "no markdown", "short"] {
            assert!(ASSISTANT_SYSTEM_PROMPT.contains(needle), "missing: {needle}");
        }
    }

    #[test]
    fn translate_branch_has_no_history() {
        let m = turn_messages(true, &history_of(3), "你好");
        assert_eq!(roles(&m), vec!["system", "user"]);
        assert_eq!(m[0].content, TRANSLATE_SYSTEM_PROMPT);
        assert!(m[1].content.contains("你好"));
    }

    #[test]
    fn user_only_history_entry_is_merged_with_next_user_message() {
        let mut h = ConversationHistory::new();
        h.record(TurnOutcome::Interrupted, "first", "");
        let m = turn_messages(false, &h, "second");
        assert_eq!(roles(&m), vec!["system", "user"]);
        assert_eq!(m[1].content, "first\nsecond");
    }

    #[test]
    fn interrupted_partial_reply_is_marked_in_the_request() {
        let mut h = ConversationHistory::new();
        h.record(TurnOutcome::Interrupted, "story", "Once upon");
        let m = turn_messages(false, &h, "stop");
        assert_eq!(roles(&m), vec!["system", "user", "assistant", "user"]);
        assert!(m[2].content.starts_with("Once upon"));
        assert!(m[2].content.contains("interrupted"));
    }

    #[test]
    fn request_body_with_messages_keeps_order() {
        let m = turn_messages(false, &history_of(1), "q2");
        let b = build_request_body_with_messages("m", &m);
        assert_eq!(b["messages"].as_array().unwrap().len(), 4);
        assert_eq!(b["messages"][3]["content"], "q2");
        assert_eq!(b["stream"], true);
    }
}
