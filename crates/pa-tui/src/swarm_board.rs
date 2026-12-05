//! Session-scoped board built from Prime's live roster and coordinator transcript.
use crate::chat::ChatEntry;
use crate::info_commands::{ClientLine, ClientSpan};
use crate::subagents::{descendant_entries_with_depth, entry_status, SessionIdentity};
use crate::theme::ThemeColor;
use serde_json::Value;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Worker {
    name: String,
    model: String,
    status: String,
}

pub(crate) fn workers(roster: &[Value], parent: &SessionIdentity) -> Vec<Worker> {
    descendant_entries_with_depth(roster, parent)
        .into_iter()
        .filter(|(entry, depth)| {
            *depth == 1 && entry["summary"]["decisionChild"].as_bool() != Some(true)
        })
        .map(|(entry, _)| {
            let summary = &entry["summary"];
            Worker {
                name: summary["sessionName"]
                    .as_str()
                    .or(summary["rlmChildId"].as_str())
                    .unwrap_or("worker")
                    .to_owned(),
                model: crate::agents_view_forest::session_model(summary),
                status: format!("{:?}", entry_status(entry)).to_lowercase(),
            }
        })
        .collect()
}

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};

#[derive(Debug, Clone)]
pub(crate) struct Event {
    sender: String,
    body: String,
    state: &'static str,
}

fn journal_event(row: &Value) -> Option<(u64, Event)> {
    if row["kind"] != "message" {
        return None;
    }
    let state = match row["class"].as_str()? {
        "agent-message" if row["meta"]["relationship"] == "child" => "reply received",
        "child-exited" => "stopped",
        "child-failed" => "failed",
        _ => return None,
    };
    let id = row["id"].as_str()?.strip_prefix("inbox-")?.parse().ok()?;
    Some((
        id,
        Event {
            sender: row["sender"].as_str()?.to_owned(),
            body: row["text"].as_str()?.to_owned(),
            state,
        },
    ))
}

#[derive(Default, Debug)]
pub(crate) struct Inbox {
    path: Option<PathBuf>,
    offset: u64,
    last_checked: Option<std::time::Instant>,
    modified: Option<std::time::SystemTime>,
    events: BTreeMap<u64, Event>,
}

impl Inbox {
    pub(crate) fn bind(&mut self, log: Option<&str>, id: &str) {
        let path = log
            .and_then(|s| Path::new(s).parent()?.parent())
            .filter(|_| {
                !id.is_empty()
                    && id
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
            })
            .map(|root| root.join("session-artifacts").join(id).join("inbox.jsonl"));
        if self.path != path {
            *self = Self {
                path,
                ..Self::default()
            };
        }
    }

    pub(crate) fn refresh(&mut self) {
        let Some(path) = self.path.as_ref() else {
            return;
        };
        if self
            .last_checked
            .is_some_and(|t| t.elapsed() < std::time::Duration::from_millis(200))
        {
            return;
        }
        self.last_checked = Some(std::time::Instant::now());
        let Ok(meta) = path.metadata() else { return };
        let modified = meta.modified().ok();
        if self.offset == meta.len() && self.modified == modified {
            return;
        }
        // Compaction can replace the journal. Re-read changed snapshots and merge by durable ID.
        let Ok(file) = File::open(path) else { return };
        let mut reader = BufReader::new(file);
        let mut buf = String::new();
        let mut end = 0;
        loop {
            buf.clear();
            let Ok(n) = reader.read_line(&mut buf) else {
                return;
            };
            if n == 0 || !buf.ends_with('\n') {
                break;
            }
            end += n as u64;
            if let Some((id, event)) = serde_json::from_str::<Value>(&buf)
                .ok()
                .and_then(|row| journal_event(&row))
            {
                self.events.insert(id, event);
            }
        }
        self.offset = end;
        self.modified = modified;
    }
}

fn line(text: impl Into<String>, color: ThemeColor) -> ClientLine {
    vec![ClientSpan {
        text: text.into(),
        color: Some(color),
    }]
}

fn worker_state<'a>(worker: &'a Worker, chat: &[ChatEntry], inbox: &Inbox) -> &'a str {
    if worker.status == "running" {
        return "running";
    }
    if let Some(event) = inbox
        .events
        .values()
        .rev()
        .find(|e| e.sender == worker.name)
    {
        return event.state;
    }
    for entry in chat.iter().rev() {
        if let ChatEntry::AgentMessage(row) = entry {
            if row.counterpart != worker.name
                || row.direction != crate::custom_message::AgentMessageDirection::Received
            {
                continue;
            }
            if row.message.starts_with("[child-failed child:") {
                return "failed";
            }
            if row.message.starts_with("[child-exited:") {
                return "stopped";
            }
            return "reply received";
        }
    }
    &worker.status
}

pub(crate) fn rows(workers: &[Worker], chat: &[ChatEntry], inbox: &Inbox) -> Vec<ClientLine> {
    let messages: Vec<_> = chat
        .iter()
        .rev()
        .filter_map(|entry| match entry {
            ChatEntry::AgentMessage(row) => Some(row),
            _ => None,
        })
        .collect();
    let mut result = vec![line(
        format!("Workers · {}", workers.len()),
        ThemeColor::Accent,
    )];
    if workers.is_empty() {
        result.push(line("No workers in this session.", ThemeColor::Dim));
    }
    for worker in workers {
        let status = worker_state(worker, chat, inbox);
        let failed = status == "failed";
        result.push(line(
            format!("{}   {}   {status}", worker.name, worker.model),
            if failed {
                ThemeColor::Error
            } else {
                ThemeColor::Text
            },
        ));
    }
    result.push(line("Activity · newest first", ThemeColor::Accent));
    if messages.is_empty() && inbox.events.is_empty() {
        result.push(line(
            "No worker messages in the loaded transcript.",
            ThemeColor::Dim,
        ));
    }
    for event in inbox.events.values().rev() {
        result.push(line(
            format!("{} · {}", event.sender, event.state),
            if event.state == "failed" {
                ThemeColor::Error
            } else {
                ThemeColor::Muted
            },
        ));
        for text in event.body.lines() {
            result.push(line(text, ThemeColor::Text));
        }
    }
    for row in messages {
        if inbox
            .events
            .values()
            .any(|e| e.sender == row.counterpart && e.body == row.message)
        {
            continue;
        }

        result.push(line(
            format!("{} · {:?}", row.counterpart, row.direction),
            ThemeColor::Muted,
        ));
        for text in row.message.lines() {
            result.push(line(text, ThemeColor::Text));
        }
    }
    result
}

pub(crate) fn status_line(
    workers: &[Worker],
    chat: &[ChatEntry],
    inbox: &Inbox,
) -> Option<(String, ThemeColor)> {
    if workers.is_empty() {
        return None;
    }
    if let Some(worker) = workers
        .iter()
        .find(|w| worker_state(w, chat, inbox) == "failed")
    {
        return Some((format!("  Failed · {}", worker.name), ThemeColor::Error));
    }
    let worker = workers
        .iter()
        .find(|worker| worker.status == "running")
        .unwrap_or(&workers[0]);
    Some((
        format!(
            "  {} · {} · {}",
            worker.name,
            worker.model,
            worker_state(worker, chat, inbox)
        ),
        ThemeColor::Muted,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::custom_message::{AgentMessageDirection, AgentMessageRow};
    use serde_json::json;

    #[test]
    fn late_reply_replaces_stop_and_retains_history() {
        let mut inbox = Inbox::default();
        let worker = Worker {
            name: "review".into(),
            model: "test".into(),
            status: "idle".into(),
        };
        for (id, class, expected) in [
            (1, "child-exited", "stopped"),
            (2, "child-failed", "failed"),
            (3, "agent-message", "reply received"),
        ] {
            let raw = json!({"kind":"message","id":format!("inbox-{id}"),"class":class,"sender":"review","text":"body","meta":{"relationship":"child"}});
            let (key, event) = journal_event(&raw).unwrap();
            inbox.events.insert(key, event);
            assert_eq!(worker_state(&worker, &[], &inbox), expected);
        }
        assert_eq!(inbox.events.len(), 3);
        assert_ne!(
            status_line(&[worker], &[], &inbox).unwrap().1,
            ThemeColor::Error
        );
    }

    #[test]
    fn board_scopes_workers_and_surfaces_failure_and_message() {
        let roster = ["root", "other"].map(|parent| {
            json!({"summary":{
            "parentActiveSessionId":parent,"activeSessionId":"child","runtimeKind":"subagent",
            "model":{"id":"review-model"},"sessionName":"auditor"},"status":"idle"})
        });
        let root = SessionIdentity::new(Some("root".into()), None, None);
        let workers = workers(&roster, &root);
        assert_eq!(workers.len(), 1);
        let chat = [ChatEntry::AgentMessage(Box::new(AgentMessageRow {
            direction: AgentMessageDirection::Received,
            counterpart: "auditor".into(),
            message: "[child-failed child:auditor]\n\nProvider unavailable".into(),
        }))];
        let text = rows(&workers, &chat, &Inbox::default())
            .into_iter()
            .flatten()
            .map(|s| s.text)
            .collect::<Vec<_>>();
        assert!(text.iter().any(|s| s == "auditor   review-model   failed"));
        assert!(text.iter().any(|s| s == "Provider unavailable"));
        assert_eq!(
            status_line(&workers, &chat, &Inbox::default()).unwrap().1,
            ThemeColor::Error
        );
    }
}
