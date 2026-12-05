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

fn line(text: impl Into<String>, color: ThemeColor) -> ClientLine {
    vec![ClientSpan {
        text: text.into(),
        color: Some(color),
    }]
}

pub(crate) fn rows(workers: &[Worker], chat: &[ChatEntry]) -> Vec<ClientLine> {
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
        let latest_notice = messages.iter().find(|row| {
            row.counterpart == worker.name
                && (row.message.starts_with("[child-failed child:")
                    || row.message.starts_with("[child-exited:"))
        });
        let failed = worker.status != "running"
            && latest_notice.is_some_and(|row| row.message.starts_with("[child-failed child:"));
        let status = if failed { "failed" } else { &worker.status };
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
    if messages.is_empty() {
        result.push(line(
            "No worker messages in the loaded transcript.",
            ThemeColor::Dim,
        ));
    }
    for row in messages {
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

pub(crate) fn status_line(workers: &[Worker], chat: &[ChatEntry]) -> Option<(String, ThemeColor)> {
    if workers.is_empty() {
        return None;
    }
    for entry in chat.iter().rev() {
        let ChatEntry::AgentMessage(row) = entry else {
            continue;
        };
        if row.message.starts_with("[child-failed child:") {
            return Some((
                format!("  Last failure · {}", row.counterpart),
                ThemeColor::Error,
            ));
        }
    }
    let worker = workers
        .iter()
        .find(|worker| worker.status == "running")
        .unwrap_or(&workers[0]);
    Some((
        format!("  {} · {} · {}", worker.name, worker.model, worker.status),
        ThemeColor::Muted,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::custom_message::{AgentMessageDirection, AgentMessageRow};
    use serde_json::json;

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
        let text = rows(&workers, &chat)
            .into_iter()
            .flatten()
            .map(|s| s.text)
            .collect::<Vec<_>>();
        assert!(text.iter().any(|s| s == "auditor   review-model   failed"));
        assert!(text.iter().any(|s| s == "Provider unavailable"));
        assert_eq!(status_line(&workers, &chat).unwrap().1, ThemeColor::Error);
    }
}
