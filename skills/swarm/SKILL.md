---
name: swarm
description: Coordinate a requested Prime swarm of direct child agents, with user-selected models per worker and independent verification when needed.
---

Treat the current Prime session as coordinator. Split the requested outcome by independent ownership. Give each child its task, scope, relevant context, and acceptance check. The root integrates and accepts the results.

## Choose models before starting

For a models-only request, use the kernel's `await rlm.find_models(query, limit=20)` and display returned selectors. For a general listing use an empty query; if the response hits 20, label it a partial list and offer narrower searches. Do not start workers. Accept one model for the group, per-role assignments, or a mix. Resolve each named choice against the live lookup; pass the returned exact provider/model selector. If a choice is ambiguous or unavailable, show the relevant alternatives and ask before starting. If the user leaves roles unspecified, propose the roles and ask which models to use; an explicit “inherit” or “you choose” permits proceeding. For “inherit”, omit the model argument. Honor explicit thinking levels too.

## Launch and follow through

Use the native Prime kernel. For example, after resolving a reviewer model and preparing its brief:

```python
reviewer = await rlm.spawn(reviewer_brief, name="reviewer", model=reviewer_selector)
print(reviewer.name, reviewer.model, reviewer.rlm_child_id)
```

Admission returns immediately. Admit each independent role without waiting for earlier roles to finish. Keep the handles and compare each returned model with its requested selector. Report the actual assignments and surface any mismatch before relying on that worker’s output. If an admission fails, preserve admitted children, identify the unresolved role, and reconcile with `await rlm.list_subagents()` before retrying. Never silently replace a chosen model.

Use native child completion events. Workers may exchange evidence directly with the bundled agent-message skill. A verifier can start after the implementation it must inspect becomes available. The root collects results and verification into one answer and honors stop requests. Follow the current project instructions.

In the Prime terminal, Alt+S or `/swarm board` opens the native session board. Esc returns to the chat. The board follows direct workers and messages visible to the coordinator.
