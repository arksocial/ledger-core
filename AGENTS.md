# Agent Instructions

## Conversation and change records

- Record every user request and final response in `/agent-conv`.
- Record every code, configuration, documentation, and infrastructure change in `/agent-conv`.
- Use one Markdown file per task, named `<UTC timestamp>-<short-slug>.md`.
- Each record must include the request, files changed, summary of changes, verification commands and results, and the full final response (including detailed findings, file/line references, and prioritized suggestions when applicable—not just a brief one-line summary).
- Never record secrets, tokens, passwords, `.env` values, or private keys.
