# Agent Instructions

This repository is a Go library for high-performance reusable buffer pooling. Repository-facing content must be written in English.

## Project Rules

- Follow the existing Go style and keep changes small, focused, and reviewable.
- Preserve public API stability unless the user explicitly asks for an API change.
- Treat ownership semantics, lifecycle correctness, size-aware reuse, bounded retention, concurrency safety, and allocation behavior as core design constraints.
- Prefer table-driven tests for Go behavior and add benchmark coverage when performance-sensitive behavior changes.
- Run relevant tests or explain why they were not run.
- Do not push, tag, create releases, rewrite Git history, or run destructive commands without an explicit user request.
- Do not add dependencies unless explicitly justified and approved.
- If a commit is explicitly requested, use Conventional Commits.

## Agent Tooling

- `.claude/` is vendor/source input from the downloaded Claude Code Templates configuration. Do not treat it as Codex runtime configuration.
- `.codex/agents/` contains Codex custom agents migrated from the selected `.claude/agents/*.md` files.
- `.agents/skills/` contains portable Codex skills migrated from the selected `.claude/skills/*` directories.
- `.codex/rules/default.rules` contains repository command-safety guidance for Codex sessions.
