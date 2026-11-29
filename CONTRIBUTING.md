# Contributing to Loom

**English** | [简体中文](CONTRIBUTING.zh-CN.md)

Thank you for helping build Loom.

## Workflow

1. Open or locate an issue before substantial work.
2. Discuss architectural changes in an ADR before implementing them broadly.
3. Create a focused branch and pull request.
4. Link the related issue and describe test evidence.
5. Keep generated artifacts, credentials, world data, and deployment secrets out of pull requests.

## Issues and milestones

An issue should contain a clear problem, scope, non-goals, and acceptance criteria. Large issues should be split with sub-issues. A milestone is complete only when its acceptance tests pass—not when its code merely exists.

## Architecture decisions

Significant changes to ownership, consistency, transport, recovery, deployment roles, licensing, or public protocols require an ADR in `docs/adr/`. Supersede old decisions instead of rewriting their history.

## Code and tests

- Match the surrounding module's style.
- Keep version-independent logic out of NMS patches where practical.
- Test normal operation, stale messages, retries, timeouts, and failure recovery.
- Fault-tolerance claims require fault-injection evidence.
- Plugin compatibility claims require behavioral tests, not only startup checks.
- Benchmarks must state hardware, Minecraft version, workload, and measurement conditions.

## Licensing

By contributing, you agree that your contributions are licensed under the repository's GPL-3.0 license. Do not submit code you are not entitled to license. Preserve third-party copyright and license notices.

## Security

Do not use public issues to disclose credentials, private infrastructure details, or unmitigated vulnerabilities. Never paste real tokens, passwords, private keys, player data, or production logs into an issue or pull request.
