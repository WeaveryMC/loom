# ADR 0007: License Loom under GPL-3.0

**English** | [简体中文](0007-gpl-v3-license.zh-CN.md)

- Status: Accepted
- Date: 2026-11-29

## Context

Loom is based partly on GPLv3 ShreddedPaper. The project requires distributed modified versions to remain open as a whole while balancing adoption, license consistency, and contributor clarity. Apache-2.0, MPL-2.0, GPL-3.0, and AGPL-3.0 were considered.

## Decision

Use GPL-3.0 for the main Loom repository and retain GPLv3 for the ShreddedPaper fork. Preserve all upstream and third-party copyright and license notices. MIT components retain their original permissions.

Loom does not add AGPL's network-use source obligation. A party that only operates a modified server without distributing it may keep those modifications private, subject to the actual license boundaries of the involved works.

## Consequences

Distributed derivative versions must provide corresponding source and GPL rights. License boundaries are simpler and consistent with the server ecosystem. This choice does not automatically determine the license of unrelated plugins or independent programs communicating over a network.

## Alternatives

- Apache-2.0: rejected because distributed modifications could be closed.
- MPL-2.0: rejected because only the covered files would need to remain open.
- AGPL-3.0: not selected because adoption and mixed-license network obligations outweighed its additional reciprocity for the initial project.

## Verification

Check source distributions, notices, and third-party license inventories in CI and release review. Do not claim that the main repository license changes upstream ShreddedPaper obligations.
