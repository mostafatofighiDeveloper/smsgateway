# Phase 00 — repository audit

Baseline: 4b5aa75. Inspected 2026-12-10.

The repository contains only MASTER_PROMPT.md, AGENTS_TEMPLATE.md and README_FA.md. There are no solutions, application sources, migrations, stored procedures, provider adapters or tests. Legacy feature parity cannot be verified from these documents. No production service was accessed.

Installed SDKs: 7.0.100, 8.0.428, 10.0.103. Target SDK: 10.0.103; target framework net10.0.

## Evidence and gaps
- Architecture and candidate schema: MASTER_PROMPT.md; requirements only, not implemented behavior.
- Existing provider contracts, ACK timeouts, sender ownership, pricing and refunds: unavailable.
- SQL Server, RabbitMQ and Redis integration environments: not yet inspected.
- Existing throughput baseline: a document claim; not reproduced.

## Sequence
1. Establish six-project dependency skeleton and architecture checks.
2. Implement and test pure domain invariants before persistence or external sending.
3. Evaluate pinned dependencies and identity; model SQL transaction contracts.
4. Implement durable admission and receipt pipeline with simulators and fault tests.
5. Add provider integration only after contracts and durability gates are proven.

## Risk register
- Missing legacy code prevents verified parity and migration design.
- Provider ID reuse, ACK and retry semantics remain unknown; integration blocked pending evidence.
- Finance policy is provisional; no live settlement authorized.
- All capacity figures remain targets until measured.
