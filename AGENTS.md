# NextGen implementation rules (template — merge into repository AGENTS.md, do not overwrite existing instructions blindly)
- Read MASTER_PROMPT.md completely; V5 rules override its historical Appendix A where inconsistent. Read PROJECT_CONTEXT.md and IMPLEMENTATION_STATUS.md before changes.
- Start Phase 00: real repository audit, preserve legacy and user changes, no production mutations. Never send real SMS in tests.
- .NET 10/C#14, strict Clean Architecture modular monolith, SQL Server, MVC/Razor/Bootstrap admin API-only. No artificial table count; justify normal forms, constraints and performance.
- Safety invariants: durable admission before dispatch; DLR store-before-provider-ACK, broker ACK after durable effects; no blind retry on ambiguous provider send; no double charge, no stale balance, no unfenced failover; no cross-tenant access.
- Redis is reconstructable. Use confirmed operational journal and explicit ownership. Quorum-first DLR/MO POC, no silent TTL/overflow/delivery-limit loss. Escrow admission and local disk ACK off by default until proven and approved.
- Bounded async concurrency, batch SQL, no per-part synchronous DB lookup in dispatch; protect DLR resources. Do not add services/patterns without need.
- Run build/tests for every increment, record exact commands/results and known limitations; keep context/ADR/implementation status current. No fabricated success or metrics. Never disable tests or safety checks to meet deadline. Eight-week pilot target, production gated by evidence.
- Do not overwrite existing AGENTS.md or destroy files; merge this template with repository rules and report conflicts. Do not expose secrets.

- Write detailed commit titles and bodies in Persian. Push after every commit and report failures.
- GitHub origin is the shared source for home and work. Keep progress reports concise.
