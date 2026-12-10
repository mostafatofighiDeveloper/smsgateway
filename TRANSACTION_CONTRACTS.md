# V5 transaction contracts

References use IDs from DATABASE_DESIGN.md and the master prompt. Verify tenant scope and authority before mutation. For SQL effects use fully durable transactions, unique effect keys and guarded state transitions. Finance locks accounts and allocations in stable key order. Unknown SQL commit is resolved by durable lookup with the same operation key. Record scope, operation/event ID, epoch, outcome and latency; alert on unresolved results, lag and reconciliation drift. Audit evidence and policy versions without logging payloads or credentials.

| Contract and precondition | Read/write and durability boundary | Replay, failure and acceptance case |
|---|---|---|
| TX01 Admission, valid authorized payload, credit and customer publication route | Lock the idempotency claim, registered route, shared stream budget and account. Require one available attempt per pending event, one for the candidate and the configured replay allowance. Atomically write request, parts, quote, reserve, Outbox and assignment. | Same key/hash returns the original request and assignment when a route is paused, has changed or reaches its capacity threshold. A different hash conflicts. A new admission with an unavailable route or insufficient drain headroom rolls back and returns 503. |
| TX02 Publication, committed outbox | Publish stable event to scoped stream; verify confirm/route, persist confirmation | Retry same ID after ambiguous confirmation; no dispatch or 202 before proof. Test lost confirm. |
| TX03 Ready, confirmed unexpired part | Derive Redis index from journal; update scheduling state with version guard | Rebuild after eviction; index never authorizes fresh send on replay. |
| TX04 Claim, eligible part and current owner | Compare-and-set scope epoch and part version; persist claim | Race cancellation/expiry; stale epoch rejected. |
| TX05 Intent, valid claim and reservation | Write durable attempt before provider call and validate external authority | Crash after intent is ambiguous; quarantine and disallow blind resend. |
| TX06 Result, corresponding attempt | Persist immutable result and correlation under attempt key | Identical replay no-op, conflicting payload quarantined; preserve exact provider identifier. |
| TX07 Receipt, authenticated provider | Durable routed quorum confirm or durable SQL inbox commit before provider ACK | Reuse ReceiptId across fallback after unknown confirm. Test failed route and withheld ACK. |
| TX08 Processing, durable raw receipt | Commit raw/link/status/financial intent/inbox before broker ACK | Crash after commit replays without duplicate effects. Early receipts stay pending; conflicts quarantined. |
| TX09 Settlement, matching policy event | Lock allocation/account; atomically capture and post balanced ledger | Same effect key no second charge. Verify duplicate delivery and reordered events. |
| TX10 Release, proven unsent/cancelled | Lock allocation and decrease reserved balance within remaining held amount | Unknown submit retains hold. Race capture and cancel. |
| TX11 Refund, authorized policy and captured amount | Lock original allocation and posting; write compensating ledger within remaining refundable amount | Same effect key no second refund. Test simultaneous requests and over-refund. |
| TX12 Cancel, authorized request | Guard part claim/version; persist cancellation and release intent | Already accepted stays accepted. Test race with intent. |
| TX13 Provider failover, definitive nonacceptance | Persist route decision and revalidate ownership and remaining policy/quota | Ambiguous attempts quarantined. Test timeout and rejected alternate. |
| TX14 Storage failover, complete scoped history | Freeze scope, prove external fencing, reconcile watermarks and persist new epoch | Resume only after verification. Test partition with old owner alive. |
| TX15 Escrow allocation, enabled and funded | Lock account; reserve exclusive grant under owner and epoch | Expiry alone cannot reclaim. Test overlapping grants. |
| TX16 Escrow use, valid exclusive grant | Serialize spend and append admission with one confirmed durable event | Unknown append freezes grant. Test restart at confirm boundary. |
| TX17 Replay, verified source range and incarnation | Apply scoped inbox/effects atomically and advance contiguous checkpoint | Gap halts checkpoint. Test replay after restore. |
| TX18 Reconcile, scoped snapshot and watermark | Compare journal, SQL and provider facts; persist findings and guarded corrections | Ambiguous outcomes require review. Test repeated run without duplicate repair. |
| TX19 Callback, committed outbox and eligible subscription | Persist named attempt and response; enforce target policy, bounded backoff and durable DLQ | Retry same callback ID after unknown HTTP result. Test recipient outage. |
| TX20 Archive, closed verified range | Copy and validate manifest, references and late lookup before deletion eligibility | Retry by manifest ID. Test partial copy and late DLR lookup. |

Settlement timing and refund triggers are policy versions. V5 provisional capture is provider acceptance, with releases for proven unsent and refunds only under explicit policy. Compatibility requires separate evidence from the legacy system. Emergency escrow and disk ACK remain disabled pending proof. These acceptance cases define implementation checks for later increments.
