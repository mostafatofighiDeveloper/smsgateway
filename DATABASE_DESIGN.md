# V5 logical database model

SQL Server owns identity, business rules and ledger. A confirmed journal owns operational events ahead of the SQL watermark. Inbound raw data belongs to the durable queue until SQL commit or verified transfer. Redis indexes are rebuildable. Appendix A is the candidate catalog for secondary relations. Legacy contracts are compatibility inputs.

## Core relations and dependencies

Each row lists the intended candidate key(s). A key determines all remaining attributes unless noted. Proposed identifiers are BIGINT for business entities and GUID for stable operations and events. Times are UTC. Amounts use exact minor units with currency-specific range and scale checked before posting.

| Relation | Candidate keys and references | Constraints |
|---|---|---|
| Tenant, Customer, Company | TenantId; CustomerId or (TenantId, Code); CompanyId or (TenantId, Code) | Customer can have no company. A scoped FK enforces same tenant when assigned. |
| Membership, RolePermission, MembershipRole | (TenantId, UserId); (RoleId, PermissionId); (MembershipId, RoleId) respectively | RolePermission is canonical. Global assignments have their own relation. |
| SenderAssignment | (CustomerId, SenderId, ValidFrom) | Explicit interval overlap rule per sender policy. |
| ProviderProfileVersion, ProviderAccount | (ProfileId, Version); AccountId or (ProviderId, Code) | Account/profile provider agreement enforced by scoped FK. Endpoints and credential references have separate lifecycle. |
| PolicyVersion, TariffRate, TariffAssignment | (PolicyId, Version); (TariffVersionId, MatchScope); (AccountOrCustomerId, ValidFrom) | Separate customer/provider assignments; enforce null-aware match uniqueness and nonoverlap. |
| Submission, IdempotencyClaim | SubmissionId; (CustomerId, ClientScope, Key) | Scope from authentication. Claim references submission under same customer. Hash is immutable. |
| Message, Part, PriceQuote | MessageId; PartId or (MessageId, Ordinal); PartId | One message per recipient. Immutable encoded parts and agreed quote. Quote records tariff and settlement versions. |
| AdmissionTransition, Outbox | (SubmissionId, Version); EventId | Immutable transitions. Confirmation records stream incarnation and position. Outbox publication marker is a projection. |
| Attempt, AttemptResult | AttemptId or (PartId, AttemptNo); AttemptId and unique ResultEventId | Intent includes provider account/profile and epoch. One initial result per attempt. Evidence-based resolutions are separately versioned events. |
| Correlation | CorrelationId or (AttemptId, Namespace, ExternalId, ValidFrom) | Provider-account lookup scope derived from attempt or enforced by composite FK. Serialize overlapping interval checks for the same external identity. |
| RawReceipt, CanonicalEvent, ReceiptEvent | ReceiptId; EventId; (ReceiptId, EventId) | Preserve raw payload, profile and observed namespace. Semantic uniqueness only with proven provider key. |
| Inbox, Checkpoint | (Consumer, EventId); (Consumer, StreamIncarnation, Partition) | Inbox and SQL effect commit together. Checkpoint advances only over contiguous committed offsets. |
| Account, LedgerTransaction, Entry | AccountId; OperationId; (OperationId, LineNo) | Journal posts balanced same-currency lines atomically. Reversal references prior posting. |
| Reservation, Allocation, ReservationEffect | ReservationId and unique OperationId; (ReservationId, PartId); EffectId and unique business effect key | Positive amounts. Serialize capture/release against allocation and available credit. |
| Ownership, EscrowGrant, Consumption | (Scope, Partition); GrantId and unique OperationId; (GrantId, Sequence) and unique AdmissionId | Epoch monotonic. Offline authority requires confirmed fencing and complete dedup history. |
| CallbackDelivery, CallbackAttempt | (SubscriptionId, SourceEventId); (DeliveryId, AttemptNo) | Stable callback identity survives ambiguous requests. |

## Normalization and physical gates

Separate customer, company and tenant facts so customer-code changes cannot rewrite company identity. Scoped FK discriminator copies are deliberate constraint support. Separate independent provider capabilities (sender and operator) into distinct relations, preserving their independent multivalued dependencies. Represent correlated eligibility as explicit rules. Splitting independent relations is lossless on their owner key and keeps local dependencies enforceable. No additional join dependency is assumed. Balances, part status, receipt retry state and reporting aggregates are projections with documented source events. Cleanup and retention must honor replay, late correlation and legal hold. Prove FD/MVD/JD for the remaining Appendix A mappings before migration. Benchmark indexes, clustering and partitioning before fixing physical choices. Preserve global event uniqueness even if partition alignment requires a separate identity registry.
