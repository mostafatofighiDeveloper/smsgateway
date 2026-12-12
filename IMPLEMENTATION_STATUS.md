# Implementation status

Baseline before this increment: previous repository revision; branch nextgen/bootstrap. Historical notes below retain their original scope; latest Test Lab status is recorded at the end.
Completed: six-project net10.0 skeleton; SDK 10.0.103 pinned; C#14, nullable and warnings-as-errors; central package management enabled (no external packages yet).
API liveness exists; readiness returns 503 until durable admission is configured. Admin now has an initial read-only Test Lab status page; it is not yet a functional test control center.
Verification: dotnet build SmsGateway.slnx --configuration Release — passed, 0 warnings, 0 errors.
Verification: ./scripts/Test-Architecture.ps1 — passed direct/transitive project dependency checks.
Pending at original baseline: domain invariants and unit tests, authentication, durable storage, actual admin, all messaging paths and integration/fault tests. See current progress at the end of this file.
No capacity or production-readiness claim. Legacy contracts unavailable.

## Send-attempt domain increment
Implemented pure transitions, stable result replay checks, provider ID preservation, and retry eligibility restricted to definitive nonacceptance. Ambiguous/accepted outcomes cannot be overwritten by later failures.
Checks: dotnet test SmsGateway.slnx -c Release — 8 passed; dotnet build SmsGateway.slnx -c Release --no-restore — zero warnings/errors; scripts/Test-Architecture.ps1 — passed.
Persistence, distributed dedup, ownership enforcement and evidence-reviewed resolution remain unimplemented. This in-memory domain object is not a durability guarantee. Test dependency versions come from installed SDK templates; production dependency/license review remains pending.

## Development database bootstrap
Executed database/001_CreateDevelopmentDatabase.sql on the user-supplied SQL instance using local ignored configuration. Result: SmsGatewayDB ONLINE. No tables, migrations or production data changed. Script creates the database only when absent. Full implementation tracking: IMPLEMENTATION_CHECKLIST.md.
Next: logical schema and scoped persistence contracts before creating business tables.
Verification after bootstrap: Release build passed with zero warnings/errors; 8 domain tests passed; architecture checks passed.

Static legacy review started. Evidence and compatibility criteria are recorded in LEGACY_AUDIT.md. Full financial, SQL and provider validation remains open.

Legacy finance and staging SQL findings recorded in LEGACY_AUDIT.md. Production and test services were not started. Documentation check: git diff --cached --check.

Legacy settlement/refund source review recorded. SQL-side settlement and refund triggers remain unverified. Documentation check: git diff --cached --check.

Read-only SQL catalog inspection completed. Settlement and refund timing remain unverified. See LEGACY_AUDIT.md.

V5 core logical model and TX01–TX20 are documented. Documentation validation: git diff --cached --check. Schema and runtime unchanged.

InitialTenantScope applied to development SmsGatewayDB. A second EF database update applied zero migrations. A rolled-back SQL probe passed valid inserts, duplicate customer code rejection, orphan rejection and migration history. Release build passed with zero warnings/errors, all 8 domain tests passed, and architecture verification passed. EF tooling 10.0.3 warned about runtime 10.0.15. Pkcs is pinned to 10.0.15 following restore audit. Remaining schemas and upgrade from legacy are pending.

AdmissionOutbox applied to SmsGatewayDB with dotnet ef database update --project src/SmsGateway.Infrastructure. Replay applied zero migrations. Rolled-back SQL probe passed insertion of submission/message/part/claim and unpublished event, rejection of duplicate and cross-customer claims, and migration history. Release build clean, 8 tests and architecture check passed. TX01 reservation, same-key hash comparison in the application, and TX02 publisher are pending.

AtomicAdmission applied on SmsGatewayDB. messaging.Admit owns its SQL transaction. Caller supplies trusted authenticated scope, canonical SHA-256, encoded parts (JSON array with Encoding and hex Payload), and validated quote/policy. Scope/key are limited to 128 characters and callers must reject trailing spaces. Credit table is the TX01 development balance, with one currency per customer. Outbox v1 data is a SQL UTF-16LE JSON submission reference. TX02 must expand durable data before journal publication. SQL probe verified a 60-minor-unit hold from 100, two parts and one unpublished event, equivalent replay, hash conflict, and insufficient credit. Probe rows cleaned up. Release build clean, 8 tests and architecture check passed. No API entry point or publisher yet.

AdmissionLedger applied on SmsGatewayDB. SQL probe ran 12 concurrent connections with one key: 1 admission, 11 replays, one balanced hold and one unpublished Outbox. Synthetic fixture customer 7 remains in development for audit. Release build, 8 tests and architecture check passed. Automatic execution approval rejected launching the HTTPS smoke probe as blocked by policy, so HTTP runtime behavior remains unverified. Trusted adapter configuration and hold journal are implemented. General ledger lifecycle (settle/release/refund), public ingress and TX02 remain pending.

HTTPS verification completed through foreground Kestrel on localhost with the trusted development certificate. Missing credentials returned 401. Valid credentials returned 200 pending_publication, same-key replay returned the same submission ID, and changed payload returned 409. Synthetic customer 8 remains in development for audit. The temporary server was stopped.

TX02 application boundary and SQL store/migration implemented. Event envelope expands persisted parts and quote. SQL development probe used an isolated synthetic event, verified confirmed position, same-position replay and rejection of conflicting position, then cleaned up. Release build clean; 8 tests and architecture check passed. A live RabbitMQ Streams adapter and polling worker are pending. The probe did not publish to RabbitMQ.

RabbitMQ.Client 7.3.0 quorum publication prototype compiles with publisher confirmations and mandatory routing. The adapter deliberately refuses to return a JournalPosition because quorum confirmation alone does not prove a stable stream offset or duplicate suppression. It is not wired into the API. Release build passed; runtime broker and crash-boundary tests remain.

Safety correction: RabbitConfirmedJournal now rejects unsupported publication before any RabbitMQ side effect. Build Release passed with zero warnings/errors. Stable stream publishing remains pending.

OutboxPump and SqlPendingOutbox added. A bounded pass reads pending AdmissionRecorded IDs in order and invokes TX02 for each. Release build clean; 8 tests passed. Host wiring and confirmed journal remain pending.

Outbox pump regression checks added. Unknown journal result leaves event pending; confirmed result is removed from next pass. dotnet test SmsGateway.slnx -c Release passed 10/10. Real broker confirmation and host wiring remain pending.

Added outbox identity/schema/envelope validation before journal append. ADR_001_STREAM_PUBLICATION.md records the stable producer and publishing-ID protocol required for live RabbitMQ Streams deduplication. No broker messages were sent.

StreamPublishingIds migration applied to SmsGatewayDB. AllocatePublishingId maps EventId to a single producer and monotonic publishing ID in an owned SQL transaction. Repeating the same event returns the same ID. Development SQL probe passed; dotnet test SmsGateway.slnx -c Release passed 10/10. Stream client integration remains pending.

SqlPublishingIdStore now exposes the persisted EventId-to-producer/publishing-ID allocation to infrastructure code. It does not publish to RabbitMQ.

Ordering review found that higher publishing IDs arriving before lower IDs can cause broker deduplication to suppress the lower event. TX02_ORDERING.md records the serialized producer and stop-on-unknown contract. SQL producer-name validation now rejects surrounding whitespace.

Five-step publication review: official RabbitMQ Streams behavior checked; SQL producer name validation tightened; worker test proves unknown confirmation stops before later events; development SQL replay and producer-conflict checks passed; Release build and 11 tests passed. Serialized producer/stream integration remains pending.

RabbitMQ.Stream.Client 1.13.0 was added. StreamPublicationProbe can enqueue with SQL-assigned publishing ID and stable producer name. It does not interpret broker confirmations and is disconnected from the API and OutboxPump. No stream listener was found on local port 5552, so a live publish test was not performed.

Local broker diagnosis: RabbitMQ 4.4.1 service is running and AMQP/management ports 5672/15672 listen, but rabbitmq_stream was absent from enabled_plugins. The plugin was enabled offline in D:\RabbitMQData\enabled_plugins. It takes effect only after a broker restart; the current Windows account cannot stop the LocalSystem service. CLI status also fails because the user's Erlang cookie differs from the service cookie. After an administrator restarts RabbitMQ, verify port 5552 and run live publication/confirmation tests before enabling TX02.

The user authorized an elevated restart; RabbitMQ restarted successfully. The broker log confirms the Streams listener on port 5552 and rabbitmq_stream among started plugins. A development stream named smsgateway_tx02_dev was created through management API (HTTP 201, running). A temporary .NET smoke program sent one message via RabbitMQ.Stream.Client and the management API reported one stream message. This establishes the local transport path only; broker confirmation handling, SQL-linked publication, replay ordering, and disconnect tests remain pending.

Ten TX02 checks completed: StreamPublicationProbe now waits up to 30 seconds for a matching publishing-ID confirmation, requires Confirmed status and matching stream, and returns the persisted publishing ID. Live broker callback confirmed ID 2. A pending development Outbox EventId received SQL publishing ID 1, and two confirmed sends returned the same ID. Broker stream count stayed at 3 after replay; the SQL Outbox event remained pending. Release build passed with zero warnings and all 11 tests passed. This is a probe, not the journal adapter: broker offset/incarnation, serialized allocation order, disconnect ambiguity, and production relay are still unproven. Temporary test work was moved to D:\Temp; subsequent test processes use D: for TEMP/TMP.

RabbitMQ was restarted again and port 5552 resumed. Replaying the same SQL-mapped event returned publishing ID 1 twice, while the development stream count stayed at 3 before and after replay; the Outbox event remained pending. A new unit test verifies that an invalid journal position cannot confirm the Outbox event. Release test run passed 12 tests. This verifies replay dedup across broker restart, but not a connection drop between append and confirmation. Temporary test executions used D:\Temp for TEMP/TMP.

A D:\Temp fault harness created a fresh development Outbox event and SQL producer mapping, published with its confirmation callback intentionally discarded, observed the broker count rise from 3 to 4, closed the producer, then replayed the same EventId via StreamPublicationProbe. The replay confirmed publishing ID 1, broker count remained 4, and the SQL Outbox event remained pending. This simulates application-side loss of confirmation after append. It is not a physical network cut, broker offset proof, or producer fencing test; TX02 operational relay remains disabled.

Concurrent producer probe on development RabbitMQ: two StreamSystem connections with the same producer reference sent publishing ID 2 before ID 1. Both callbacks said Confirmed; after metrics settled, stream count rose from 5 to 6 and last publishing ID was 2. The lower ID was not appended. This demonstrates that confirmation alone is insufficient without serialized ownership/order. rabbitmq_stream_management was enabled for a TCP close probe, but its connection list remained empty while the test client ran and the callback arrived before a connection could be targeted. No in-flight TCP cut was verified. TX02 relay remains disconnected and fail-closed.

Final acceptance gate audit is recorded in FINAL_READINESS_AUDIT.md. Release build and 12 tests passed; the API returned live 200, ready 503, and unauthenticated admission 401. Development SQL has six migrations, three pending Outbox events and no published Outbox event. The final gate is rejected because 52 checklist items remain open and the core relay/dispatch/financial recovery paths are incomplete.

The reusable D:\Temp TX02 experiments were copied into tests/Manual in the main repository, converted to relative project references and environment-based connection settings, and documented. All three manual projects build with zero warnings. The lost-confirmation program was rerun from the repository: stream count 7/8/8, SQL publishing ID 1 on replay, Outbox pending. Disposable scratch and local configuration remain outside Git.

StreamProducerBinding migration updated integration.AllocatePublishingId to require a StreamName matching the persisted producer mapping inside its SQL transaction, including replay. SqlPublishingIdStore and the manual probe pass the stream name. Development SQL applied migration 7, rejected an incorrect stream with SQL error 51044, and replayed the correct stream at publishing ID 1 with broker count 8/9/9 and Outbox pending. Reapplying migrations made no changes; Release build and 12 tests passed. This prevents accidental cross-stream publication but does not solve concurrent producer fencing.

SinglePendingStreamPublication migration added SQL trigger 51045: no next publishing-ID mapping for a producer while an earlier Outbox event is pending. SqlPublishingIdStore now exposes an exclusive session application lock, held by StreamPublicationProbe through broker confirmation. The manual SQL race harness in tests/Manual produced one ID 1 and one blocked result in six runs, rejected a second lock owner, and reacquired after release. The lost-confirmation probe still passed with next-event rejection and 10/11/11 broker counts. Development SQL has eight migrations and seven pending test Outbox events. Raw broker producers and a lost SQL session are not fenced; the operational relay stays disabled.
## TX02 broker confirmation lost on TCP reset

Ran `dotnet run --project tests/Manual/Tx02ConnectionCut -c Release` twice on development RabbitMQ. Both runs intercepted the broker confirmation before it reached the raw client and reset that TCP connection. The client observed the disconnect without a confirmation. Replaying the same publishing ID was confirmed and direct stream consumption through a subsequent marker found one copy. Each run created and deleted its own stream. `dotnet build SmsGateway.slnx -c Release --no-restore` succeeded without warnings and `dotnet test SmsGateway.slnx -c Release --no-build` passed 12 tests. This broker test leaves the SQL-session ownership and operational TX02 checks open.

## TX02 ownership after SQL session loss

Ran `dotnet run --project tests/Manual/Tx02ConnectionCut -c Release --no-build -- --sql-ownership` twice with the final harness. In both runs the second owner was blocked before SQL session termination, then acquired the lock and replayed publishing ID 1. The first owner received its held confirmation and queried the broker while the replacement was active. The synthetic Outbox event stayed pending and the harness cleaned its SQL rows and private stream. This exercises the real SQL lock and publishing ID store with raw broker publishers. Ownership transfer passed at SQL, and the requirement to fence the previous broker publisher failed. The plain TCP-cut regression passed, the Release build completed with zero warnings, and all 12 solution tests passed.

## TX02 broker-enforced ownership transfer

Ran `dotnet run --project tests/Manual/Tx02ConnectionCut -c Release --no-build -- --sql-ownership-fenced` twice against single-node development RabbitMQ. Both runs rejected a transfer targeting the wrong stream and a successor login before authorization, closed the old socket after account deletion, rejected reauthentication with the revoked credentials, and replayed publishing ID 1. Independent consumption showed one copy before the marker and the SQL Outbox stayed pending. No temporary RabbitMQ user or stream remained. The original SQL ownership and TCP reset regressions passed. The Release build had zero warnings and all 12 solution tests passed. The control is available for an external operator, and durable generation and journal integration remain open for the operational relay.

## TX02 durable publisher generation

`dotnet ef database update --project src/SmsGateway.Infrastructure --configuration Release` applied `20261210171601_StreamPublisherAuthority` to development SQL. Repeating with `--no-build` applied no changes. The EF CLI reported its existing version mismatch (10.0.3 tooling and 10.0.15 runtime). The TX02 manual harness passed `--sql-ownership-interrupted`, `--sql-ownership-reconcile`, `--sql-ownership-fenced`, `--sql-ownership`, and the default TCP-reset case. Concurrent starts produced one started and one pending result, and a competing operation was rejected. Before broker changes, a restarted coordinator kept the operation pending and the successor could not connect. After broker changes without SQL completion, operator reconciliation verified access and advanced to generation 2. Stale generations were rejected. Replaying publishing ID 1 still left one stream copy. The relay and real journal positions remain open.
## TX02 broker offset and SQL evidence

The `--sql-ownership-fenced` and `--sql-ownership-reconcile` development runs read offset 0 both before and after replaying publishing ID 1. The stream contained one copy before the marker. `SqlPublicationStore` persisted that exact position on the synthetic event and updated the Outbox timestamp in the same SQL transaction. Repeating the exact position succeeded and SQL rejected an offset conflict with 51031. All 12 solution tests passed. The test stream has a fixture-assigned incarnation. Automatic event-to-offset lookup and production stream incarnation remain open.

## TX02 shared-stream offset lookup

The --shared-stream-offset development scenario published interleaved events from two producers, then replayed the target ID. The reader returned offset 1 and rejected absent, conflicting, and physically duplicated events. Release build and all 12 solution tests passed. A trusted range and stream incarnation are still required for operational wiring.

The shared-stream reader now verifies an incarnation marker at offset 0 and returns a typed journal position. The development test recreated the stream with the same name and reinserted the same event at offset 2. Lookup with the original incarnation was rejected and lookup with the replacement incarnation returned offset 2. The operational relay still needs persisted provisioning evidence and a trusted upper bound.

## TX02 persisted stream incarnation and relay rehearsal

Applied migration 20261210181440_PersistStreamIncarnation on SmsGatewayDB and verified that a second update applied nothing. The --sql-operational-relay scenario rejected an unregistered journal, then used the registered incarnation and a confirmed broker barrier to recover offset 1 after a simulated stop before SQL confirmation. OutboxPump committed the exact position once. The shared-stream regression passed, the Release build had zero warnings, and all 12 solution tests passed. No background host is enabled. Scoped Outbox selection, stream capacity controls and deployment topology verification remain open.

## Scoped and capacity-limited TX02 host

Applied ScopeAndBudgetStreamRelay to development SQL; a second application made no changes. The --sql-operational-relay scenario verified default-off registration, selection of assigned IDs with replay first, a hosted retry that retained its original position, and a capacity stop with no publishing ID for either the next event or the other owner. Two attempts permanently reserved four slots in addition to the head marker. Release build succeeded with zero warnings and all 12 solution tests passed. Automatic TX01 assignment, stream rotation and deployment-topology tests remain open.

## Atomic TX01 assignment to the TX02 owner

Applied migration 20261210183725_RouteAdmissionOutbox to SmsGatewayDB. A second database update applied no changes. The --sql-admission-routing development test checked missing and exhausted routes with zero financial or Outbox effects, concurrent duplicates with one submission, reserve, hold, and assignment, and stable replay after removing the route. A different request hash still conflicted. New admissions with no usable route map to HTTP 503. The test removes its temporary route and retains its synthetic immutable financial evidence. Release build had zero warnings and all 12 solution tests passed. Stream rotation and reconciliation of historic unassigned events remain open.

## TX02 drain-first stream rotation

The --sql-stream-rotation integration scenario ran successfully against development SQL and RabbitMQ. An incorrect destination incarnation and a stale source route were rejected. A broker append without SQL confirmation blocked rotation, then the replay drained on the old stream without duplication. After cutover, the original request retained its submission and publication position, and the new request published on the verified destination. Release built without warnings and all 12 tests passed. Deployment topology testing and controlled admission quiescing before the drain remain open.

## TX01 durable pause for stream rotation

Applied 20261210185641_PauseAdmissionForStreamRotation to development SQL. Repeating the migration applied no changes. The --sql-stream-rotation test rejected switching an unpaused route, verified an idempotent pause across control objects, rejected new keys while allowing an old-key replay, and confirmed that a failed switch with pending events did not clear the pause. The old relay drained, the verified destination switched and cleared the pause atomically, and the same previously rejected new key was admitted on the destination. The admission-routing regression passed, the Release build had zero warnings, and all 12 solution tests passed.

## TX01 drain and replay headroom

Applied migration 20261210190440_ReserveAdmissionDrainHeadroom to development SQL. Repeating the migration applied no changes. The --sql-admission-routing test ran concurrent new admissions from two customers sharing the last admissible slot. Exactly one succeeded, the winner replayed with the same submission ID, and the losing request had no financial or Outbox effects. The --sql-stream-rotation test preserved capacity for an initial append and replay, then drained and switched to the verified destination. Release built with zero warnings and all 12 solution tests passed. Production sizing of the finite replay allowance and deployment topology verification remain open.

## TX02 measured stream rotation under TCP faults

TX02_ROTATION_LOAD_REPORT.md records three successful single-node development drains with a margin of three attempts and a control with a margin of two that stopped with one event pending. The 12-event, 24-part fixture injected three TCP resets after broker append and verified every source offset against SQL. Six extra SQL slots were needed for this fault pattern. Deployment topology parity and production sizing remain open. The ordinary rotation regression, Release build and all 12 solution tests passed.

## TX02 deployment topology preflight

TX02_DEPLOYMENT_TOPOLOGY_REPORT.md records the deployment-equivalence gate. Development RabbitMQ exposes one running node and one host; no Docker/Podman or independently provisioned three-host test cluster is available, and free RAM was about 0.98 GiB. The topology preflight returned exit code 2 as expected. The 12-event scenarios were repeated: margin 3 drained, margin 2 stopped safely, and three lost confirms consumed three attempts. Release build had zero warnings and all 12 solution tests passed. No node/quorum failure or target-load measurement was possible. Deployment replay allowance remains unselected; no production default changed.

The topology preflight now verifies read-only access to the SmsGatewayDB development schema without logging credentials. It found the required Outbox and Stream budget tables on DESKTOP-7O1N7EP, but still rejected the one-node RabbitMQ topology. The user confirmed that three independent test hosts are not yet available and specified 5M outbound parts/hour (about 1,389/s) with 1,000 DLR/s; MO rate and exact duration are open. Node-failure injection and deployment replay margin measurement remain blocked pending hosts. Release build and all 12 solution tests passed.

## TX02 storage sample and renewed topology check

Read-only development SQL inspection found 194 synthetic Parts with an average 2.8-byte payload and 114 OutboxEvents averaging 38 bytes; SQL data/log files each allocate 8 MiB. These are not representative customer data. A conditional one-hour estimate at 1,500 bytes/outbound part and 500 bytes/DLR yields 9.3 GB logical or 27.9 GB for three full broker replicas before overhead, SQL data/index/log and backups. No fixed deployment disk size was inferred. The topology preflight still returned exit code 2 with one RabbitMQ node and a ready development SQL schema; no node fault or deployment replay margin was measured.

## TX02 in-memory three-host simulation

Two application-level tests now drive the real OutboxPump and PublishOutboxEvent through an independent three-host, majority-gated in-memory journal. One injects a lost confirmation after quorum append followed by one host failure and idempotent replay. The other injects a minority network partition and a second host failure, preserving pending events until quorum returns. Both passed. This does not run RabbitMQ, SQL, disk or target load and does not qualify as deployment topology evidence; deployment replay allowance remains unselected.

## TX02 local SQL confirmation connection recovery

TX02_LOCAL_SQL_RECOVERY_REPORT.md records a third simulated test combining SQL confirmation failure, one host failure, a minority network partition and recovery without duplicate logical append. A new development-only manual mode cuts only the confirmation client's SQL connection after a real RabbitMQ append. The hosted relay then replayed the pending event and persisted offset 1 in SQL; conflicting evidence was rejected and both attempt slots remained reserved. The existing operational-relay regression and 12-event TCP-cut rotation load passed. The SQL service itself and the broker node remained up; independent-host and target-load evidence remain open.

## TX02 dedicated SQL confirmation session termination

TX02_SQL_SESSION_KILL_REPORT.md records two successful development runs of a dedicated, non-pooled ConfirmPublication session killed only after DMV verification that it was waiting on this fixture's Outbox row lock. Before recovery: Outbox pending, no confirmation row, reserved budget 3. After the hosted relay replay: one event at stream offset 1, exact SQL evidence, Outbox published, reserved budget 5, and safe capacity stop. The ordinary operational-relay and client-connection-cut regressions passed. Release build had zero warnings and all 15 solution tests passed. This kills the session before commit, not after an ambiguous commit; SQL service and single-node broker remained available.

## TX02 post-commit SQL session termination

TX02_SQL_POST_COMMIT_KILL_REPORT.md records a real ConfirmPublication commit followed by a guarded KILL of only its dedicated session while an artificial post-commit WAITFOR withheld the client response. Development SQL retained one confirmation at offset 1 and a published Outbox event; RabbitMQ Stream contained one matching event at offset 1. The pending-event replay did no work, duplicate confirmation kept reserved budget at 3, and conflicting evidence was rejected. The scenario passed twice, the pre-commit session-kill regression passed, Release built without warnings, and all 15 solution tests passed. SQL and the single-node broker remained online; this is not a three-host topology or target-load test.

## TX02 deployment topology recheck

On 2026-12-11 the read-only topology preflight returned exit 2: development SQL schema ready, one running RabbitMQ node on one host. No independent three-host test environment is available. Target throughput, inter-node network cut, actual node failure and deployment replay allowance remain unmeasured; the deployment topology checklist item remains open. See TX02_DEPLOYMENT_TOPOLOGY_REPORT.md.

## Local infrastructure continuation

The requested local infrastructure inventory found Windows with 16 GB total RAM but only about 2.5 GiB free initially and 2.0 GiB after testing, 138 GB free on D:, 4 CPU cores/8 logical processors, running SQL Server and RabbitMQ, and no installed WSL distribution, Docker/Podman or Redis executable/service found in the checked paths/PATH. An isolated three-node cluster was not started because available memory offered no safe headroom beside existing services. A temporary single-node quorum queue accepted and returned one exact message, then was deleted. The real development SQL/Stream post-commit TX02 test passed again. The 12-event stream rotation load test passed with three TCP cuts and three extra attempts. Release build had zero warnings and all 15 tests passed. Local cluster/failure and production validation remain open; see TEST_RESULTS.md, BENCHMARK_RESULTS.md, RISK_REGISTER.md, NEXT_TASK.md and PRODUCTION_VALIDATION_PENDING.md. The absence of production hosts does not block unrelated local work.

## TX07/TX08 local durable DLR POC

Migration 20261211080502_DurableInboundReceipt was applied to development SQL; a second application changed nothing. QuorumDlrIngress uses tracked publisher confirms with mandatory routing. QuorumDlrConsumer persists a bounded raw receipt under a unique ReceiptId before broker ACK. The real single-node RabbitMQ and SQL manual test passed unroutable rejection, consumer-channel loss, SQL connection failure, exact duplicate dedup, conflicting identity rejection and SQL-commit-before-broker-ACK replay. Rows and queue are cleaned. Correlation, semantic dedup, provider protocol ACK, delivery status and financial effects remain open; see TX07_TX08_DLR_LOCAL_REPORT.md.

## TX08 durable correlation and atomic effects

TX04/TX05 now guard the claim and send intent with customer ownership, epoch, publication evidence and the admission hold. Development SQL verified rejection and ambiguous replay with a simulated provider. See [the dispatch report](TX04_TX05_DISPATCH_REPORT.md) for the scope of the checks.

TX12 now shares the TX04/TX05 part lock and records cancellation outcomes by operation ID. TX10 restores credit and posts a balanced release only with durable proof of non-send. Four controlled SQL races passed. See [the cancellation report](TX12_TX10_CANCELLATION_REPORT.md).

TX14 source preflight verified paused admission, live broker fencing and SQL-to-Stream publication watermark agreement on development. See [the TX14 report](TX14_STORAGE_PREFLIGHT_REPORT.md) for the remaining cutover gates.

TX14 destination preflight verified matching Stream history and exact SQL/RabbitMQ consumer watermarks on development before reopening admission. The SQL checkpoint was seeded by the test. The operational consumer checkpoint and independent-host validation remain open.

The subsequent TX14 materializer stores the confirmed-admission projection and proven checkpoint in one SQL transaction. Development replay after disconnect at the post-commit boundary retained one SQL effect and caught the broker watermark up before admission resumed. Explicit background hosting and independent-host validation remain open.

TX14 now has default-off Generic Host registration for a single destination transfer scope. Each batch checks the source SQL publication range and the destination generation, incarnation and exact event offsets. The worker stops at the confirmed ceiling. Continuous consumption and independent-host validation remain open.

TX14 now requires a read-only destination before cutover and verifies the last RabbitMQ user offset against the closing barrier. A confirmed extra append after that barrier kept admission paused on development. Post-commit publisher grant recovery remains open.

TX14 now commits a pending publisher grant with the paused destination route. A separate recovery transaction verifies that evidence before granting scoped RabbitMQ writes and resumes admission after broker readback. Development TCP resets before and after the broker PUT preserved the pause and replay reconciled the applied permission without resending the PUT.

The first destination Outbox after TX14 cutover recovered at offset 5 after a TCP reset suppressed its RabbitMQ confirm. The unfiltered journal lookup crossed two tracking positions after the verified cutover barrier. Independent reads found one broker event and one SQL confirmation with the original publishing ID.

TX14 now has opt-in post-cutover materialization up to a scoped SQL-confirmed destination offset. Development SQL committed an effect at offset 5 while RabbitMQ remained at offset 1 after disconnect. Hosted replay preserved the effect, advanced tracking and later stopped at the confirmed offset 9 with offset 11 still pending for materialization.

TX14 now persists imported event IDs and positions during cutover. A second transfer on development preserved one inherited event and three native events at their original offsets. Divergent history and a lost RabbitMQ management response left admission paused until recovery. Older cutovers without recorded import history require verified reconstruction.

Legacy TX14 import history can now be reconstructed from a retained, fenced original Stream and its completed destination cutover. The development fixture rejected a destination missing its closing barrier, recovered one import and provenance row after verification, and replayed with zero writes.

TX14 now reconciles physical Stream positions and reserves tracking plus possible snapshots before writes. The development budget stopped fresh admission and preserved one replay after a lost confirm, then refused further tracking and admission at the configured budget limit.

The TX14 byte harness measured two Osiris segments, including tracking delta, snapshot and index bytes. Real Stream retention and an experimental disk quota each triggered a SQL admission pause while leaving room for same-ID replay. The byte gate runs in the manual harness.

Three provider simulators were published to D:. All three IIS sites passed local HTTP-to-RabbitMQ-to-SQL checks after their app pools received read access to the published files. See [the simulator report](PROVIDER_SIMULATOR_REPORT.md).

The local HTTP submitter now exercised TX05/TX06 against all three IIS profiles. The same DLR transitioned from PendingCorrelation to Linked after TX06, with one durable effect after replay. See [the end-to-end report](IIS_DISPATCH_E2E_REPORT.md).

The subsequent TX06 and TX08 increment persists accepted submit evidence and correlation in one SQL transaction, and runs an opt-in DLR worker. See [the development report](TX06_TX08_HOSTING_REPORT.md) for the latest results and remaining operational gates.

Migration 20261211083735_DlrCorrelationEffects was applied on development SQL. An accepted-attempt identity maps a provider-scoped external ID to one part, with reuse conservatively rejected. SqlDlrProcessor now records raw receipt, semantic event, part delivery projection and unapplied finance policy review intent in one serializable transaction before broker ACK; missing correlation stays pending and conflicting semantic/terminal evidence is quarantined. The DlrCorrelation manual scenario passed early receipt and later reconciliation, idempotent registration, concurrent duplicate replay, two conflict cases, and consumer loss after SQL commit before broker ACK on actual single-node RabbitMQ/SQL. The TX06 operational link, provider-specific semantics, ledger actions and multi-node evidence remain open. See TX08_CORRELATION_REPORT.md.
TX14 opt-in local byte monitoring now gates SQL admission on fresh capacity evidence and reserves bytes before publication/tracking. Development stale/pressure/replay/recovery scenario passed.
TX14 byte monitoring now checks RabbitMQ retention before refreshing SQL observations. Development rejected an oversized enrolled limit and resumed after correction. Dynamic policy propagation remains unverified.

## گزارش عملیاتی درخواست
GET /api/v1/submissions/{submissionId} با اعتبارنامهٔ HTTPS زیر Reporting:TrustedClient و CustomerId سمت سرور اضافه شد. گزارش تعداد کل قسمت‌ها، تحویل‌شده، شکست‌خورده، منتظر DLR و وضعیت انتظار انتشار را از SQL می‌خواند. درخواست مشتری دیگر پاسخ یافت‌نشدن می‌گیرد. این بسته گزارش خواندنی چرخهٔ موجود را تکمیل می‌کند. زمان‌بندی و رابط MVC گزارش همچنان باقی‌اند.
آزمون dotnet run --project tests/Manual/Tx02ConnectionCut -c Release -- --submission-report روی SQL توسعه، جمع شمارنده‌ها و رد دسترسی مشتری دیگر را تأیید کرد. dotnet build SmsGateway.slnx -c Release --no-restore با صفر خطا و هشدار، dotnet test SmsGateway.slnx -c Release --no-build با ۱۵ آزمون موفق و scripts/Test-Architecture.ps1 موفق بودند. مسیر HTTP گزارش در این بسته آزمون runtime جداگانه ندارد.
TX03 durable PartSchedules and bounded owner/epoch-scoped due selection added. GuardDispatch enforces due time before new claims/intents. SQL --scheduler passed future exclusion, due inclusion, stable schedule replay and ambiguous-attempt exclusion. Build clean and 15 solution tests passed. Automatic hosting, expiry and rate limiting remain pending.

TX03 follow-up: nullable expiry is durable and immutable on replay. The development SQL test passed future exclusion, due inclusion, expiry exclusion, expired claim rejection, ambiguous exclusion and verification that the TX13 failover guard remains installed. DispatchScheduling is opt-in with owner/epoch scope, bounded serial processing and loopback simulator only. Build and 15 tests passed; the hosted IIS runtime path and process restart have not yet been measured. See TX03_SCHEDULING_REPORT.md.

TX03 hosted IIS follow-up: a separate child process ran the enabled worker against IIS port 5191 and development SQL. An eligible part was not sent before its due time, then received one accepted TX06 result. Killing the worker after that commit and restarting it caused no additional IIS request. Expired, ambiguous and future parts remained unselected. See TX03_HOSTED_IIS_REPORT.md. The project implementation priority is now the operational end-to-end sequence starting with admission; TX02/TX14 detail is deferred except critical correctness defects.

Admission continuation: the authenticated API now rejects mixed encodings and UCS-2 payloads with incomplete code units or surrogate values before TX01. Release build clean, 20 unit tests and architecture check passed. The trusted-client multipart format still lacks server-owned segmentation and sender/consent checks; these remain admission work before production readiness.

TX01 text admission: server-owned GSM-7/UCS-2 segmentation and 16-bit concatenation UDH/SQL metadata added. A new HTTPS endpoint uses the same durable TX01 transaction for sender authorization, recipient consent, credit reservation, parts and Outbox; the legacy caller-supplied parts route is disabled by default. Development SQL and HTTPS tests passed missing sender/consent, accepted multipart GSM/UCS-2, idempotent replay, key conflict, consent revocation, unauthenticated request and legacy route closure. See TX01_TEXT_ADMISSION_REPORT.md. Production sender/consent evidence provisioning, operator UDHI/DCS contract and real HTTP/SMPP provider remain open.

## محیط کار ۲۰۲۶-۱۲-۱۲

آزمون IisDispatch برای هر سه شبیه‌ساز IIS با SQL و RabbitMQ موفق بود. بررسی تداخل نام سایت و App Pool در اسکریپت ثبت اصلاح شد. جزئیات در [گزارش IIS](IIS_DISPATCH_E2E_REPORT.md) ثبت شده است.

## TX03 و بازیابی Redis در ۲۰۲۶-۱۲-۱۲

با SDK 10.0.103 و سه شبیه‌ساز محلی IIS، فرمان `pwsh -NoProfile -File scripts/Test-RedisDispatch.ps1` پس از تأیید اتصال سه زمان‌بند، Redis آزمایشی را قطع و بدون داده راه‌اندازی کرد. در اجرای نهایی روی هر سه پورت 5191 تا 5193، هنگام قطعی درخواست جدیدی ثبت نشد. پس از بازیابی هر سایت یک درخواست و SQL یک تلاش و نتیجهٔ Accepted برای بخش مجاز ثبت کرد. بخش منقضی، آینده و دارای تلاش مبهم ارسال نشدند. آزمون مستقل دو مشتری با یک حساب و TPS=1 در هر سه اجرا یک مجوز هم‌زمان داد و پس از ۱٫۱ ثانیه بخش باقی‌مانده را تحویل داد.

اجرای اول با توقف Docker مختل شد. در اجرای بعدی روی 5192 رد تصادفی شبیه‌ساز نتیجهٔ Ambiguous ساخت و شرط Accepted برقرار نشد. اجرای موفق با داده‌های جدید انجام شد. هیچ پیامک واقعی ارسال نشد.

رگرسیون جداگانهٔ `dotnet run --project tests/Manual/IisDispatch -c Release` برای هر سه سایت با RabbitMQ و SQL، پیوند DLR و بازپخش بدون اثر اضافه را تأیید کرد. `dotnet build SmsGateway.slnx -c Release -v:q` بدون خطا و هشدار، `dotnet test SmsGateway.slnx -c Release --no-build` با ۲۳ موفقیت و `pwsh -File scripts/Test-Architecture.ps1` با شش گراف موفق پایان یافت.

## چرخهٔ یکپارچهٔ محلی در ۲۰۲۶-۱۲-۱۲

فرمان `pwsh -NoProfile -File scripts/Test-FullCycle.ps1` با SDK 10.0.103 و کد خروج صفر اجرا شد. اجرای نخست در تسویه به علت نبود سیاست Accepted برای مشتری آزمایشی متوقف شد. پس از تعریف سیاست در دادهٔ اولیه، درخواست 10010 موفق بود. نسخهٔ نهایی با کنترل شمارندهٔ واقعی HTTP برای درخواست 10011 و رویداد 97af21b0-ff16-4c7d-bc8f-7b0ecc395fa3 نیز موفق شد.

- پذیرش HTTPS متن ۳۳۰ حرفی و بازپخش همان کلید، یک درخواست سه‌بخشی و رزرو ۳۰ از ۱۰۰۰ واحد اعتبار ساخت.
- قطع TCP هنگام تأیید RabbitMQ Stream، رویداد را در Outbox نگه داشت. پس از بازیابی، یک انتشار تأیید شد و اجرای بعدی پمپ صفر بود. پیش از موعد، انتخاب SQL خالی بود.
- Redis موقت پس از پر شدن صف متوقف شد. برداشت در قطعی شکست خورد. پس از شروع با صف خالی، بازسازی از SQL و کنترل پنجرهٔ یک مجوز در ثانیه موفق بود.
- برای هر سایت یک درخواست ثبت شد. بخش‌های 10044 و 10045 تحویل شدند و 10046 گزارش Failed گرفت. هر سه DLR از صف quorum به PendingCorrelation و سپس Linked رسیدند. بازپخش نتیجه و رسید، اثر اضافه نداشت.
- اتصال اختصاصی SQL پیش از commit تسویهٔ بخش سوم بسته شد. اجرای مجدد و بازپخش، در مجموع سه ثبت تسویه به ارزش ۳۰ و یک بازگشت ۱۰ با دو عامل متمایز ساخت. جمع هر دفتر صفر و ماندهٔ نهایی ۹۸۰ بود.
- آزمون از اجزای واقعی با هماهنگی کد تست و انتخاب صریح ارائه‌دهنده برای هر بخش استفاده می‌کند. مسیر ارسال فقط شناسهٔ تلاش را به IIS محلی می‌فرستد. این اجرا آزمون ظرفیت، سیاست مسیریابی خودکار یا قطع کل سرور SQL نیست.

ساخت `dotnet build SmsGateway.slnx -c Release -v:q` بدون خطا و هشدار، `dotnet test SmsGateway.slnx -c Release --no-build` با ۲۳ موفقیت و `pwsh -File scripts/Test-Architecture.ps1` با شش گراف موفق پایان یافت. پس از پاک‌سازی هر سه سایت HTTP 200 دادند.

## 2026-12-12 — مسیریابی خودکار محلی

- dotnet build SmsGateway.sln -c Release -v:q با SDK 10.0.103 بدون خطا و هشدار. dotnet test SmsGateway.sln -c Release --no-build -v:q با ۲۴ موفق.
- ./scripts/Test-FullCycle.ps1 -Routing در اجرای نهایی ROUTING_PASS داد. دو مشتری مستقل با پذیرش هم‌زمان، قطع تأیید و بازیابی RabbitMQ، SQL و Redis از SimulatorRouter مستقیماً استفاده کردند. حلقهٔ HostedService جداگانه تست نشد. IIS روی 5193 دو بخش گرفت، سپس app_offline.htm باعث قطعی شد. مشتری 10017 دو بخش بعدی را روی 5191 و مشتری 10018 دو بخش را روی 5192 فرستاد. پس از رفع قطعی stats پاسخ داد. برای هر پیام سه تلاش، رزرو و برداشت ۳۰، بازگشت ۱۰ و ماندهٔ ۹۸۰ با بازپخش کنترل شد. فقط شناسهٔ تلاش به IIS محلی رفت.
- در تکرار اولیه خطای 1205 تخصیص شناسهٔ انتشار مشاهده شد. تکرار محدود فقط برای قربانی deadlock پیش از انتشار افزوده شد. اجرای نهایی موفق بود، وقوع دوبارهٔ deadlock در آن احراز نشد. این آزمایش سنجش اشباع یا تضمین ظرفیت چند میزبان نیست.

## 2026-12-12 — آزمون HostedService با ده مشتری

دستورهای نهایی

- dotnet build SmsGateway.sln -c Release -v:q — صفر خطا و هشدار
- dotnet test SmsGateway.sln -c Release --no-build -v:q — ۲۴ موفق
- ./scripts/Test-FullCycle.ps1 -HostedLoad — HOSTED_LOAD_PASS، با SQL pooling در فرایند تست و RabbitMQ و Redis موقت

در هر خانه شمارهٔ شبیه‌ساز و تأخیر برحسب میلی‌ثانیه از موعد تا IntentRecordedAt آمده است. سه نوبت با فاصلهٔ ۲۰ ثانیه شروع شدند. هر پیام یک رزرو ۳۰ واحدی داشت. برای هر مشتری سه تلاش و سه برداشت به جمع ۳۰، یک بازگشت ۱۰ و ماندهٔ ۹۸۰ با کنترل بازپخش ثبت شد. تسویه را کد آزمون بعد از دریافت DLR انجام داد.

| مشتری | قطعی ۳ | تغییر مجوز | بازیابی ۳ |
|---|---|---|---|
| 10059 | 1 / 5373 | 2 / 2693 | 3 / 9943 |
| 10060 | 2 / 4061 | 1 / 5666 | 3 / 4507 |
| 10061 | 1 / 6838 | 2 / 109 | 3 / 6694 |
| 10062 | 2 / 2738 | 1 / 238 | 3 / 2313 |
| 10063 | 1 / 1340 | 2 / 5400 | 3 / 11002 |
| 10064 | 2 / 5371 | 1 / 1651 | 3 / 7738 |
| 10065 | 1 / 4061 | 2 / 4029 | 3 / 8853 |
| 10066 | 2 / 6685 | 1 / 2997 | 3 / 5572 |
| 10067 | 1 / 2738 | 2 / 1361 | 3 / 1246 |
| 10068 | 2 / 1340 | 1 / 4291 | 3 / 3388 |

۳۰ بخش، ۱۰ درخواست به هر سایت، بدون رد ظرفیت یا درخواست اضافه. ظرفیت یک در هر سه سایت پر شد. سقف یک TPS با فاصلهٔ حداقل یک ثانیه بین ثبت قصد ارسال‌های متوالی هر حساب کنترل شد. زمان دقیق ورود درخواست به IIS اندازه‌گیری نشد. تأخیر صف با روش نزدیک‌ترین رتبه در صدک ۵۰ برابر ۴۰۶۱، صدک ۹۵ برابر ۹۹۴۳ و بیشینه ۱۱۰۰۲ میلی‌ثانیه بود. هر مشتری در هر نوبت یک بار سرویس گرفت. این نمونه، تضمین عدالت زیر بار پیوسته یا ظرفیت چند میزبان نیست.

در اجراهای مقدماتی دادهٔ نامعتبر مجوز، زمان ناکافی آماده‌سازی، بن‌بست خواندن گزارش و پاسخ خالی IIS هنگام بازیابی مشاهده شد. در آزمون نهایی فهرست مجاز معتبر، فرصت آماده‌سازی، خواندن قصد ارسال با READPAST و انتظار محدود برای سلامت به کار رفت. داده‌های مصنوعی اجراهای ناقص در SQL باقی مانده‌اند و در ارقام بالا نیامده‌اند.

## Dynamic Live Test Lab — نسخهٔ پایهٔ اولیه
Admin اکنون مسیر MVC فارسی `/Admin/TestLab` دارد و فقط به Central API درخواست می‌دهد. Endpoint داخلی API فقط با HTTPS، localhost، محیط Development، پرچم صریح `TestLab:Enabled` و توکن trusted دارای انقضا فعال می‌شود. نمونه‌برداری هر ۱۰ ثانیه از پنل، اتصال SQL/Redis و اتصال AMQP تنظیم‌شده را می‌سنجد؛ شمارنده‌های SQL و `/stats` شبیه‌سازهای loopback را از `DispatchScheduling:Routes` یا فهرست محلی `TestLab:Simulators` می‌خواند. اطلاعات محرمانهٔ Simulator بازگردانده نمی‌شود. مشاهدهٔ صف read-only است.

نمای اولیهٔ معماری اکنون nodeهای مسیر را نشان می‌دهد و برای هر مورد وضعیت و نوع مدرک را جدا می‌کند؛ `CONFIGURED` از `CONNECTED` تفکیک شده و مسیر پیام پذیرفته‌نشده `NOT_SAMPLED` می‌ماند. گراف هنوز نمودار نرخ/خطا یا trace واقعی هر node نیست.

محدودیت‌ها: RabbitMQ فقط به‌صورت اتصال AMQP تأیید می‌شود و عمق صف/quorum یا Stream خوانده نمی‌شود؛ عمق Redis Stream/لیست‌ها خوانده نمی‌شود. فقط routeهای پیکربندی‌شدهٔ موجود به شکل read-only دیده می‌شوند و مدیریت پویا/ذخیرهٔ نسخه‌دار نداریم. API پنلی برای ارسال پیام، trace، TestRun، نمودار عملکرد و CPU/RAM/GC ندارد. بنابراین هیچ‌یک از این‌ها تکمیل‌شده محسوب نمی‌شوند و هیچ معیار پذیرش V5 Test Lab تأیید محیطی نشده است.

Verification: `dotnet build SmsGateway.sln -c Release -v:minimal` — موفق، ۰ هشدار و ۰ خطا؛ `dotnet test SmsGateway.sln -c Release -v:minimal` — ۲۴/۲۴؛ `pwsh -NoProfile -File scripts/Test-Architecture.ps1` — موفق؛ `git diff --check` — موفق. Smoke runtime: GET صفحهٔ Admin در Development/HTTPS/localhost برابر ۲۰۰، `/health/live` برابر ۲۰۰، و endpoint Test Lab با تنظیم پیش‌فرض خاموش برابر ۴۰۴ بود. با اعتبار موقت توسعه، POST دارای antiforgery از Admin تا API برابر ۲۰۰ شد؛ SQL و Redis برابر OK و شمارنده‌های واقعی (Outbox=1، claim فعال=0، DLR منتظر تطبیق=3، تسویهٔ موعدرسیده=88) برگشتند. هر سه IIS روی 5191–5193 از `/stats` برابر OK و دریافتی=0 بودند. RabbitMQ درگاه محلی دارد اما اعتبار guest رد شد (Management API: 401؛ Test Lab: UNAVAILABLE) و اتصال معتبر هنوز لازم است. این آزمون هیچ پیامکی نپذیرفت یا ارسال نکرد. مدیریت Simulator، عمق صف‌ها، Trace، ارسال تست و معیارهای عملکرد هنوز پیاده‌سازی نشده‌اند؛ پذیرش V5 کامل نیست.

نمودار اولیهٔ معماری نیز از endpoint فعال شد: ۱۳ node برگشت؛ سه شبیه‌ساز و SQL/Redis پاسخ واقعی داشتند، در حالی که پذیرش در این اجرا `NOT_SAMPLED` و Rabbit Streams/DLR queue `NOT_AVAILABLE` ماندند. این نمایش فقط وضعیت موجود را بیان می‌کند و مدرک اجرای چرخهٔ پیام نیست.
## مدیریت نسخه‌دار HTTP در Test Lab

پنل Admin ایجاد، ویرایش، Clone و کنترل Start/Stop/Drain/Disable/Enable را از Central API انجام می‌دهد. SQL هر تغییر را با شماره نسخه، زمان و شناسهٔ اپراتور نگه می‌دارد. اعلام نتیجهٔ runtime به تطبیق نسخه و وضعیت مشاهده‌شده وابسته است. پس از راه‌اندازی مجدد میزبان، آخرین نسخه باید دوباره اعمال شود.

مایگریشن `20261212004000_TestLabSimulatorVersions` روی `SmsGatewayDB` محلی اعمال شد. آزمون `pwsh -NoProfile -File scripts/Test-TestLabSimulators.ps1` مسیر Admin تا API و SQL و دو میزبان HTTP ایزوله را با TPS برابر ۷ و ۱۹ تأیید کرد. ورودی غیرمحلی با ۴۰۰ و نسخهٔ قدیمی و Start هنگام Disable با ۴۰۹ رد شدند. سه IIS موجود از طریق API مشاهده شدند و شمارندهٔ دریافت ثابت ماند. هیچ پیامی پذیرفته یا ارسال نشد و هیچ صف عملیاتی مصرف یا حذف نشد. کنترل خود IISها تا انتشار نسخهٔ تازه باز است. Drain فقط با صف خالی در اجرای محیطی بررسی شد. ارسال آزمایشی از پنل، Message Trace و معیارهای پذیرش باقی‌مانده همچنان باز هستند.
## انتشار و آزمون فرمان‌ها روی IIS

`pwsh -NoProfile -File scripts/Update-IisTestLabSimulators.ps1` باینری را روی سه سایت موجود منتشر کرد. هش `appsettings.json` هر سایت ثابت ماند و `web.config` دست‌نخورده بود. گزینهٔ کنترل با فایل تنظیمات جداگانه فعال شد.

`dotnet build SmsGateway.sln -c Release -v:q` با صفر خطا و هشدار موفق شد. `pwsh -NoProfile -File scripts/Test-TestLabSimulators.ps1 -FirstPort 5205 -ManageIis -TestBusyDrain` روی هر سه سایت Start، Stop، Drain، Disable و Enable را از مسیر HTTP پنل و Central API آزمود. سایت‌های ۵۱۹۱، ۵۱۹۲ و ۵۱۹۳ به ترتیب با TPS برابر ۱۲، ۸ و ۴ در پایان Running بودند. شمارندهٔ دریافت روی هر سه ثابت ماند.

در فرایند ایزوله روی پورت ۵۲۰۵ یک درخواست مصنوعی بدون گیرنده یا متن ثبت شد. Drain ابتدا با remaining=1 مشاهده شد. بازپخش همان درخواست پاسخ ۲۰۲ با همان شناسه داد و درخواست جدید با ۵۰۳ رد شد. مقصد callback ایزوله تحویل را تأیید نکرد و شمارندهٔ failed یک واحد بالا رفت. پس از پایان آن تلاش، remaining=0 و وضعیت Stopped شد. این آزمون موفقیت تحویل DLR را نمی‌سنجد. هیچ پیامک واقعی ارسال نشد و هیچ صف عملیاتی مصرف یا حذف نشد.
## پذیرش و ردیابی پیام مصنوعی در Test Lab

پنل با توکن آزمایشگاه و کلید تکرار از منطق مشترک پذیرش متن Central API استفاده می‌کند. مسیر به Development، HTTPS/localhost، SQL توسعه، مشتری مجزا و dispatch تک Simulator loopback محدود است. رد درخواست بیش از سه قسمت با ۴۲۲ بررسی شد. جدول Trace از Outbox، وضعیت تلاش و SubmitResult، DLR و دفاتر مالی SQL برای شناسهٔ پذیرش همان scope می‌خواند.

آزمون `pwsh -NoProfile -File scripts/Test-FullCycle.ps1 -TestLabParts 1` برای پذیرش ۲۰۰۱۶ یک قسمت، یک DLR تحویل‌شده و برداشت ۱۰ واحد را نشان داد. حالت `-TestLabParts 3` برای پذیرش ۲۰۰۱۷ سه قسمت، دو DLR تحویل‌شده و یک ناموفق، برداشت ۳۰ واحد و یک بازگشت ۱۰ واحد را تأیید کرد. بازپخش پذیرش و ارسال اثری تکراری نداشت و در اجرای سه‌قسمتی شناسهٔ ناموجود Trace با ۴۰۴ رد شد. اجرای مقدماتی تک‌قسمتی به دلیل استفاده از scope اشتباه در دادهٔ آزمایشی متوقف شد. پس از اصلاح seed همان سناریو موفق شد.

تکرار تک‌قسمتی روی پذیرش ۲۰۰۱۸، برداشت ۱۰ واحد و پاسخ‌های ۴۲۲ برای چهار قسمت و ۴۰۴ برای شناسهٔ ناموجود را نیز تأیید کرد. `dotnet build SmsGateway.sln -c Release -v:q` بدون خطا و هشدار، `dotnet test SmsGateway.sln -c Release --no-build -v:q` با ۲۴ تست موفق و `pwsh -NoProfile -File scripts/Test-Architecture.ps1` موفق بودند.

در این آزمون مسیر HTTP واقعی Admin و API، SQL توسعه و RabbitMQ/Redis موقت و شبیه‌سازهای جدا روی loopback استفاده شدند. Runner فراخوانی انتشار، زمان‌بندی و تسویه را با سرویس‌های موجود مرحله‌بندی کرد. اجرای یکپارچه با تنظیم HostedService از خود پنل هنوز آزموده نشده است. هیچ پیامک واقعی ارسال نشد و هیچ صف یا سایت عملیاتی دست‌کاری نشد.
## چرخهٔ Test Lab با HostedService

فرمان‌های `pwsh -NoProfile -File scripts/Test-FullCycle.ps1 -TestLabParts 1 -TestLabHosted` و `pwsh -NoProfile -File scripts/Test-FullCycle.ps1 -TestLabParts 3 -TestLabHosted` موفق بودند. درخواست از فرم Admin با antiforgery و توکن موقت وارد Central API شد. TX02 در HostedService انتشار را تأیید کرد، HostedService زمان‌بندی با Redis از SQL قسمت‌های آماده را برداشت، پردازشگر DLR رسید را از Quorum ذخیره کرد و HostedService تسویه برداشت را انجام داد. Runner فقط پیش‌نیازهای مصنوعی را ساخت و نتایج را خواند.

| شناسهٔ پذیرش | قسمت | تأیید انتشار | پاسخ شبیه‌ساز و DLR | برداشت و ماندهٔ مصنوعی |
|---|---:|---:|---|---|
| ۲۰۰۱۹ | ۱ | ۱ | ۱ پذیرش، ۱ تحویل | ۱۰، مانده ۹۹۰ |
| ۲۰۰۲۰ | ۳ | ۱ | ۳ پذیرش، ۳ تحویل | ۳۰، مانده ۹۷۰ |

بازپخش پذیرش همان شناسه را برگرداند. برای هر قسمت یک تلاش و یک برداشت مرتبط با نتیجهٔ ارسال ثبت شد و job تسویه تکمیل شد. شمار درخواست‌های شبیه‌ساز با تعداد قسمت‌ها برابر بود. صف Quorum، Stream و Redis موقت بودند. SQL همان دیتابیس توسعه با مشتری و سیاست مصنوعی اختصاصی بود. سیاست موقت تسویه پاک شد و شواهد مصنوعی باقی ماندند. هیچ پیامک واقعی ارسال نشد و هیچ صف یا سایت عملیاتی دست‌کاری نشد.

این اجرا مسیر تحویل موفق با یک Simulator و برداشت خودکار بر اساس پذیرش ارائه‌دهنده را پوشش داد. بازپرداخت و خرابی در این حالت اجرا نشدند. `dotnet build SmsGateway.sln -c Release -v:q` بدون خطا و هشدار، `dotnet test SmsGateway.sln -c Release --no-build -v:q` با ۲۴ تست موفق و `pwsh -NoProfile -File scripts/Test-Architecture.ps1` موفق بودند.

## بازپخش DLR ناموفق و بازپرداخت در Hosted Test Lab

فرمان `pwsh -NoProfile -File scripts/Test-FullCycle.ps1 -TestLabParts 1 -TestLabHosted -TestLabFailedDlr` در اجرای نهایی موفق شد (`TEST_LAB_HOSTED_FAILED_DLR_PASS`). پیام تک‌بخشی مصنوعی از فرم Admin پذیرفته شد؛ HostedServiceهای انتشار، زمان‌بندی، DLR و تسویه روی Stream/Quorum/Redis موقت کار کردند. شبیه‌ساز loopback با احتمال تحویل موفق صفر، SubmitResponse پذیرفته و DLR ناموفق تولید کرد. برای پذیرش ۲۰۰۲۲، قسمت ۲۰۰۷۶ و رسید `231a723a-b780-4bbb-af77-b666344a183e`، SQL برداشت خودکار ۱۰ و بازپرداخت ۱۰ واحد را ثبت کرد و ماندهٔ مشتری مصنوعی به ۱۰۰۰ برگشت.

Runner همان رسید و همان payload با شناسهٔ رسید تازه را به Quorum اختصاصی بازپخش کرد و تا ثبت وضعیت `Duplicate` برای رسید دوم منتظر ماند. شمارش SQL برای رویداد معنایی، قصد بررسی مالی، برداشت و بازپرداخت هرکدام دقیقاً یک بود. اجرای دوبارهٔ همان operation بازپرداخت `posted=false` داد. Trace پنل DLR ناموفق، برداشت ۱۰ و یک بازپرداخت را برای همان قسمت نشان داد. سیاست بازپرداخت مصنوعی نسخه‌دار با تصمیم درخواست‌کننده و تأییدکنندهٔ مستقل از مسیر `SqlPartRefund` اعمال شد. آزمون از endpoint عمومی بازپرداخت عبور نکرد؛ محدودیت کنترل HTTP اعتبارنامهٔ آن باز است. سیاست موقت تسویه پاک شد و دادهٔ مصنوعی SQL برای ممیزی باقی ماند. سه شبیه‌ساز فقط روی loopback اجرا شدند؛ هیچ SMS واقعی و هیچ صف عملیاتی مصرف یا حذف نشد.

پس از اجرا، `dotnet build SmsGateway.sln -c Release -v:q` با صفر هشدار/خطا، `dotnet test SmsGateway.sln -c Release --no-build -v:q` با ۲۴/۲۴ موفق، `pwsh -NoProfile -File scripts/Test-Architecture.ps1` موفق و `git diff --check` موفق بود. این آزمون، قطع سرویس در مرز ACK یا بازپرداخت از API عمومی را پوشش نمی‌دهد.

## ارسال مستقیم از صفحهٔ باز Admin

فرمان `pwsh -NoProfile -File scripts/Test-FullCycle.ps1 -TestLabParts 1 -TestLabHosted -TestLabInteractive` محیط موقت را به Admin موجود روی `https://localhost:7212/Admin/TestLab` متصل کرد. از خود صفحه یک متن تک‌بخشی مصنوعی پذیرفته شد: پذیرش ۲۰۰۲۳، قسمت ۲۰۰۷۷، رزرو ۱۰ IRR، انتشار تأییدشده، یک SubmitResponse پذیرفته، DLR تحویل‌شده با رسید `1F13E324-3776-4FFF-A960-DFC434CD55BD` و برداشت ۱۰. Runner ماندهٔ مشتری مصنوعی ۹۹۰ را تأیید کرد و همان شواهد در جدول و جزئیات Trace پنل مشاهده شد.

Stream، Quorum و Redis کانتینرهای اختصاصی آزمون بودند و شبیه‌ساز فقط روی loopback اجرا شد؛ همه پس از آزمون پاک‌سازی شدند. API برای نمایش Trace این پذیرش با مشتری مصنوعی و بدون dispatch فعال، در حالت مشاهده دوباره اجرا شد. بنابراین صفحهٔ باز Trace نهایی را نشان می‌دهد، ولی ارسال جدید تا ایجاد محیط ایزولهٔ تازه فعال نیست. هیچ پیامک واقعی یا دست‌کاری صف عملیاتی انجام نشد.

پس از توقف موقت Admin و API برای آزادشدن فایل‌های Release، `dotnet build SmsGateway.sln -c Release -v:q` با صفر هشدار/خطا، `dotnet test SmsGateway.sln -c Release --no-build -v:q` با ۲۴/۲۴ موفق، بررسی معماری و `git diff --check` موفق شدند. سپس هر دو سرویس برای نمایش همان Trace دوباره اجرا شدند.

## TestRun محدود با کنترل پنل

پنل Admin از Central API یک Runner ایزوله را شروع می‌کند، وضعیت `STARTING/RUNNING/STOPPING/STOPPED/FAILED` و شناسه‌های پذیرش تکمیل‌شده را می‌خواند و فرمان توقف می‌دهد. Runner همان میزبان‌های تست، مشتری مصنوعی، Stream و Quorum اختصاصی، Redis موقت و شبیه‌سازهای loopback را ایجاد می‌کند. API آزمایشی سقف پنج تلاش پذیرش تک‌بخشی دارد. توقف پس از پایان کار جاری به Runner می‌رسد و اسکریپت منابع کانتینری و فرایندهای موقت را در `finally` جمع می‌کند. متن و توکن در گزارش وضعیت برگردانده نمی‌شوند.

در آزمون واقعی از `https://localhost:7212/Admin/TestLab` راه‌اندازی انجام شد؛ وضعیت `RUNNING` و پیوند پنل موقت روی ۷۲۱۴ دیده شد. دو متن مصنوعی از همان پنل موقت پذیرفته شدند: شناسه‌های ۲۰۰۲۴ و ۲۰۰۲۵، قسمت‌های ۲۰۰۷۸ و ۲۰۰۷۹. Trace هرکدام رزرو ۱۰ IRR، انتشار، SubmitResponse پذیرفته، DLR تحویل‌شده و برداشت ۱۰ را نشان داد. Runner برای هر پیام تطبیق SQL تأیید انتشار، job تسویه، مانده (پس از پیام دوم ۹۸۰) و شمار درخواست‌های شبیه‌ساز را کنترل کرد. کنترل اصلی هر دو شناسه را در فهرست تکمیل‌شده نشان داد؛ پس از Stop، وضعیت `STOPPED` شد. `docker ps -a` برای نام‌های `cycle-rabbit-*` و `cycle-redis-*` و شنونده‌های پورت‌های اختصاصی آزمون نتیجه‌ای نداشت. هیچ پیامک واقعی یا مصرف/حذف صف عملیاتی انجام نشد.

محدودیت‌ها: وضعیت TestRun فقط در حافظهٔ فرایند Central API نگه داشته می‌شود و پس از راه‌اندازی مجدد آن تاریخچهٔ اجرا در کنترل پنل باقی نمی‌ماند؛ شواهد پیام در SQL توسعه باقی می‌مانند. خرابی ناگهانی خود فرایند کنترل‌کننده در میانهٔ اجرا و پاک‌سازی پس از آن هنوز آزموده نشده است. نمودار عملکرد و عمق صف‌های RabbitMQ/Redis همچنان `NOT_AVAILABLE` هستند. این TestRun محلی جایگزین دروازه‌های تولید نیست.

## SMPP Test Lab و دریافت DLR — ۲۰۲۶-۱۲-۱۲

Central API کانال‌های SMPP نسخه‌دار را در `SmsGatewayDB.operations.SmppTestChannelVersions` نگه می‌دارد. نام کاربری، TPS، مقصد allowlist‌شده و رمز محافظت‌شده با ASP.NET Data Protection در SQL ذخیره می‌شوند؛ پاسخ فهرست کانال فقط `passwordConfigured` می‌دهد و رمز را برنمی‌گرداند. Admin فقط از Central API عبور می‌کند. API در Development، HTTPS/localhost و با توکن موقت محدودزمان فعال شد. مقصد اجرای این محیط `192.168.6.42:8084` بود و برنامهٔ Pilot نیز مقصد را به همین Simulator محدود می‌کند.

مایگریشن `20261212005000_SmppTestChannels` روی دیتابیس محلی اعمال شد. از فایل `D:/test-naderi/100.xlsx` فقط ۱۰ مقدار متنی نخست ستون `mobile` در برگهٔ اول خوانده شد؛ هیچ شماره‌ای در پاسخ API یا گزارش چاپ نشد. شناسهٔ کانال `b5652a3c-ca6d-47a8-91c0-441c11f10d73`، نسخهٔ ۱، TPS هدف ۲۰۰۰ بود. Run `d4b8bbbf-9474-4f2f-ba79-404ee1c94f4b` از API اجرا شد: SQL=۱۰، RabbitMQ Stream confirmed=۱۰، SubmitResponse accepted=۱۰، rejected=۰، DLR در صف Quorum=۱۰، DLR ذخیره‌شده در SQL=۱۰ و وضعیت `DELIVRD`=۱۰. Trace همان Run ده سطر داشت، شناسه‌های ارائه‌دهنده یکتا بودند و گیرنده‌ها به پنل برنگشتند. زمان محاسبه‌شده برای ۱۰ Submit حدود ۵ میلی‌ثانیه و نرخ لحظه‌ای گزارش‌شده ۱۹۶۲٫۲ پیام/ثانیه بود؛ این نمونهٔ کوچک ظرفیت پایدار ۲۰۰۰ TPS را اثبات نمی‌کند.

دیتابیس و جدول‌ها برای این اجرا دقیقاً چنین‌اند: `SmsGatewayDB.operations.SmppTestChannelVersions` تنظیمات نسخه‌دار کانال؛ `SmsGatewayDB.operations.SmppPilotRuns` فرادادهٔ اجرا؛ `SmsGatewayDB.operations.SmppPilotMessages` شمارهٔ گیرندهٔ واردشده از Excel، متن مصنوعی، تأیید انتشار، قصد ارسال، SubmitResponse، شناسهٔ ارائه‌دهنده و وضعیت DLR؛ `SmsGatewayDB.operations.SmppPilotReceipts` payload خام DLR، شناسهٔ رسید/ارائه‌دهنده، وضعیت تحویل و hash یکتا. شماره‌های واقعی فایل Excel در `SmppPilotMessages.Recipient` باقی می‌مانند؛ API Trace آن‌ها را نمایش نمی‌دهد. هیچ جدول مالی یا ماندهٔ مشتری تغییر نکرد و این مسیر به چرخهٔ admission/ledger عملیاتی وصل نیست.

Stream و Quorum در کانتینر موقت RabbitMQ و با نام‌های مختص Run ایجاد شدند؛ پس از اتمام فرایند کانتینر حذف شد. اثرهای تأییدشدهٔ DLR در SQL باقی هستند. صفحهٔ Admin با HTTP 200 باز شد؛ درخواست‌های MVC دارای antiforgery برای فهرست کانال، Status/Trace ده ردیفی و Drain از Admin تا API موفق شدند. Drain شناسهٔ Run موجود را نگه داشت و هیچ Submit جدیدی نداشت. JavaScript در مرورگر تعاملی اجرا نشد. ارسال فقط به Simulator مشخص‌شده انجام شد و هیچ SMS واقعی فرستاده نشد.

برای Run `2aa2a280-0546-410d-9fd8-6ca5d183ddf9`، poll دریافت‌محور قبلی با `bind_transceiver` هیچ DLR دیگری نیاورد. در ۲۰۲۶-۱۲-۱۲، بدون Submit جدید، `bind_receiver` با `bind_receiver_resp=0x80000001` و `status=0x00000000` پذیرفته شد؛ در ۶۰٬۱۵۲ میلی‌ثانیه ۱۲ EnquireLink فرستاده شد و ۱۱ پاسخ status-zero دریافت شد. پس از افزودن تطبیق شناسهٔ Provider، یک poll دیگر با `bind_transceiver` نیز با `bind_transceiver_resp=0x80000009` و `status=0x00000000` موفق شد؛ ۱۲ EnquireLink، ۱۱ پاسخ status-zero، مدت ۶۰٬۱۳۸ میلی‌ثانیه، پایان `idle_timeout`. در هیچ‌کدام `deliver_sm` دریافت نشد؛ بنابراین Quorum جدیدی منتشر نشد و SMPP ACKی ارسال نشد. شاخهٔ runtime مربوط به DLR نامنطبق به علت دریافت‌نشدن هیچ DLR در این آزمون‌ها اجرا نشد.

تطبیق واقعی SQL و Trace پس از poll دوم: هر دو ۱۰٬۰۰۰ پیام را نشان می‌دهند؛ accepted=۱۰٬۰۰۰، rejected=۰، شناسهٔ Provider یکتا=۱۰٬۰۰۰، DLR/رسید ثبت‌شده=۲۰۶، `DELIVRD`=۲۰۶، بدون DLR=۹٬۷۹۴ و دریافت/ثبت Drain=۰/۰. pending قبل و بعد=۹٬۷۹۴. Run، TPS هدف ۲۰۰۰ و شمارنده‌های Stream unchanged ماندند. فیلدهای `DlrBindMode`, `DlrBindResponseCommand`, `DlrBindStatus`, `DlrEnquireSent`, `DlrEnquireResponses`, `DlrDrainDurationMs` و `DlrDrainEndReason` در `SmsGatewayDB.operations.SmppPilotRuns` و صفحهٔ Test Lab ثبت/نمایش داده می‌شوند. Runner اکنون پیش از Quorum و ACK، شناسهٔ Provider را با مجموعهٔ Submitهای پذیرفته‌شدهٔ همان Run تطبیق می‌دهد؛ شناسهٔ نامعتبر یا متعلق به Run دیگر بدون ACK رها می‌شود. برای DLR مطابق، Quorum-confirm و سپس ثبت SQL یکتا قبل از SMPP ACK انجام می‌شود و پیام Rabbit پس از commit SQL ACK می‌شود. در این اجرا به دلیل دریافت صفر DLR، رفتار ACK و شاخهٔ شناسهٔ نامنطبق از Simulator مشاهده نشد.

این دو اتصال موفق bind و پاسخ EnquireLink، سلامت اتصال SMPP را در آن لحظه ثابت می‌کنند؛ ثابت نمی‌کنند که DLRهای باقی‌مانده هنوز در صف Simulator هستند یا قبلاً منقضی/حذف شده‌اند. سورس، پنل مدیریت، صف سمت Simulator، تنظیمات نگهداری و لاگ‌های آن در دسترس نبود. بنابراین وضعیت این ۹٬۷۹۴ مورد «از مسیرهای bind آزمایش‌شده قابل دریافت نشد؛ قابلیت بازیابی دائمی نامعلوم» است، نه «قطعاً از بین رفته». تا بررسی سمت Simulator، Submit مجدد ممنوع است. هیچ شماره یا متن پیام در گزارش چاپ نشد؛ صف عملیاتی و حساب مالی دست‌کاری نشدند.

پیگیری دسترسی مدیریتی/سورس در ۲۰۲۶-۱۲-۱۲: جست‌وجوی `192.168.6.42` در مخزن فقط تنظیم allowlist/Pilot و همین مستندات را یافت. Simulator داخل مخزن (`src/SmsGateway.ProviderSimulator`) HTTP است، فقط loopback می‌پذیرد، صف `Channel<Delivery>` حافظه‌ای دارد و callback را تا سقف تنظیم‌شده retry می‌کند؛ منبعی برای SMPP bind، DLR server-side queue، retention یا replay نیست و رفتار آن به میزبان خارجی تعمیم داده نمی‌شود.

اتصال TCP خواندنی به پورت‌های متداول انجام شد: 8084، 3389 و 5985 باز؛ 22، 80، 443، 8080، 8081، 8443، 8888، 9000، 9090، 15672، 5986 و 5900 بسته/فیلترشده. این بررسی فهرست کامل پورت‌ها نیست. `Invoke-WebRequest -Uri http://192.168.6.42:5985/wsman -Method Options` با 405 پاسخ داد و `Test-WSMan -ComputerName 192.168.6.42 -Authentication Default` بدون اعتبارنامه نتوانست هویت WinRM را بخواند. RDP/WinRM احراز هویت نشد؛ نام کاربری/رمز SMPP برای ورود به میزبان یا مدیریت استفاده نشد.

وضع SQL با `dotnet run --project tests/Manual/SmppPilot/SmppPilot.csproj -c Release --no-build -- --inspect-run 2aa2a280-0546-410d-9fd8-6ca5d183ddf9` دوباره خوانده شد: `rows=10000 streamConfirmed=10000 accepted=10000 unknown=0 receipts=206`. پرس‌وجوی aggregate فقط‌خواندنی SQL نیز نتیجه داد: rows=10000، accepted=10000، pendingDlr=9794، delivered=206 و uniqueProviderIds=10000. آخرین Drain ثبت‌شده همان Transceiver با پاسخ `0x80000009`, status صفر، ۱۲/۱۱ EnquireLink، دریافت/ثبت=۰/۰ و `idle_timeout` است. در این پیگیری هیچ اتصال SMPP جدید و هیچ Drain/Submit انجام نشد.

دسترسی لازم برای رفع مانع: اعتبارنامهٔ تأییدشدهٔ فقط‌خواندنی RDP/WinRM/کنسول یا سورس/مستندات/خروجی مدیریتی Simulator؛ به‌همراه bind mode و روش push/pull DLR، تنظیمات queue/retention/TTL و حذف، وضعیت ۹٬۷۹۴ Provider IDهای همین Run، لاگ Submit و `deliver_sm`/`deliver_sm_resp`، و روش replay محدود به DLRهای موجود. شمارهٔ گیرنده و متن پیام لازم نیست. اگر سامانه امکان export ندارد، اپراتور Simulator باید وضعیت صف و نتیجهٔ retention/replay را مستقیماً اعلام کند.

فرمان‌های اعتبارسنجی پس از تغییر: `dotnet build tests/Manual/SmppPilot/SmppPilot.csproj -c Release -v:q` و `dotnet build SmsGateway.slnx -c Release -v:q` هرکدام با صفر هشدار/خطا؛ `dotnet test SmsGateway.slnx -c Release --no-build -v:q` با ۲۴/۲۴ موفق؛ `pwsh -NoProfile -File scripts/Test-Architecture.ps1` با PASS. Drainهای دریافت‌محور از `POST /api/v1/internal/test-lab/smpp/channels/{channelId}/runs/{runId}/drain` برای همین Run با `expectedVersion=1` و هر دو `bindMode=receiver` و `bindMode=transceiver` پذیرفته شدند؛ پاسخ هرکدام receive-only بود و شمارندهٔ Submit را تغییر نداد. `git diff --check` نیز موفق بود.

آزمون‌های این پیگیری مستندات/دسترسی: `--inspect-run` و SQL aggregate فقط‌خواندنی موفق؛ probe پورت و درخواست ناشناس WinRM همان نتایج بالا داشتند. `dotnet test SmsGateway.slnx -c Release -v:q` با ۲۴/۲۴ موفق، `pwsh -NoProfile -File scripts/Test-Architecture.ps1` با PASS و `git diff --check` موفق شدند. آزمون تازه‌ای برای SMPP یا replay اجرا نشد، چون منبع/مجوز مدیریتی Simulator در دسترس نیست؛ نتیجهٔ قبلی Receiver/Transceiver در بالا حفظ شده است.

هنگام پیش‌بررسی بدون ارسال، حذف `PATHEXT` از محیط فرزند باعث resolve اشتباه Docker شد؛ Manager اکنون `PATHEXT`، `COMSPEC` و `PSModulePath` لازم را نیز به فرایند محدودشده می‌دهد. پیش‌بررسی در همان محیط Manager، RabbitMQ Streams و اتصال SQL را بدون ایجاد پیام تأیید کرد. Buildها برای Solution و Pilot هر دو با صفر هشدار/خطا موفق شدند؛ آزمون‌ها ۲۴/۲۴ و `Test-Architecture.ps1` موفق بودند.

محدودیت‌های باز: Run manager و تاریخچهٔ فرایند بعد از restart API پایدار نیست؛ مشاهدهٔ عمق صف/benchmark پایدار و چرخهٔ مالی در این Pilot وجود ندارد؛ تست UI مرورگر برای کنترل دریافت‌محور پس از اصلاح شناسهٔ Run هنوز انجام نشده است. معیارهای پذیرش Test Lab کامل نشده‌اند.

پس از تغییر نهایی، `dotnet build SmsGateway.sln -c Release -v:q` و `dotnet build tests/Manual/IisDispatch -c Release -v:q` هر دو با صفر هشدار/خطا، `dotnet test SmsGateway.sln -c Release --no-build -v:q` با ۲۴/۲۴ موفق، `pwsh -NoProfile -File scripts/Test-Architecture.ps1` و `git diff --check` موفق بودند. رگرسیون Hosted تک‌پیام با `pwsh -NoProfile -File scripts/Test-FullCycle.ps1 -TestLabParts 1 -TestLabHosted` نیز برای پذیرش ۲۰۰۲۶، برداشت ۱۰ و ماندهٔ ۹۹۰ موفق شد. سقف پنج تلاش و بازیابی پس از مرگ ناگهانی کنترل‌کننده هنوز آزمون محیطی مستقل ندارند؛ این دو مورد باز می‌مانند.
