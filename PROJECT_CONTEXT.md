# Project context

Read MASTER_PROMPT.md and AGENTS.md first. Branch: nextgen/bootstrap.
Last prior commit: d186074; current source revision is obtained with git rev-parse HEAD.
Six-project skeleton builds with SDK 10.0.103. See IMPLEMENTATION_STATUS.md for exact checks.
Next: implement pure domain send-attempt transitions with tests, then authenticated contracts and transactional persistence.
GitHub is the shared source at home and work; detailed Persian commits and push after every commit.
No live SMS, production changes or real financial execution. No external dependencies selected yet.

Latest increment: SendAttempt domain transitions with 8 passing xUnit cases. Prior revision d73771e. Next: persist stable attempt/result identities with transactional concurrency, and implement admission/receipt contracts. Domain rules alone never authorize provider network sends.

Development database SmsGatewayDB now exists and is ONLINE. No business tables yet. Follow IMPLEMENTATION_CHECKLIST.md as the persistent master checklist. Local connection credentials are never committed. Next: logical schema and transaction contracts.

Legacy reference now available locally in sms-platform-master. See LEGACY_AUDIT.md. Earlier notes about unavailable source describe the original snapshot.

Schema design baseline: DATABASE_DESIGN.md and TRANSACTION_CONTRACTS.md. Legacy is a compatibility reference. Next: map remaining relations and implement acceptance-side constraints in a development migration.

AdmissionOutbox is applied on development SQL. Next wire TX01 application orchestration, hash/claim replay semantics and reservations, then TX02 publication and journal confirmation.

TX01 SQL core runs through messaging.Admit. Next wire authenticated input, canonical hashing, trusted pricing and ledger integration, with concurrent and ambiguous-commit tests before enabling acceptance.

TX02 ordering risk recorded in TX02_ORDERING.md. Do not wire RabbitMQ Streams until publishing ID allocation and single-producer send order are coupled and fault-tested.

The local TCP reset and same-ID replay test passes in `tests/Manual/Tx02ConnectionCut`. Its SQL ownership mode confirmed that the replacement can take the SQL lock and replay the pending event while the previous publisher still has broker access. Fencing before ownership transfer remains a TX02 release gate.

The fenced mode of that test passes on single-node development RabbitMQ. An external operator revokes the old dedicated account and verifies that its connections are gone before authorizing the next generation. SQL records the generation and broker node, keeps uncertain operations pending, and supports operator reconciliation against broker evidence. The operational TX02 relay still needs journal integration and checks against this authority record.

TX02 has an explicitly enabled Generic Host worker and SQL-owned Outbox assignments and per-incarnation capacity budgets. The development scenario verifies scoped selection, replay and safe stop. Automatic assignment and stream rotation remain open.

TX01 now routes an authenticated customer via integration.AdmissionPublisherRoutes and commits the owner assignment with credit reservation and Outbox. New requests require a usable route. Existing claims replay without a new route check.

TX14 now has a bounded, explicitly invoked Stream materializer. The SQL admission projection and incarnation checkpoint share a transaction. Development RabbitMQ replay recovered broker tracking after a post-commit disconnect. The report and next task are in TX14_STORAGE_PREFLIGHT_REPORT.md and NEXT_TASK.md.

The TX14 transfer materializer can run as an opt-in Generic Host worker for one confirmed range. The API registration ships disabled. Cutover still requires independent TX14 preflight.

TX14 now verifies the destination write fence and last user offset before changing the SQL route. The operator keeps that fence in place through cutover and releases the scoped write permission after confirming the SQL commit.

The TX14 cutover now records a pending grant in SQL. The recovery operation verifies that commit, checks the broker's exact grant and resumes admission. Use ResumeDestinationPublishingAsync for an interrupted grant after SQL cutover.

The first destination Outbox replay now resolves its original RabbitMQ offset across tracking positions beyond the committed TX14 barrier. Continuous consumer catch-up after cutover remains open.

TX14 supports bounded, opt-in post-cutover catch-up to an explicitly configured confirmed ceiling. Development replay recovered broker tracking after a post-commit disconnect without duplicating the durable effect.

TX14 can transfer a prior destination using its persisted import history and confirmed native publications. The destination copy plan preserves event offsets. Legacy cutovers missing import history require verified reconstruction.

Legacy TX14 import reconstruction requires the original fenced journal, a completed SQL cutover and the matching destination prefix. The operation records provenance with the manifest and leaves admission and consumer tracking unchanged.

TX14 budgets account for physical Stream positions, imported markers and consumer tracking. Admission waits for an observed budget on older destinations and preserves the configured replay allowance.

The TX14 development harness now measures logical Osiris file bytes across rollover and tests SQL pause and replay under a real retention setting and a simulated disk quota. Operational byte-based admission control remains open.
TX14Bytes hosts local byte observations. SQL rejects stale capacity and retains drain/replay headroom. See TX14_STORAGE_PREFLIGHT_REPORT.md.
Tx14Bytes now needs management read access and validates effective retention. Incompatible samples invalidate admission capacity until a valid refresh.

## SMPP Test Lab — وضعیت ۲۰۲۶-۱۲-۱۲

Central API/Admin now manage versioned SMPP test channels and a one-time XLSX pilot capped at 10 recipients, plus receive-only DLR polling for an existing pilot run. The verified 10-row run is `d4b8bbbf-9474-4f2f-ba79-404ee1c94f4b`: 10 Stream confirms, 10 accepted SubmitResponses and 10 `DELIVRD` receipts stored in local `SmsGatewayDB`. Channel configuration and protected password are in `operations.SmppTestChannelVersions`; rows, recipients and DLR evidence are in `operations.SmppPilotRuns`, `SmppPilotMessages`, and `SmppPilotReceipts`. No production ledger was changed and no real SMS was sent.

Unfinished: legacy run `2aa2a280-0546-410d-9fd8-6ca5d183ddf9` still has 9,794 accepted messages without DLR. Both Receiver and Transceiver receive-only polls returned zero; do not resend. This turn's source review found only the repository's unrelated HTTP/loopback simulator; a limited port probe found 8084 (SMPP), 3389 and 5985 reachable, but no host-admin credentials or remote simulator source/docs are available. Obtain authorized read-only simulator access or an export of queue state, retention and replay behavior before further DLR reconciliation. See DEVELOPMENT.md and IMPLEMENTATION_STATUS.md for evidence and exact requirements.

در محیط کار، سه شبیه‌ساز محلی IIS با SQL و RabbitMQ برای آزمون TX05 تا TX08 تأیید شدند. [گزارش اجرا](IIS_DISPATCH_E2E_REPORT.md)

در TX03، با تنظیم هم‌زمان DispatchScheduling:Redis و DispatchScheduling:ProviderTps، صف شناسه‌های آماده به تفکیک مشتری، مالک، epoch و حساب ارائه‌دهنده از SQL بازسازی می‌شود. مجوزهای یک حساب بین مشتریان مشترک‌اند. [راهنمای اجرا](DEVELOPMENT.md)

آزمون یکپارچهٔ محلی از پذیرش تا بازگشت اعتبار با [Test-FullCycle.ps1](scripts/Test-FullCycle.ps1) اجرا می‌شود. شرایط اجرا در DEVELOPMENT.md و شواهد در IMPLEMENTATION_STATUS.md ثبت شده است.

## مسیریابی شبیه‌ساز در توسعه

Test Lab دارای TestRun محلی محدود با کنترل Start/Status/Stop از Admin و Central API است. هر اجرا مشتری مصنوعی و صف‌های اختصاصی می‌سازد و پس از توقف منابع موقت را جمع می‌کند. شواهد دو پیام و محدودیت‌های بازیابی در IMPLEMENTATION_STATUS.md ثبت شده‌اند؛ این مسیر برای تولید فعال نیست.

در DispatchScheduling با Enabled=true و Redis، آرایهٔ Scopes شامل CustomerId، OwnerId و Epoch منطبق با مالک SQL و آرایهٔ Routes شامل Id، Name، Endpoint، Token، Customers، Capacity، Tps، Priority و CostMinor را در تنظیمات محلی تعریف کنید. Token محرمانه است. فقط آدرس loopback با مسیر /submit مجاز است. Customers فهرست مجاز شناسه‌های سراسری مشتری در SQL است. هر حساب در یک میزبان یک بار تعریف می‌شود. بدون Routes مسیر تک‌حساب قبلی برقرار است.

پس از تأیید انتشار و رسیدن موعد، فقط حساب‌های مجاز با نام مطابق /stats و ظرفیت آزاد بررسی می‌شوند. عدد اولویت کمتر، سپس هزینهٔ کمتر در واحد یکسان، ظرفیت آزاد بیشتر و شناسهٔ کمتر برنده است. نبود مجوز TPS مشترک Redis انتخاب بعدی را فعال می‌کند. ظرفیت از remaining و سقف هم‌زمانی محلی برآورد می‌شود. انتخاب جایگزین پیش از claim است. پس از ثبت قصد ارسال، نتیجهٔ مبهم نیازمند تطبیق است. هزینهٔ مسیر قیمت رزروشدهٔ مشتری را تغییر نمی‌دهد.

### آزمون بار محلی HostedService

در PowerShell 7.4 از ریشهٔ مخزن `./scripts/Test-FullCycle.ps1 -HostedLoad` را اجرا کنید. آزمون به SQL محلی، Docker و سه سایت اختصاصی شبیه‌ساز IIS نیاز دارد. در طول آزمون مصرف‌کنندهٔ دیگری به این سایت‌ها وصل نباشد. اسکریپت تنظیمات موقت سه سایت را تغییر می‌دهد، سایت سوم را موقتاً آفلاین می‌کند و در پایان تنظیمات و کانتینرهای موقت را جمع می‌کند. داده‌های مصنوعی SQL برای بررسی باقی می‌مانند. در صورت قطع اجباری، پیش از تکرار، وضعیت سایت‌ها و فایل‌های موقت را بررسی کنید.

پذیرش و انتشار ۱۰ پیام به ترتیب انجام می‌شود. در هر سه نوبت، ۱۰ مشتری موعد یکسان دارند. آزمون از AddDispatchScheduling و سرویس میزبانی‌شده استفاده می‌کند. فهرست Customers هنگام رتبه‌بندی و دوباره پیش از claim از IConfiguration خوانده می‌شود. تغییر مجوز برای انتخاب‌های بعدی است و ارسال آغازشده را لغو نمی‌کند. برای تغییر سایر مشخصات مسیر سرویس را راه‌اندازی مجدد کنید. هر حساب در یک میزبان از بازبینی ظرفیت تا پایان submit فقط یک درخواست هم‌زمان دارد. این محدودیت محافظه‌کارانه می‌تواند نرخ مسیرهای کند را کاهش دهد.
