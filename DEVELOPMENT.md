# Development

Requires .NET SDK 10.0.103 and PowerShell.

### Redis scheduling with local IIS simulators

For an enabled DispatchScheduling worker, set DispatchScheduling__Redis=127.0.0.1:6379 and DispatchScheduling__ProviderTps=12 together. Use the same Redis database, numeric account ID and limit for every worker sharing an account. Match the simulator limits (12, 8 and 4 respectively). Omit both keys for the existing SQL-only mode. Redis mode stops issuing new permits on disconnect. An already authorized attempt may finish.

Each poll replaces the next BatchSize eligible IDs (1–100) in SQL order. SQL remains authoritative for confirmation, ownership, scheduling, expiry, cancellation and attempts. Redis atomically pops one ID per permit in a rolling second using Redis time. Missing rate history imposes a one-second wait. A lost pop before claim is recovered on the next poll. An outstanding claim must expire first. Use a dedicated Redis with no eviction. TPS caps permit grants, not measured network throughput.

Run `pwsh -NoProfile -File scripts/Test-RedisDispatch.ps1` with PowerShell 7.4+, Docker, the local development SQL configuration and three idle IIS simulators. The script starts its own disposable Redis on loopback port 16379, verifies active clients, kills and restarts only that container, and removes it afterwards. Synthetic SQL records remain for inspection. Simulated random failures can produce Ambiguous and fail the acceptance assertion. Inspect the result before running a new fixture. Never retry an ambiguous attempt.

    dotnet build SmsGateway.slnx --configuration Release
    pwsh -File scripts/Test-Architecture.ps1
    dotnet run --project src/SmsGateway.Api

API readiness intentionally returns 503 until the durable admission route is configured. The Test Lab section below describes the read-only local status page; it does not enable message submission from Admin.

For another computer, clone the repository and switch to nextgen/bootstrap. Before work use git pull --ff-only; after a detailed Persian commit use git push. Resolve diverged history deliberately; do not force-push shared work.

Development SQL configuration is stored locally in src/SmsGateway.Api/appsettings.Development.json under ConnectionStrings:SmsGateway. This file is gitignored and must be configured separately on each computer. ASP.NET Core loads it in the Development environment. Encrypt=True; local certificate trust was explicitly authorized. Never commit credentials.

For manual EF migrations, set the process-only SMSGATEWAY_MIGRATION_CONNECTION from the ignored local configuration. Verify the catalog is SmsGatewayDB and run dotnet ef database update --project src/SmsGateway.Infrastructure. Clear the variable afterward. API startup does not apply migrations.

TX01 internal ingress uses HTTPS POST /api/v1/internal/admissions with Authorization Bearer and Idempotency-Key headers. Configure Admission:TrustedClient locally: Sha256 (64 hexadecimal digits of the SHA-256 of a randomly generated 64-character token), ExpiresAt (ISO 8601), CustomerId, Scope, Currency, UnitPriceMinor and PolicyVersionId. The client sends an E.164 recipient and an ordered array of parts with encoding (0 or 8) and hex payload. This trusted adapter route expects upstream sender authorization and content checks. HTTP 200 returns the submission ID and pending_publication. Retry an uncertain outcome with the same key and payload. The SQL principal needs execute permission on messaging.Admit.

### Single-submission integration test

Run `pwsh -NoProfile -File scripts/Test-FullCycle.ps1` from the repository with PowerShell 7.4+, .NET 10.0.103, a localhost development HTTPS certificate, local .\MainServer/SmsGatewayDB and Docker. Use idle IIS simulator sites in the default D:\SmsGateway\ProviderSimulator layout. Reserve loopback ports 5180, 15552, 15673 and 16380. The script starts disposable RabbitMQ and Redis containers and briefly takes each simulator offline to apply temporary appsettings.Production.json overrides. The first two sites deliver and the third reports failure. Existing override files block creation. The runner removes its overrides and containers on exit. After a forced interruption inspect those files, app_offline.htm and cycle-* containers before reuse. SQL fixtures remain for audit. Only synthetic identifiers go to loopback simulators. The default IisDispatch mode still runs independently.

### آزمایشگاه زندهٔ محلی (نسخهٔ پایه)

در Visual Studio یا با `dotnet run`، API روی `https://localhost:7211` و Admin روی `https://localhost:7212` اجرا می‌شوند. مسیر `/Admin/TestLab` فقط در Development و روی HTTPS/localhost باز است. Admin فقط از endpoint داخلی Central API استفاده می‌کند و اتصال مستقیمی به SQL، Redis یا RabbitMQ ندارد. صفحه هر ۱۰ ثانیه نمونه‌برداری خواندنی انجام می‌دهد؛ درخواست صف‌ها را مصرف، تأیید، پاک یا تغییر نمی‌دهد.

برای فعال‌کردن endpoint در همان نشست توسعه، API به مقادیر محلی زیر نیاز دارد: `TestLab__Enabled=true`، `TestLab__TrustedClient__Sha256` (SHA-256 توکن تصادفی ۶۴رقمی که در صفحه وارد می‌شود)، و `TestLab__TrustedClient__ExpiresAt` (زمان انقضای ISO 8601). برای Redis، `TestLab__Redis` یا `DispatchScheduling__Redis` خوانده می‌شود. SQL از `ConnectionStrings:SmsGateway` فعلی استفاده می‌کند. اتصال RabbitMQ از `TestLab__Rabbit__Enabled/Host/Port/VirtualHost/User/Password` یا تنظیمات فعال `DlrProcessing` گرفته می‌شود. هیچ‌یک از رمزها یا توکن‌ها را در فایل ردیابی‌شده، مستندات یا commit قرار ندهید.

صفحه شمارنده‌های واقعی SQL را نشان می‌دهد. شبیه‌سازها از `DispatchScheduling:Routes` یا فهرست محلی `TestLab:Simulators` با عناصر `{Name, Endpoint, Tps, Priority}` خوانده می‌شوند؛ Endpoint باید loopback باشد و `/stats` با GET بررسی می‌شود. در این فهرست فقط نام، آدرس و حد TPS لازم است؛ برای مشاهدهٔ آمار توکن ارسال لازم نیست. نتیجهٔ «NOT_CONFIGURED»، «UNAVAILABLE» یا «NOT_IMPLEMENTED» مدرک اتصال/قابلیت نیست. عمق صف RabbitMQ/Redis، Test Run و نمودارهای عملکرد هنوز پیاده‌سازی نشده‌اند. مدیریت Simulator و ردیابی پذیرش مصنوعی در بخش‌های بعد آمده‌اند. برای آن‌ها عدد ساختگی تولید نمی‌شود؛ معیار پذیرش نسخهٔ پایه تا فراهم‌شدن APIهای خواندنی/عملیاتی امن و آزمون محیطی باز است.
### مدیریت نسخه‌دار Simulator در Test Lab

مایگریشن `20261212004000_TestLabSimulatorVersions` را روی SQL توسعه اعمال کنید. در صفحهٔ `/Admin/TestLab` با توکن Test Lab فهرست مدیریت را باز کنید. آدرس HTTP از نوع loopback و پورت ۱۰۲۴ تا ۶۵۵۳۵ است. هر آدرس ثابت است و Clone آدرس تازه می‌خواهد. کلید ارسال میزبان باید فقط در تنظیمات محلی API در `TestLab:Simulators:<index>:Token` و مقدار hash آن در تنظیمات Simulator باشد. کنترل runtime با `Simulator:EnableTestLabControl=true` فعال می‌شود. در آن حالت فرایند بعد از راه‌اندازی در حالت Stopped است و با Start یا Stop از پنل آخرین نسخه دوباره اعمال می‌شود. Start و Stop پذیرش Simulator را کنترل می‌کنند. Drain تا پایان تحویل‌های پذیرفته‌شده ورودی تازه را می‌بندد. وضعیت اعمال نسخه از وضعیت ثبت‌شدهٔ SQL جدا نمایش داده می‌شود.

آزمون محلی پس از Build و مایگریشن با `pwsh -NoProfile -File scripts/Test-TestLabSimulators.ps1` اجرا می‌شود. پورت‌های ۷۲۱۳، ۷۲۱۴ و دو پورت Simulator لازم‌اند. برای تکرار آزمون از `-FirstPort` با دو پورت جدید استفاده کنید، چون سطرهای آزمایشی برای ممیزی در SQL باقی می‌مانند. سه IIS موجود از `/stats` خوانده می‌شوند و فرآیندهای موقت آزمون پس از پایان بسته می‌شوند. برای کنترل سه IIS، نسخهٔ دارای مسیر کنترل را با حفظ تنظیمات محلی منتشر و گزینهٔ کنترل را برای هر سایت فعال کنید.
برای انتشار کنترل روی سه IIS محلی فعلی، `pwsh -NoProfile -File scripts/Update-IisTestLabSimulators.ps1` را روی سایت‌های بدون کار معوق اجرا کنید. این فرمان باینری قبلی را در پوشهٔ موقت انتشار نگه می‌دارد، سایت را با `app_offline.htm` بازنشانی می‌کند و تنها گزینهٔ کنترل را در `appsettings.Production.json` جدید قرار می‌دهد. وجود فایل override قبلی اجرای اسکریپت انتشار اولیه را متوقف می‌کند. مسیر `appsettings.json` و تنظیمات IIS حفظ می‌شوند. بعد از هر بازنشانی، Start در پنل آخرین نسخه را دوباره اعمال می‌کند.

برای بررسی سه IIS و Drain با صف غیرخالی، `pwsh -NoProfile -File scripts/Test-TestLabSimulators.ps1 -FirstPort 5205 -ManageIis -TestBusyDrain` را با دو پورت Simulator ایزوله و استفاده‌نشده اجرا کنید. آزمون سه IIS را به Running برمی‌گرداند. تنها Submit در پورت ایزوله و با شناسهٔ مصنوعی انجام می‌شود.
### ارسال مصنوعی و ردیابی از Test Lab

پذیرش پیام آزمایشگاه پیش‌فرض خاموش است. در Central API توسعه روی HTTPS/localhost، `TestLab:Enabled` و `TestLab:Messages:Enabled` را فعال کنید. در `TestLab:Messages` شناسهٔ مشتری مصنوعی اختصاصی، `Scope=test-lab`، `Currency`، `UnitPriceMinor` و `PolicyVersionId` را تنظیم کنید. مشتری نباید همان مشتری مسیر عادی پذیرش باشد. SQL محلی `.\MainServer/SmsGatewayDB` لازم است. برای همان مشتری، مجوز فرستندهٔ `Cycle`، رضایت مقصد ثابت آزمایشی `+12025550123`، اعتبار مصنوعی، مسیر Outbox و مالک dispatch لازم‌اند. از ساختار seed در `tests/Manual/IisDispatch/FullCycle.cs` استفاده کنید.

برای اجرای مداوم، `DispatchScheduling` را در حالت تک Simulator و با CustomerId یکسان فعال کنید. آدرس `/submit` باید روی IP عددی loopback باشد. انتشار Outbox، مسیر DLR و تسویه نیز باید برای همان منابع توسعه آماده باشند. اثری که هنوز در SQL ثبت نشده در جدول Trace نمایش داده نمی‌شود. سقف هر پذیرش سه قسمت و سقف درخواست هر فرایند API شش بار در دقیقه است. پنل برای تکرار همان درخواست در همان صفحه، کلید قبلی را حفظ می‌کند.

بعد از `dotnet build SmsGateway.sln -c Release -v:q`، دو حالت `pwsh -NoProfile -File scripts/Test-FullCycle.ps1 -TestLabParts 1` و `pwsh -NoProfile -File scripts/Test-FullCycle.ps1 -TestLabParts 3` را جداگانه اجرا کنید. در این حالت‌ها IIS موجود تغییری نمی‌کند. Runner شبیه‌سازهای ۵۲۲۱ تا ۵۲۲۳ و ورودی DLR روی ۵۲۲۴ و دو میزبان HTTPS روی ۷۲۱۳ و ۷۲۱۴ را به کار می‌گیرد. کانتینرهای موقت از پورت‌های ۱۵۵۵۲، ۱۵۶۷۳ و ۱۶۳۸۰ استفاده می‌کنند. انتشار، scheduler و تسویه در Runner از اجزای واقعی پروژه به‌صورت مرحله‌ای اجرا می‌شوند. دادهٔ مصنوعی SQL برای ممیزی باقی می‌ماند.
برای اجرای چرخه با HostedServiceها، همان فرمان را با `-TestLabHosted` و یکی از `-TestLabParts 1` یا `-TestLabParts 3` اجرا کنید. در این حالت TX02، زمان‌بندی با Redis، DLR و تسویه در میزبان‌های تست فعال‌اند. هر اجرا مشتری، Stream، صف Quorum و اعتبار مصنوعی جدا دارد و فقط به شبیه‌ساز ۵۲۲۱ ارسال می‌کند. آزمون پس از ثبت شواهد در پنل، تأیید انتشار، تکمیل job تسویه و ماندهٔ اعتبار را در SQL تطبیق می‌دهد. گزینهٔ `Settlement:CustomerId` برداشت خودکار میزبان آزمون را به مشتری مصنوعی مقید می‌کند. `Tx02:UseLoopbackAddressResolver` برای broker موقت روی پورت منتشرشده فعال است و فقط IP عددی loopback می‌پذیرد. سیاست موقت تسویه پس از آزمون غیرفعال می‌شود و شواهد مالی مصنوعی برای ممیزی باقی می‌ماند.

### کانال SMPP و دریافت DLR در Test Lab

این قابلیت فقط برای Development است. Central API را با HTTPS/localhost و تنظیمات موقت `TestLab:Enabled=true`، `TestLab:Smpp:Enabled=true`، `TestLab:Smpp:AllowedEndpoints:0=192.168.6.42:8084` و توکن trusted دارای انقضا اجرا کنید. در UI فقط endpoint دقیق allowlist پذیرفته می‌شود؛ Pilot نیز مقصد را در کد به Simulator `192.168.6.42:8084` محدود می‌کند. برای سرور دیگر، ابتدا کد و آزمون ایمنی را بازبینی کنید؛ allowlist به‌تنهایی مسیر SMS واقعی را مجاز نمی‌کند. هیچ رمز SMPP یا توکن را در appsettings ردیابی‌شده یا مستندات ننویسید.

مایگریشن `20261212005000_SmppTestChannels` را پس از بررسی migrationهای pending روی SQL توسعه اعمال کنید. در صفحهٔ `/Admin/TestLab` کانال را بسازید؛ نام کاربری، رمز و TPS در SQL نسخه‌دار ذخیره می‌شوند و رمز با ASP.NET Data Protection محافظت می‌شود. رمز در پاسخ API یا Trace نمایش داده نمی‌شود. کلید Data Protection به‌طور پیش‌فرض محلی و وابسته به کاربر/ماشین است؛ اگر فقط دیتابیس به رایانهٔ دیگری منتقل شود، رمز محافظت‌شده قابل‌رمزگشایی آنجا نیست و کانال باید با key ring امن مشترک پیکربندی یا رمز در آن میزبان دوباره ثبت شود.

فرم Excel فقط فایل `.xlsx` تا ۲ MiB می‌پذیرد، برگهٔ اول و سرستون متنی `mobile` را می‌خواند، صفرهای ابتدایی را حفظ می‌کند و دقیقاً ۱۰ ردیف قابل‌استفادهٔ اول را وارد یک Run می‌کند. اجرا یک Stream و یک صف Quorum DLR اختصاصی در RabbitMQ محلی موقت می‌سازد. تا تأیید انتشار، پیام در SQL نوشته می‌شود؛ DLR پس از publisher-confirm صف Quorum، در SQL ذخیره می‌شود و بعد از آن به SMPP ACK داده می‌شود. کانتینر بعد از اجرا حذف می‌شود، اما شواهد SQL باقی می‌مانند.

برای بررسی Runner بدون ارسال، `pwsh -NoProfile -File scripts/Test-SmppPilot.ps1 -Preflight` را اجرا کنید. برای DLRهای قبلاً پذیرفته‌شده، Run ID را در فرم «فقط دریافت و ثبت DLRهای باقی‌مانده» وارد کنید؛ این مسیر فقط به Run موجود در `SmsGatewayDB.operations.SmppPilotRuns` متصل می‌شود، پیام جدید Submit نمی‌کند، و DLRهای پایدارنشده را ACK نمی‌کند. نتیجه را در SQL و Trace ببینید.

جدول‌های محلی: `SmsGatewayDB.operations.SmppTestChannelVersions` تنظیمات و تاریخچهٔ کانال؛ `SmsGatewayDB.operations.SmppPilotRuns` فرادادهٔ Run؛ `SmsGatewayDB.operations.SmppPilotMessages` گیرنده‌های Excel و وضعیت هر پیام؛ `SmsGatewayDB.operations.SmppPilotReceipts` payload و وضعیت DLR و hash یکتا. `SmppPilotMessages.Recipient` شامل شماره‌های فایل اصلی است و دادهٔ حساس می‌ماند؛ API به پنل گیرنده‌ها را برنمی‌گرداند. این مسیر اعتبار مشتری، دفترکل، تسویهٔ مالی یا HostedService تولیدی را اجرا نمی‌کند.

اجرای تأییدشدهٔ محلی: Run `d4b8bbbf-9474-4f2f-ba79-404ee1c94f4b`، ۱۰/۱۰ Submit accepted، ۱۰ DLR ثبت و ۱۰ `DELIVRD`، TPS هدف ۲۰۰۰. نرخ ۱۹۶۲٫۲ برای فقط ۱۰ Submit و حدود ۵ms مشاهده شد؛ آن را مدرک ظرفیت پایدار ۲۰۰۰ TPS ندانید. در Run ده‌هزارتایی `2aa2a280-0546-410d-9fd8-6ca5d183ddf9`، دریافت مجدد شصت‌ثانیه‌ای صفر DLR داد و ۹۷۹۴ پیام هنوز pending هستند. برای آن‌ها Submit را تکرار نکنید؛ ابتدا رفتار نگهداری و تحویل DLR را در Simulator بررسی کنید.
