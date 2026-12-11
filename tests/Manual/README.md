# آزمون‌های دستی TX02

برای آزمون کم‌خطر Quorum Queue تک‌گره‌ای، `./tests/Manual/Test-LocalQuorumQueue.ps1` را با `TX02_RABBIT_USER` و `TX02_RABBIT_PASSWORD` اجرا کنید. صف آزمایشی با نام یکتا ساخته، یک پیام منتشر و خوانده، سپس در `finally` حذف می‌شود. این آزمون ناشر تأییدشده، چند replica یا دوام در خرابی گره را بررسی نمی‌کند؛ نتیجه در [TEST_RESULTS.md](/TEST_RESULTS.md) آمده است.

برای POC واقعی ماندگاری DLR در TX07/TX08، پس از اعمال migration، `dotnet run --project tests/Manual/DlrQuorum -c Release` را با `TX02_SQL_CONNECTION`، `TX02_RABBIT_USER` و `TX02_RABBIT_PASSWORD` اجرا کنید. فقط `SmsGatewayDB` توسعه پذیرفته می‌شود. این ابزار صف و رکوردهای مصنوعی را پاک می‌کند؛ [نتیجه و محدودیت](/TX07_TX08_DLR_LOCAL_REPORT.md) را بخوانید.

برای تطبیق اتمیک TX08، پس از اعمال migration `DlrCorrelationEffects`، `dotnet run --project tests/Manual/DlrCorrelation -c Release` را با همان متغیرها اجرا کنید. آزمون برای خودش قسمت و صف مصنوعی می‌سازد و در پایان سناریو پاک می‌کند. [گزارش تطبیق](/TX08_CORRELATION_REPORT.md) محدودیت اتصال به TX06 و سیاست مالی را ثبت می‌کند.

این برنامه‌ها ابزارهای توسعه‌اند و جداگانه اجرا می‌شوند.

- `Tx02LostConfirmation`: پس از append، callback را نادیده می‌گیرد و بازپخش و pending ماندن Outbox را می‌سنجد. در دیتابیس توسعه رویداد آزمایشی پایدار می‌سازد.
- همین برنامه رد شدن نام Stream ناسازگار با تولیدکننده را نیز پیش از ارسال بررسی می‌کند.
- `Tx02ProducerRace`: دو اتصال هم‌نام را با شناسه‌های خارج از ترتیب می‌فرستد تا خطر حذف پیام را نشان دهد.
- `Tx02ConnectionCut`: به کمک یک واسط TCP محلی، اتصال فرستنده را پس از رسیدن تأیید کارگزار به واسط قطع می‌کند. پس از بازپخش همان شناسه، محتوای Stream را مستقیم می‌خواند و وجود فقط یک نسخه از پیام را می‌سنجد. به RabbitMQ روی پورت محلی ۵۵۵۲ و فقط متغیرهای `TX02_RABBIT_USER` و `TX02_RABBIT_PASSWORD` نیاز دارد. یک Stream اختصاصی برای آزمون می‌سازد و در پایان آن را حذف می‌کند.
- `Tx02AllocationRace`: دو تخصیص هم‌زمان برای یک تولیدکننده را می‌سنجد؛ فقط یکی باید شناسه بگیرد. همچنین قفل انحصاری نشست تولیدکننده را بررسی می‌کند. داده‌های آزمایشی خود را پاک می‌کند.

فقط روی دیتابیس و broker توسعه اجرا شوند. `Tx02LostConfirmation` و `Tx02ProducerRace` به `TX02_STREAM`، `TX02_RABBIT_USER`، `TX02_RABBIT_PASSWORD` و `TX02_MANAGEMENT_URL` نیاز دارند. `Tx02LostConfirmation` و `Tx02AllocationRace` به `TX02_SQL_CONNECTION` هم نیاز دارند و نام جریان را از `TX02_STREAM` می‌خوانند. مقادیر را در Git ذخیره نکنید. برای خروجی و فایل موقت، `TEMP` و `TMP` را روی مسیر دلخواه در `D:` تنظیم کنید.

از ریشهٔ مخزن، هر برنامه را با `dotnet run --project tests/Manual/<name>/<name>.csproj -c Release` اجرا کنید. نتیجهٔ آزمایش را با شمار پیام قبل/بعد و وضعیت Outbox تفسیر کنید؛ callback `Confirmed` به‌تنهایی اثبات نمی‌کند پیام با شناسهٔ پایین‌تر ثبت شده است.

## قطع نشست SQL و جابه‌جایی مالک TX02

`dotnet run --project tests/Manual/Tx02ConnectionCut -c Release -- --sql-ownership`

علاوه بر اطلاعات ورود RabbitMQ، متغیر `TX02_SQL_CONNECTION` را برای دیتابیس توسعهٔ `SmsGatewayDB` تنظیم کنید. یک Submission توسعه باید از قبل وجود داشته باشد. حساب اجرا باید نشست تست را در نماهای SQL ببیند و مجوز قطع همان نشست را داشته باشد. برنامه نشست را با نام یکتای اجرا و قفل ثبت‌شده در SQL پیدا می‌کند. رکوردهای مصنوعی و Stream اختصاصی در پایان پاک می‌شوند. [مستند مجوز KILL در SQL Server](https://learn.microsoft.com/en-us/sql/t-sql/language-elements/kill-transact-sql#permissions)

آزمون بررسی می‌کند که مالک دوم پیش از قطع رد شود، پس از قطع همان شناسه را بازپخش کند و رویداد در Outbox باقی بماند. مشاهدهٔ ادامهٔ ارتباط مالک قبلی با RabbitMQ به معنی رد شرط سلب دسترسی مالک قبلی است.

برای اجرای همان سناریو با کنترل کارگزار، از `dotnet run --project tests/Manual/Tx02ConnectionCut -c Release -- --sql-ownership-fenced` استفاده کنید. این حالت به API مدیریتی RabbitMQ روی پورت محلی ۱۵۶۷۲، افزونهٔ مدیریت Streams و حساب مدیر توسعه نیاز دارد. دو حساب موقت ایجاد می‌کند و پیش از بازپخش، بسته شدن اتصال مالک قبلی و رد اتصال مجدد او را می‌سنجد. خواندن مستقیم Stream تعداد نسخه‌های پیام را بررسی می‌کند.

با همان فرمان، `--sql-ownership-interrupted` را برای آزمون قطع پس از ثبت درخواست در SQL و پیش از تغییر کارگزار اجرا کنید. `--sql-ownership-reconcile` قطع پس از تغییر کارگزار و پیش از ثبت تکمیل در SQL را شبیه‌سازی می‌کند. همهٔ حالت‌های مالکیت به مایگریشن `StreamPublisherAuthority` نیاز دارند.

حالت‌های `--sql-ownership-fenced` و `--sql-ownership-reconcile`، offset واقعی رویداد را پیش و پس از بازپخش می‌خوانند و روی رویداد مصنوعی در SQL ثبت می‌کنند. همان موقعیت دوباره پذیرفته می‌شود و offset متفاوت رد می‌شود. در پایان مدرک انتشار و رویداد آزمایشی پاک می‌شوند.
جست‌وجوی موقعیت رویداد میان پیام‌های دو تولیدکننده روی یک Stream توسعه با `dotnet run --project tests/Manual/Tx02ConnectionCut -c Release -- --shared-stream-offset` اجرا می‌شود. آزمون بازپخش و نیز رد رویداد غایب، متعارض یا تکراری را بررسی می‌کند.

فرمان `dotnet run --project tests/Manual/Tx02ConnectionCut -c Release -- --sql-operational-relay` اتصال پردازشگر به SQL و RabbitMQ توسعه را برای یک رویداد مصنوعی بررسی می‌کند. مایگریشن `PersistStreamIncarnation` را پیش از اجرا اعمال کنید. متغیرهای اتصال و شرایط محیط مانند آزمون انتقال مالکیت‌اند.

حالت `--sql-operational-relay-sql-cut` پس از append واقعی RabbitMQ، فقط اتصال تأیید SQL کلاینت آزمایشی را قطع و بازیابی Outbox با پردازشگر میزبانی‌شده را بررسی می‌کند. این حالت سرویس SQL را متوقف نمی‌کند. نتیجه و محدودیت‌ها در [گزارش بازیابی محلی](../../TX02_LOCAL_SQL_RECOVERY_REPORT.md) ثبت شده‌اند.

حالت `--sql-operational-relay-session-kill` نشست اختصاصی و غیرتجمیعی `integration.ConfirmPublication` را پس از مشاهدهٔ انتظار آن روی قفل Outbox آزمایشی با SPID و نام برنامهٔ تأییدشده قطع می‌کند. وضعیت Outbox، مدرک SQL، offset یکتای Stream و بودجهٔ هر دو تلاش بررسی می‌شود. جزئیات در [گزارش قطع نشست](/TX02_SQL_SESSION_KILL_REPORT.md) آمده است.

حالت `--sql-operational-relay-post-commit-kill` پس از commit واقعی `ConfirmPublication` و پیش از پاسخ کلاینت، فقط نشست اختصاصی آن را قطع می‌کند. مدرک و offset یکتا، Outbox منتشر و بودجهٔ ثابت پس از بازپخش را روی SQL و Stream توسعه می‌سنجد. جزئیات در [گزارش قطع پس از commit](/TX02_SQL_POST_COMMIT_KILL_REPORT.md) آمده است.

این آزمون میزبان را با مایگریشن `ScopeAndBudgetStreamRelay` نیز بررسی می‌کند. میزبان در حالت عادی غیرفعال است. برای توسعه، پس از ثبت تخصیص‌ها و بودجهٔ Stream اختصاصی، تنظیمات `Tx02__Enabled`، `Tx02__ProducerName`، `Tx02__Host`، `Tx02__User`، `Tx02__Password` و `Tx02__VirtualHost` را از محیط بدهید. `Tx02__Port` پیش‌فرض ۵۵۵۲ است. حساب باید با نسل فعال ثبت‌شده در SQL تطبیق داشته باشد.
## تخصیص اتمیک Outbox در TX01

`dotnet run --project tests/Manual/Tx02ConnectionCut -c Release -- --sql-admission-routing`

آزمون به `TX02_SQL_CONNECTION` در دیتابیس توسعه و مایگریشن `ReserveAdmissionDrainHeadroom` نیاز دارد. نبود مسیر، ظرفیت پر، بازپخش هم‌زمان و رقابت دو مشتری روی آخرین جایگاه قابل پذیرش را بررسی می‌کند. مسیرهای موقت پاک می‌شوند و سابقهٔ مالی مصنوعی برای ممیزی در دیتابیس توسعه می‌ماند. آزمون به RabbitMQ یا ارسال پیامک نیاز ندارد.

فرمان `dotnet run --project tests/Manual/Tx02ConnectionCut -c Release -- --sql-stream-rotation` تعویض مسیر دو Stream موقت را روی SQL و RabbitMQ توسعه می‌سنجد. آزمون به مایگریشن `PauseAdmissionForStreamRotation` نیاز دارد و هویت اشتباه مقصد، توقف پذیرش تازه، بازپخش درخواست قبلی و ازسرگیری پذیرش پس از تخلیه را بررسی می‌کند. مسیر موقت، حساب‌ها و Streamها پاک می‌شوند و سابقهٔ SQL مصنوعی برای ممیزی باقی می‌ماند.

گزینه‌های `--sql-stream-rotation-load` و `--sql-stream-rotation-load-short` بار ترکیبی و سه قطع TCP را با حاشیهٔ سه و دو تلاش می‌سنجند. هر دو به مایگریشن `ReserveAdmissionDrainHeadroom` نیاز دارند. جزئیات اندازه‌گیری و محدودیت‌ها در [گزارش گردش با بار](/TX02_ROTATION_LOAD_REPORT.md) آمده‌اند.
