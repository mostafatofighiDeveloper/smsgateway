# آزمون محلی TX07/TX08 دریافت DLR

## اجرا و شواهد

مایگریشن `20261211080502_DurableInboundReceipt` روی `SmsGatewayDB` توسعه اعمال شد؛ اجرای دوم هیچ مایگریشن تازه‌ای اعمال نکرد. جدول `integration.InboundReceipts` کلید یکتای `ReceiptId`، hash و payload خام، شناسهٔ حساب تأمین‌کننده، زمان UTC و حالت `PendingCorrelation` دارد. ورودی‌های خالی/بیش از ۸۱۹۲ بایت رد می‌شوند. شناسهٔ تکراری با محتوای یکسان no-op و با محتوای متعارض خطاست. زمان دریافت با دقت `datetime2(3)` پیش از مقایسه یکسان می‌شود.

ابزار `tests/Manual/DlrQuorum` صف Quorum یکتای موقت را روی RabbitMQ توسعه می‌سازد و در پایان حذف می‌کند. مسیر TX07 از کانال با publisher confirmation tracking، پیام پایدار و `mandatory=true` استفاده می‌کند. انتشار بدون مقصد `PublishException` داد و مجوز ACK به ارائه‌دهنده صادر نشد؛ انتشار صحیح پس از تأیید کارگزار ACK-eligible شد. این ابزار ACK واقعی پروتکل ارائه‌دهنده را اجرا نمی‌کند.

مصرف‌کنندهٔ TX08 با `autoAck=false` پیام را می‌گیرد و فقط پس از INSERT موفق SQL یا مشاهدهٔ همان رکورد پایدارِ تکراری، ACK کارگزار می‌دهد. آزمون‌ها موفق بودند: بستن کانال پیش از SQL، قطع اتصال آزمایشی SQL پس از تحویل، تکرار همان `ReceiptId`، رد محتوای متعارض و بستن کانال پس از commit SQL و پیش از ACK. هر بار بازپخش به یک رکورد SQL رسید؛ گزارش خام برای نبود correlation در `PendingCorrelation` ماند. هیچ SMS واقعی ارسال نشد. داده و صف مصنوعی پاک شدند.

```powershell
dotnet ef database update --project src/SmsGateway.Infrastructure --startup-project src/SmsGateway.Infrastructure
dotnet run --project tests/Manual/DlrQuorum -c Release
```

## محدودیت

RabbitMQ فقط یک گره دارد؛ Quorum Queue در اینجا تحمل خرابی گره را اثبات نمی‌کند. شبیه‌ساز هویت ارائه‌دهنده را از محیط آزمون می‌گیرد؛ endpoint احراز هویت‌شدهٔ HTTP/SMPP، ACK واقعی تأمین‌کننده، semantic dedup بر اساس قواعد شناسهٔ اپراتور، اتصال به attempt/correlation، تغییر وضعیت تحویل، اثر مالی و quarantine عملیاتی هنوز پیاده نشده‌اند. تا هنگام وجود مدرک ارتباط معتبر، هیچ وضعیت ارسال یا مالی از DLR نتیجه‌گیری نمی‌شود. آزمون قطع SQL با اتصال کلاینت غیرقابل‌دسترسی انجام شد و SQL Server واقعی متوقف نشد. این گام POC ماندگاری خام TX07/TX08 است، نه پذیرش نهایی مسیر DLR.
