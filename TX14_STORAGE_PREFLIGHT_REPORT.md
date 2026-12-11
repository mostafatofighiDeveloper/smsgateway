# پیش‌بررسی TX14 برای مالکیت ذخیره‌سازی

`StorageTransferPreflight.CheckAsync` روی یک مبدأ مشخص قفل انتشار TX02 می‌گیرد. SQL باید نشان دهد همهٔ مسیرهای پذیرش متصل به مبدأ متوقف‌اند، Outbox آن تخلیه شده و نتیجهٔ واگذاری نسل قبلی ثبت شده است. RabbitMQ پیش و پس از تطبیق باید حذف حساب قبلی، نبود اتصال قدیمی، دسترسی محدود حساب جانشین و هویت همان گره را تأیید کند.

watermark این پیش‌بررسی آخرین offset انتشار تأییدشدهٔ مبدأ است. شناسه‌های انتشار SQL باید پیوسته باشند و با آخرین شناسهٔ ناشر در RabbitMQ برابر باشند. خواندن Stream از نشانگر incarnation آغاز می‌شود. محتوای هر انتشار با نسخهٔ بازسازی‌شده از SQL مقایسه می‌شود و خواندن تا نشانگر انتهای آخرین انتشار ادامه دارد. در پایان وضعیت SQL دوباره خوانده می‌شود. نتیجه برای پیش‌بررسی همین وضعیت قابل استفاده است. انتقال به مقصد و بازکردن پذیرش به گام بعد تعلق دارند.

فرمان `dotnet run --project tests/Manual/Tx02ConnectionCut -c Release -- --tx14-preflight` روی SQL و RabbitMQ تک‌گره‌ای توسعه اجرا شد. پذیرش باز، Outbox معوق، نبود واگذاری تکمیل‌شده، watermark اشتباه و offset متفاوت میان SQL و Stream رد شدند. پس از انتقال نسل، حساب قبلی از کارگزار قطع شد و اتصال مجدد آن رد شد. با تطبیق داده‌ها، نسل ۲، شمارهٔ انتشار ۱ و offset ۱ تأیید شدند و پذیرش جدید همچنان متوقف بود.

## پیش‌بررسی مقصد

`VerifyAndSwitchAsync` با قفل انتشار هر دو مالک، هویت Stream مقصد و بایت‌های تاریخچه را در offsetهای اصلی تا نشانگر پایان تطبیق می‌دهد. watermark مصرف‌کننده باید در RabbitMQ و SQL دقیقاً برابر آخرین offset تأییدشده باشد. کنترل نهایی SQL، ظرفیت رزروشده برای تاریخچه و نبود تخصیص قبلی مقصد را هم بررسی می‌کند و مسیر و بازشدن پذیرش را در یک تراکنش ثبت می‌کند. گردش عادی نمی‌تواند این کنترل را برای مبدأ دارای سابقهٔ واگذاری دور بزند.

- `dotnet ef database update --project src/SmsGateway.Infrastructure` مایگریشن `20261211210000_StorageConsumerCheckpoints` را روی SQL توسعه اعمال کرد.
- `dotnet run --project tests/Manual/Tx02ConnectionCut -c Release --no-build -- --tx14-destination` روی SQL و RabbitMQ 4.4.1 تک‌گره‌ای اجرا شد. تاریخچهٔ ناقص یا متفاوت، watermark عقب‌ماندهٔ RabbitMQ و نبود checkpoint SQL پذیرش را متوقف نگه داشتند. با تطبیق هر دو watermark و تاریخچه، درخواست تازه پذیرفته شد.
- `dotnet run --project tests/Manual/Tx02ConnectionCut -c Release --no-build -- --sql-stream-rotation` رگرسیون گردش عادی، توقف درخواست تازه و بازپخش را تأیید کرد.
- `dotnet build SmsGateway.slnx -c Release --no-restore` با صفر خطا و هشدار موفق شد. `dotnet test SmsGateway.slnx -c Release --no-build` هر ۱۵ آزمون را گذراند.

آزمون اولیه از checkpoint مصنوعی استفاده کرد. پنجرهٔ خواندن پیش‌بررسی فعلی کمتر از ۱۰٬۰۰۰ offset است.

## ثبت اتمیک checkpoint مصرف‌کننده

`StorageJournalMaterializer.MaterializeBatchAsync` با قفل SQL مالک و تطبیق هویت Stream، حداکثر ۱۲۸ موقعیت متوالی را از watermark کارگزار می‌خواند. هر رویداد پذیرش با نسخهٔ تأییدشدهٔ SQL تطبیق داده می‌شود. کلید یکتای `EventId` در `integration.MaterializedAdmissions` تکرار اثر را مهار می‌کند. ثبت این نمای پذیرش و checkpoint هر incarnation در یک تراکنش SQL انجام می‌شود. RabbitMQ فقط پس از commit به‌روزرسانی می‌شود. پیش‌بررسی تنها checkpoint دارای مدرک ثبت آثار را می‌پذیرد. checkpoint نسخهٔ قبلی با مایگریشن به‌تنهایی معتبر نمی‌شود.

- `dotnet ef database update --project src/SmsGateway.Infrastructure --configuration Release --no-build` مایگریشن `20261211213000_StorageMaterialization` را روی SQL توسعه اعمال کرد.
- `dotnet run --project tests/Manual/Tx02ConnectionCut -c Release --no-build -- --tx14-destination` روی SQL و RabbitMQ 4.4.1 تک‌گره‌ای، قطع کنترل‌شدهٔ اتصال اختصاصی مصرف‌کننده را پس از commit اجرا کرد. SQL در offset ۱ و RabbitMQ در offset ۰ ماند و پذیرش بسته بود. مصرف‌کنندهٔ تازه offset ۱ را بازپخش کرد، زمان ثبت تنها اثر SQL ثابت ماند و watermark کارگزار به ۱ رسید. سپس پیش‌بررسی مقصد پذیرش را باز کرد.
- دستهٔ نامعتبر هیچ‌یک از دو checkpoint را جلو نبرد. `dotnet run --project tests/Manual/Tx02ConnectionCut -c Release --no-build -- --sql-stream-rotation` رگرسیون گردش عادی را گذراند.
- `dotnet build tests/Manual/Tx02ConnectionCut -c Release` و `dotnet build SmsGateway.slnx -c Release --no-restore` با صفر خطا و هشدار موفق شدند. `dotnet test SmsGateway.slnx -c Release --no-build` هر ۱۵ آزمون و `./scripts/Test-Architecture.ps1` هر شش گراف وابستگی را گذراندند. اجرای دوبارهٔ migration تغییری اعمال نکرد.

این مسیر به‌صورت فراخوانی صریح و دسته‌ای اجرا می‌شود. میزبانی خودکار، اثرهای زمان‌بندی/ارسال، بررسی append خارج از ناشر پس از نشانگر و آزمون خرابی میزبان مستقل در این مرحله پوشش ندارند. اعتبارسنجی هویت به نشانگر ابتدای Stream متکی است. اگر checkpoint قدیمیِ فاقد مدرک در RabbitMQ جلو باشد، مصرف تا تطبیق آن متوقف می‌ماند.
