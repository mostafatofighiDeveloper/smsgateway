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

## میزبانی مصرف‌کنندهٔ مقصد

Generic Host فقط با `Tx14:Enabled=true` کارگر بازیابی مقصد را ثبت می‌کند. `SourceProducer`، `SourcePreviousGeneration`، `DestinationProducer`، `DestinationIncarnation`، `DestinationGeneration` و `ConfirmedOffset` دامنه را تعیین می‌کنند. تنظیمات اتصال `Host`، `Port` (پیش‌فرض ۵۵۵۲)، `VirtualHost`، `User` و `Password` تحت `Tx14` و اتصال SQL تحت `ConnectionStrings:SmsGateway` هستند. اعتبارنامه‌ها را از پیکربندی امن بدهید.

در هر دسته، قفل هر دو مالک گرفته می‌شود. تاریخچهٔ تأییدشدهٔ مبدأ متوقف و دارای واگذاری ثبت‌شده، سقف پیکربندی را تعیین می‌کند. نسل و incarnation مقصد و شناسه و offset تک‌تک رویدادهای جابه‌جاشده بررسی می‌شوند. کارگر با رسیدن به سقف یا خطای اعتبارسنجی متوقف می‌شود. بازشدن پذیرش همچنان به پیش‌بررسی مستقل TX14 وابسته است.

- `dotnet run --project tests/Manual/Tx02ConnectionCut -c Release --no-build -- --tx14-destination` روی SQL و RabbitMQ 4.4.1 تک‌گره‌ای اجرا شد. ثبت پیش‌فرض خاموش بود. توقف میزبان حین انتظار، قفل مقصد را آزاد کرد و watermark را جلو نبرد. سقف بالاتر و incarnation اشتباه رد شدند. پس از قطع اتصال در فاصلهٔ commit و ثبت watermark، میزبان تازه تنها اثر SQL را حفظ کرد، watermark را به موقعیت تأییدشدهٔ ۱ رساند و متوقف شد. پیش‌بررسی مستقل سپس پذیرش را باز کرد.
- `dotnet run --project tests/Manual/Tx02ConnectionCut -c Release --no-build -- --sql-stream-rotation` رگرسیون گردش عادی را گذراند. `dotnet build tests/Manual/Tx02ConnectionCut -c Release` و `dotnet build SmsGateway.slnx -c Release --no-restore` با صفر هشدار و خطا موفق شدند. `dotnet test SmsGateway.slnx -c Release --no-build` هر ۱۵ آزمون و `./scripts/Test-Architecture.ps1` هر شش گراف وابستگی را گذراندند.

این کارگر برای یک بازهٔ ثابتِ انتقال است. تاریخچهٔ بازه و نشانگر پایانی باید پیش از ثبت watermark روی مقصد کپی شده باشند. در آزمون اولیه، درج داده بعد از ثبت watermark کارگزار باعث شکاف offset شد و پیش‌بررسی آن را رد کرد. سناریوی نهایی ابتدا کپی بازه را کامل کرد. پوشش دریافت پیوسته پس از cutover و توپولوژی چندمیزبانه باز است.

## محافظت انتهای تاریخچهٔ مقصد

پیش از cutover، اپراتور واردکردن تاریخچه را تمام می‌کند، تأییدهای انتشار را دریافت می‌کند، ناشر واردکننده را می‌بندد و حساب مقصد را برای همان Stream فقط‌خواندنی می‌کند. کنترل TX14 دسترسی مقصد و سایر حساب‌های vhost، نبود ناشر فعال روی مقصد و نبود اتصال غیرمجاز با پروتکل دیگر را بررسی می‌کند. هویت گره و این محدودیت‌ها پیش از کنترل انتهای تاریخچه بازبینی می‌شوند. حساب مدیریتیِ احرازشده از کنترل ACL معاف است و باید در این بازه از انتشار و تغییر مجوز خودداری کند.

پیش‌بررسی از آخرین دستهٔ دادهٔ کاربر در RabbitMQ شروع می‌کند و موقعیت آخر آن را با نشانگر پایان تطبیق می‌دهد. دادهٔ داخلی ثبت watermark به‌عنوان پیام اضافی محاسبه نمی‌شود. قفل‌های هر دو مالک تا ثبت تغییر مسیر در SQL نگه داشته می‌شوند و کنترل TX14 در این بازه مجوز نوشتن نمی‌دهد. پس از تأیید commit در SQL، بازگرداندن مجوز محدود نوشتن به مالک مقصد یک اقدام جداگانهٔ اپراتوری است. [معنای موقعیت آخر و دادهٔ ثبت offset در RabbitMQ](https://www.rabbitmq.com/docs/streams)

- `dotnet run --project tests/Manual/Tx02ConnectionCut -c Release --no-build -- --tx14-dirty-tail` روی SQL و RabbitMQ 4.4.1 تک‌گره‌ای اجرا شد. پس از تطبیق checkpointها، اپراتور آزمون یک کپی اضافی از رویداد تأییدشده را بعد از نشانگر پایانی منتشر کرد. کنترل انتهای تاریخچه cutover را رد کرد و SQL درخواست تازه را نپذیرفت. اثر پایدار و هر دو watermark ثابت ماندند.
- `dotnet run --project tests/Manual/Tx02ConnectionCut -c Release --no-build -- --tx14-destination` کنترل مثبتِ مقصد سالم و رد مقصد دارای مجوز نوشتن را پوشش داد. `dotnet run --project tests/Manual/Tx02ConnectionCut -c Release --no-build -- --sql-stream-rotation` رگرسیون گردش عادی را پوشش داد.
- `dotnet build tests/Manual/Tx02ConnectionCut -c Release` و `dotnet build SmsGateway.slnx -c Release --no-restore` با صفر خطا و هشدار موفق شدند. `dotnet test SmsGateway.slnx -c Release --no-build` هر ۱۵ آزمون و `./scripts/Test-Architecture.ps1` هر شش گراف وابستگی را گذراندند.

آزمون، append تأییدشده پیش از بررسی نهایی را پوشش می‌دهد. رقابت با اپراتور ممتاز، انتشار تأییدنشدهٔ درحال‌پرواز و خرابی روی میزبان‌های مستقل در این آزمون پوشش ندارند.

## بازگرداندن مجوز انتشار پس از commit

در cutover، SQL مسیر مقصد را همراه با مدرک پایدار درخواست مجوز به‌صورت اتمیک ثبت می‌کند. مسیر همچنان متوقف است. تراکنش بازیابی جداگانه مدرک commit را از SQL می‌خواند و نسل، incarnation، گره و مسیر فعلی را تطبیق می‌دهد. فقط پس از این مرحله، RabbitMQ می‌تواند مجوز نوشتن محدود به Stream مقصد را به حساب همان نسل بدهد. مجوز ایجاد یا تغییر منابع همچنان بسته است. پس از خواندن و تأیید مجوز و تطبیق دوبارهٔ انتهای تاریخچه، ثبت تکمیل و بازشدن پذیرش در یک تراکنش SQL انجام می‌شوند.

در صورت پاسخ نامشخص پس از cutover، `ResumeDestinationPublishingAsync` را با همان مشتری، مالک مقصد و پیکربندی Stream اجرا کنید. اگر مجوز از قبل دقیقاً اعمال شده باشد، اجرای دوباره آن را از RabbitMQ می‌خواند و درخواست تغییر دیگری نمی‌فرستد. اگر مدرک SQL پیدا نشود، جریان هیچ درخواست مجوزی صادر نمی‌کند. گردش عادی تا پایان درخواست معوق نمی‌تواند مسیر را باز کند.

- `dotnet ef database update --project src/SmsGateway.Infrastructure --configuration Release` مایگریشن `20261211220000_StorageCutoverPublisherGrants` را روی SQL توسعه اعمال کرد. اجرای دوباره با `--no-build` تغییری اعمال نکرد.
- `dotnet run --project tests/Manual/Tx02ConnectionCut -c Release --no-build -- --tx14-destination` روی SQL و RabbitMQ 4.4.1 تک‌گره‌ای، TCP محلی درخواست مدیریت را یک بار پیش از فرستادن PUT به RabbitMQ و یک بار بعد از دریافت پاسخ موفق RabbitMQ و پیش از تحویل پاسخ به درخواست‌کننده قطع کرد. در حالت اول، مجوز فقط‌خواندنی ماند. در حالت دوم، مجوز دقیق اعمال شد و SQL همچنان پذیرش را بسته نگه داشت. بازیابی بدون تکرار PUT وضعیت را تکمیل کرد، ناشر مقصد توانست در همان Stream ثبت شود و درخواست تازه پذیرفته شد.
- حالت‌های `--tx14-dirty-tail` و `--sql-stream-rotation` با همان فرمان موفق شدند. `dotnet build tests/Manual/Tx02ConnectionCut -c Release` و `dotnet build SmsGateway.slnx -c Release --no-restore` با صفر خطا و هشدار موفق شدند. `dotnet test SmsGateway.slnx -c Release --no-build` هر ۱۵ آزمون و `./scripts/Test-Architecture.ps1` هر شش گراف وابستگی را گذراندند.

آزمون به اتصال HTTP درخواست مدیریتی محدود بود. انتشار اولین Outbox پس از cutover، راه‌اندازی دوبارهٔ RabbitMQ و خرابی چندمیزبانه پوشش این آزمون نبودند.

## اولین Outbox پس از cutover

پیش از اصلاح، RabbitMQ نشر اول مقصد را تأیید کرد، ولی بازپخش در بازیابی offset با خطای شکاف متوقف شد. جست‌وجوی TX02 اکنون نشانگر انتهای تاریخچهٔ منتقل‌شده را از مدرک تکمیل cutover همان incarnation در SQL می‌گیرد. تا آن نشانگر، موقعیت‌ها باید متوالی باشند. پس از آن، اشتراک بدون فیلتر RabbitMQ می‌تواند بین دسته‌های کاربر از موقعیت‌های داخلی tracking عبور کند. بازیابی همچنان باید خود رویداد را با بایت‌های یکسان، فقط یک بار و پیش از نشانگر تأییدشدهٔ همان تلاش مشاهده کند. مسیرهای عادی شرط پیوستگی قبلی را حفظ می‌کنند. [دادهٔ ثبت offset در RabbitMQ](https://www.rabbitmq.com/docs/streams)

- `dotnet run --project tests/Manual/Tx02ConnectionCut -c Release --no-build -- --tx14-destination` روی SQL و RabbitMQ 4.4.1 تک‌گره‌ای اجرا شد. پراکسی TCP، پاسخ تأیید نخستین انتشار مقصد را قطع کرد. رویداد در RabbitMQ در offset ۵ و با شناسهٔ انتشار ۱ وجود داشت و SQL هنوز Outbox را معوق می‌دید. بین نشانگر بسته‌شدن در offset ۲ و رویداد، دو موقعیت داخلی watermark وجود داشت.
- اجرای دوباره، همان offset ۵ را در SQL ثبت کرد. شمارش مستقل تا نشانگر آزمون، یک نسخهٔ رویداد در RabbitMQ و یک مدرک انتشار در SQL نشان داد. Outbox از صف معوق خارج شد، شناسهٔ انتشار ۱ ماند و بازپخش دو واحد از بودجهٔ تلاش مصرف کرد.
- اجرای دستی با `--shared-stream-offset`، `--sql-stream-rotation` و `--tx14-dirty-tail` رگرسیون موقعیت، گردش عادی و رد تاریخچهٔ آلوده را گذراند. `dotnet build tests/Manual/Tx02ConnectionCut -c Release` و `dotnet build SmsGateway.slnx -c Release --no-restore` با صفر خطا و هشدار موفق شدند. `dotnet test SmsGateway.slnx -c Release --no-build` هر ۱۵ آزمون و `./scripts/Test-Architecture.ps1` هر شش گراف وابستگی را گذراندند.

آزمون به اولین انتشار مقصد در توسعه محدود بود. مصرف پیوستهٔ تاریخچه بعد از cutover، اثر tracking بر ظرفیت فیزیکی و آزمون خرابی چندمیزبانه باقی‌اند.

## ادامهٔ مصرف مقصد پس از cutover

برای اجرای دسته‌ای مقصد، `Tx14:Enabled=true` و `Tx14:ContinueAfterCutover=true` را همراه با نام مالک، نسل، incarnation و `ConfirmedOffset` مقصد تنظیم کنید. در این حالت مدرک تکمیل cutover و تأیید انتشار دقیق سقف در SQL لازم‌اند. رویدادهای هر دسته با شناسه و offset تأییدشدهٔ همان مالک تطبیق داده می‌شوند. گذر از موقعیت‌های داخلی tracking فقط بین دسته‌های کاربر و پس از نشانگر cutover مجاز است. موقعیتی که SQL برای آن رویداد انتظار دارد قابل رد شدن نیست.

تراکنش SQL همچنان اثر پذیرش و checkpoint را با هم ثبت می‌کند. watermark کارگزار پس از commit جلو می‌رود. کارگر حداکثر ۱۲۸ رویداد تأییدشده را در هر دسته می‌پذیرد و در سقف تعیین‌شده متوقف می‌شود. سقف از SQL اعتبارسنجی می‌شود و به صورت خودکار تغییر نمی‌کند.

- `dotnet run --project tests/Manual/Tx02ConnectionCut -c Release --no-build -- --tx14-destination` روی SQL و RabbitMQ 4.4.1 تک‌گره‌ای انجام شد. پس از قطع اتصال مصرف‌کننده بلافاصله بعد از commit، SQL روی offset ۵ و RabbitMQ روی ۱ بود. میزبان تازه offset ۵ را بازپخش کرد و زمان ثبت همان یک اثر SQL ثابت ماند. ادامه تا سقف ۹ رسید و رویداد offset ۱۱ برای اجرای بعدی باقی ماند.
- موقعیت داخلی بدون مدرک انتشار و موقعیتی که به‌طور مصنوعی در SQL به‌عنوان رویداد ثبت شده بود ولی Stream آن را تحویل نداد، هر دو رد شدند. مدرک مصنوعی در پایان آزمون به مقدار اصلی بازگردانده شد.
- حالت‌های دستی `--tx14-dirty-tail`، `--shared-stream-offset` و `--sql-stream-rotation` موفق بودند. `dotnet build tests/Manual/Tx02ConnectionCut -c Release` و `dotnet build SmsGateway.slnx -c Release --no-restore` با صفر هشدار و خطا موفق شدند. `dotnet test SmsGateway.slnx -c Release --no-build` هر ۱۵ آزمون و `./scripts/Test-Architecture.ps1` هر شش گراف وابستگی را گذراندند.

آزمون از سقف صریح و پنجرهٔ فعلی زیر ۱۰٬۰۰۰ offset استفاده کرد. آزمون انتقال دوم پس از ادامهٔ مصرف، ظرفیت فیزیکی tracking و خرابی روی میزبان‌های مستقل باقی‌اند.

## انتقال دوم از مقصد قبلی

مایگریشن `20261211223000_StorageTransferPublications` هویت و offset هر رویداد واردشده را همراه با ثبت cutover نگه می‌دارد. کلید موقعیت و قید یکتای شناسه، هر رویداد را به یک موقعیت در همان incarnation محدود می‌کنند. در انتقال بعدی، این مدرک با انتشارهای بومی مقصد قبلی ترکیب می‌شود. شمارهٔ ناشر فقط با انتشارهای بومی مقایسه می‌شود. SQL و RabbitMQ باید تا آخرین انتشار بومی materialize شده باشند و محتوای تاریخچه و انتهای Stream نیز باید منطبق باشند.

`PrepareDestinationHistoryAsync` یک برنامهٔ کپی به ترتیب offset می‌دهد. اپراتور آن را از offset صفر در Stream تازه و پیش از ثبت watermark وارد می‌کند. در موقعیت‌های داخلی tracking، نشانگرهای خنثی جای می‌گیرند تا offset واقعی رویدادها حفظ شود. پیش‌بررسی مقصد، دادهٔ واردشده را دوباره با مبدأ و مدارک SQL تطبیق می‌دهد.

- `dotnet ef database update --project src/SmsGateway.Infrastructure --configuration Release --no-build` مایگریشن را روی SQL توسعه اعمال کرد. اجرای دوم تغییری اعمال نکرد.
- `dotnet run --project tests/Manual/Tx02ConnectionCut -c Release --no-build -- --tx14-second-transfer` روی SQL و RabbitMQ 4.4.1 تک‌گره‌ای موفق شد. تاریخچه شامل یک رویداد واردشده و سه انتشار بومی در offsetهای ۱، ۵، ۹ و ۱۱ بود. جایگزینی رویداد واردشده با یک رویداد بومی رد شد و پذیرش بسته ماند.
- پس از کپی و تطبیق، پاسخ TCP درخواست مدیریتی مجوز مقصد دوم پس از اعمال آن قطع شد. درخواست تازه همچنان رد شد. بازیابی مجوز موجود را بدون PUT تکراری تأیید کرد و پذیرش را باز کرد. فهرست ثبت‌شدهٔ مقصد دوم چهار رویداد یکتا با همان offsetها داشت و زمان ثبت هر چهار اثر SQL ثابت ماند.
- حالت‌های دستی `--tx14-dirty-tail`، `--shared-stream-offset` و `--sql-stream-rotation` موفق بودند. `dotnet build tests/Manual/Tx02ConnectionCut -c Release` و `dotnet build SmsGateway.slnx -c Release --no-restore` با صفر خطا و هشدار موفق شدند. `dotnet test SmsGateway.slnx -c Release --no-build` هر ۱۵ آزمون و `./scripts/Test-Architecture.ps1` گراف هر شش پروژه را گذراندند.

انتقال‌های انجام‌شده پیش از این مایگریشن، فهرست واردات قابل استناد ندارند. انتقال دوبارهٔ چنین incarnationهایی تا بازسازی و تطبیق تاریخچه رد می‌شود. آزمون از Stream تازه، پنجرهٔ زیر ۱۰٬۰۰۰ offset و تک‌گرهٔ توسعه استفاده کرد.

## بازسازی فهرست cutover قدیمی

`ReconstructImportedHistoryAsync` با شناسهٔ مشتری، مالک مبدأ اصلی، نسل پیش از واگذاری و پیکربندی هر دو Stream اجرا می‌شود. مقصد باید مسیر فعلی مشتری و دارای مدرک cutover تکمیل‌شده باشد. SQL باید انتشارهای مبدأ، پیوند مشتری با آن‌ها و ثبت انتشار پیش از cutover را اثبات کند. برنامه، سلب اختیار مالک قدیمی، توالی انتشار مبدأ، بایت و offset رویدادها و نشانگرهای هر دو Stream را کنترل می‌کند. مبدأ قدیمی می‌تواند بعد از آخرین رویداد نشانگرهای خنثی بازپخش داشته باشد. دادهٔ دیگری در آن قسمت پذیرفته نمی‌شود.

در صورت تطبیق کامل، فهرست و مدرک بازسازی شامل incarnation مبدأ در یک تراکنش SQL ثبت می‌شوند. اگر فهرست موجود دقیقاً برابر باشد، اجرای دوباره صفر تغییر می‌دهد. فهرست ناقص یا متعارض موجود به‌طور خودکار اصلاح نمی‌شود. این عملیات وضعیت پذیرش، مجوز RabbitMQ و checkpointها را تغییر نمی‌دهد.

- `dotnet ef database update --project src/SmsGateway.Infrastructure --configuration Release --no-build` مایگریشن `20261211224500_StorageTransferHistoryRepairs` را روی SQL توسعه اعمال کرد. اجرای دوم تغییری اعمال نکرد.
- `dotnet run --project tests/Manual/Tx02ConnectionCut -c Release --no-build -- --tx14-legacy-history` روی SQL و RabbitMQ 4.4.1 تک‌گره‌ای اجرا شد. مقصد مصنوعیِ بدون نشانگر پایانی رد شد و هیچ ردیف فهرست یا بازسازی نوشته نشد. با تکمیل تاریخچه، یک ردیف با همان هویت و offset و یک مدرک بازسازی با مبدأ درست ثبت شد. اجرای دوباره صفر تغییر داشت و زمان ثبت بازسازی و اثر SQL پیام ثابت ماند. پذیرش از ابتدا تا انتهای آزمون متوقف ماند.
- حالت‌های دستی `--tx14-second-transfer`، `--tx14-dirty-tail`، `--shared-stream-offset` و `--sql-stream-rotation` موفق بودند. `dotnet build tests/Manual/Tx02ConnectionCut -c Release` و `dotnet build SmsGateway.slnx -c Release --no-restore` با صفر خطا و هشدار موفق شدند. `dotnet test SmsGateway.slnx -c Release --no-build` هر ۱۵ آزمون و `./scripts/Test-Architecture.ps1` گراف هر شش پروژه را گذراندند.

بازسازی به Streamهای باقی‌مانده، مدرک SQL cutover و انتشار ثبت‌شدهٔ همان مشتری در مبدأ اصلی نیاز دارد. cutover فاقد این شواهد، مبدأ دارای تاریخچهٔ واردشده و دادهٔ حذف‌شده با سیاست نگهداشت نیازمند رسیدگی جداگانه‌اند.

## بودجهٔ موقعیت فیزیکی مقصد

TX14 پیش از ثبت مسیر مقصد، موقعیت پایان آخرین دستهٔ پیام و شناسهٔ آخرین دستهٔ تأییدشدهٔ RabbitMQ را می‌خواند. بیشینهٔ این دو به‌علاوهٔ یک، کف مصرف موقعیت‌هاست. این کف، داده‌های واردشده، نشانگرهای انتقال و دسته‌های داخلی tracking را پوشش می‌دهد. کف مشاهده‌شده و رزروهای قبلی فقط رو به بالا تطبیق داده می‌شوند. [آمار سازوکار Stream در کلاینت .NET](https://rabbitmq.github.io/rabbitmq-stream-dotnet-client/stable/htmlsingle/index.html) و [ردیف‌های tracking در RabbitMQ](https://www.rabbitmq.com/docs/streams)

هر تلاش انتشار پس از cutover چهار موقعیت رزرو می‌کند. دو موقعیت برای پیام و نشانگر و دو موقعیت برای snapshot احتمالی tracking پیش از این دو نوشتن. هر تلاش ثبت watermark دو موقعیت رزرو می‌کند تا delta و snapshot احتمالی پوشش داده شوند. رزرو مبهم حتی پس از قطع اتصال آزاد نمی‌شود. tracking پس از cutover فقط با حفظ ظرفیت صف معوق و حاشیهٔ بازپخش مجاز است. مسیر عادی TX02 همچنان روش قبلیِ شمارش تلاش را دارد. [ساخت دستهٔ tracking در Osiris](https://github.com/rabbitmq/osiris/blob/main/src/osiris_writer.erl) و [snapshot هنگام تغییر قطعه](https://github.com/rabbitmq/osiris/blob/main/src/osiris_log.erl)

برای مقصدهای فعال قبل از این مایگریشن، TX01 درخواست تازه را تا تطبیق بودجه رد می‌کند. روال انتشار معوق این تطبیق را انجام می‌دهد. برای مقصد بدون کار معوق، `SqlStreamRelayBudget.ReconcileDestinationAsync` کف بودجه را با اعتبارنامهٔ مالک فعلی ثبت می‌کند. در صورت پر بودن بودجه، تطبیق همچنان پذیرش را متوقف نگه می‌دارد.

- `dotnet ef database update --project src/SmsGateway.Infrastructure --configuration Release --no-build` مایگریشن `20261211230000_StoragePhysicalBudget` را اعمال کرد. اجرای دوباره تغییری اعمال نکرد.
- `dotnet run --project tests/Manual/Tx02ConnectionCut -c Release --no-build -- --tx14-physical-budget` روی SQL و RabbitMQ 4.4.1 تک‌گره‌ای اجرا شد. سه موقعیت دادهٔ واردشده با احتساب tracking به پنج موقعیت فیزیکی رسید. cutover با هفت موقعیت آزاد رد شد و با هشت موقعیت آزاد، یک تلاش انتشار و یک بازپخش انجام شدند. درخواست تازهٔ دوم رد شد. پس از قطع تأیید انتشار، همان رویداد یک بار در RabbitMQ و یک بار در SQL ثبت شد. پس از رسیدن رزرو به سقف ۱۷ موقعیت، ثبت tracking و پذیرش جدید متوقف ماندند. مصرف فیزیکی مشاهده‌شده در پایان ۷ موقعیت بود.
- رگرسیون‌های `--tx14-second-transfer`، `--tx14-legacy-history`، `--sql-admission-routing`، `--sql-stream-rotation` و `--tx14-dirty-tail` موفق بودند. `dotnet build tests/Manual/Tx02ConnectionCut -c Release` و `dotnet build SmsGateway.slnx -c Release --no-restore` با صفر خطا و هشدار موفق شدند. `dotnet test SmsGateway.slnx -c Release --no-build` هر ۱۵ آزمون و `./scripts/Test-Architecture.ps1` گراف هر شش پروژه را گذراندند.

این بودجه تعداد موقعیت‌های log را در مدل تک‌گره‌ای و با ناشر و مصرف‌کنندهٔ هماهنگ محدود می‌کند. اندازهٔ بایتی، فضای آزاد دیسک، آزمایش تغییر قطعه با بار طولانی و ظرفیت توپولوژی چندمیزبانه جداگانه سنجیده می‌شوند.

## اندازه‌گیری بایتی هنگام تغییر قطعه

دو آزمون روی SQL توسعه و RabbitMQ 4.4.1 تک‌گره‌ای، با قطعهٔ ۴٬۰۹۶ بایتی و پیام مصنوعی هشت‌قسمتی اجرا شدند. آزمون نگهداشت، سقف واقعی Stream را ۱۶٬۳۸۴ بایت گذاشت. آزمون دیسک، سقف واقعی Stream را ۳۲٬۷۶۸ بایت و سهمیهٔ آزمایشی فایل‌های همان Stream را ۱۶٬۳۸۴ بایت گذاشت. فضای آزاد واقعی درایو D هم خوانده شد و بیش از ۲۳۴ میلیارد بایت بود. فشار دیسک با سهمیهٔ آزمایشی بازنمایی شد و آلارم کمبود فضای RabbitMQ فعال نشد.

در هر دو اجرا، پایشگر آزمون با بودجهٔ محافظه‌کارانهٔ ۴٬۰۹۶ بایت برای هر تلاش، پذیرش را در SQL متوقف کرد تا ظرفیت انتشار کار معوق و یک بازپخش محفوظ بماند. قطع TCP پاسخ انتشار، رویداد را در SQL معوق گذاشت. بازپخش همان offset را ثبت کرد و شناسهٔ انتشار RabbitMQ ثابت ماند. درخواست تازه رد شد و بازپخش درخواست قبلی همچنان پاسخ گرفت. اولین offset در Stream صفر ماند.

| سناریو | بایت پیش از تلاش | بایت پس از قطع پاسخ | بایت پس از بازپخش | رشد بازپخش |
|---|---:|---:|---:|---:|
| نگهداشت | ۶٬۳۴۰ | ۸٬۶۷۶ | ۸٬۸۲۲ | ۱۴۶ |
| سهمیهٔ آزمایشی دیسک | ۶٬۳۴۰ | ۸٬۶۷۶ | ۸٬۸۲۲ | ۱۴۶ |

در پایان هر سناریو، دو قطعه شامل ۷٬۷۳۴ بایت دسته‌های دادهٔ کاربر (با نشانگرها و سربار دسته)، ۱۵۹ بایت tracking در trailer، ۳۴۴ بایت دستهٔ tracking delta، ۱۴۷ بایت دستهٔ tracking snapshot، ۴۲۲ بایت index و ۱۶ بایت سربرگ قطعه بودند. اندازه‌ها طول منطقی فایل‌ها هستند و تخصیص بلوک‌های دیسک را اندازه نمی‌گیرند.

اجرای آزمون به دسترسی خواندن پوشهٔ Stream گره توسعه با متغیر `TX14_RABBIT_STREAM_DATA` نیاز دارد. فرمان‌ها `dotnet run --project tests/Manual/Tx02ConnectionCut -c Release --no-build -- --tx14-byte-retention` و `dotnet run --project tests/Manual/Tx02ConnectionCut -c Release --no-build -- --tx14-byte-disk` هستند. کنترل بایتی در ابزار آزمون، مسیر SQL را متوقف می‌کند. پایش خودکار عملیات، سنجش تحت بار هدف و اعتبارسنجی حد واقعی دیسک همچنان بازند.

تکرار هر دو سناریو اندازه‌های جدول را بازتولید کرد. حالت‌های دستی `--tx14-physical-budget` و `--sql-stream-rotation` هم موفق بودند. `dotnet build tests/Manual/Tx02ConnectionCut -c Release` و `dotnet build SmsGateway.slnx -c Release --no-restore` با صفر خطا و هشدار موفق شدند. `dotnet test SmsGateway.slnx -c Release --no-build` هر ۱۵ آزمون و `./scripts/Test-Architecture.ps1` گراف هر شش پروژه را گذراندند.

## پایش عملیاتی بایتی
پایشگر اختیاری Tx14Bytes در Generic Host، فایل‌های Stream محلی و فضای آزاد درایو را می‌خواند و نمونهٔ دارای نسل و زمان SQL ثبت می‌کند. سیاست هر incarnation در StreamByteBudgets ثبت می‌شود. TX01 زیر همان قفل بودجه، نمونهٔ کهنه، ظرفیت ناکافی و پیام بزرگ‌تر از بودجهٔ هر موقعیت را رد می‌کند. انتشار و tracking پیش از نوشتن، بودجهٔ بایتی را تراکنشی رزرو می‌کنند. با رفع فشار و نمونهٔ تازه، مسیر دوباره قابل استفاده می‌شود.

آزمون --tx14-byte-operational روی SQL و RabbitMQ توسعه موفق شد. نمونه پس از پنج ثانیه کهنه شد و پذیرش و انتشار رد شدند. فشار فضای آزاد با محدودکردن مقدار گزارش‌شده شبیه‌سازی شد. یک تلاش ۱۶٬۳۸۴ بایتی و یک بازپخش محفوظ ماندند. پس از قطع پاسخ، offset اصلی ۵ ثبت شد. tracking در فشار متوقف شد و پس از نمونهٔ تازه همراه با پذیرش از سر گرفته شد. اجرای پیشین با مسیر پوشهٔ گره موقت منقضی شد. اجرای نهایی از پوشهٔ واقعی D:/RabbitMQData/db/rabbit@DESKTOP-7O1N7EP-mnesia/stream استفاده کرد.

محدودیت این مرحله، پایش تک‌گرهٔ محلی، سیاست ثبت‌شدهٔ صریح و بودجهٔ محافظه‌کارانه است. تنظیم LimitBytes باید با سیاست واقعی نگهداشت هماهنگ شود. پرشدن واقعی دیسک و استقرار چندمیزبانه آزمون نشده‌اند. پیکربندی Tx14Bytes شامل Enabled، ProducerName، Incarnation، StreamDataRoot، LimitBytes، MinDiskFreeBytes، SlotBytes، MaxAgeSeconds، IntervalSeconds و اعتبارنامهٔ محدود کارگزار است.
dotnet build SmsGateway.slnx -c Release --no-restore با صفر خطا و هشدار، dotnet test SmsGateway.slnx -c Release --no-build با ۱۵ آزمون موفق و scripts/Test-Architecture.ps1 با شش گراف موفق اجرا شدند.

## تطبیق نگهداشت واقعی
StorageByteMonitor اکنون نوع Stream، max-length-bytes مؤثر و نبود max-age را از API مدیریتی RabbitMQ بررسی می‌کند. سیاست اعلام‌شدهٔ کارگزار باید حداقل LimitBytes ثبت‌شده در SQL را نگه دارد. پیش از بررسی، نمونهٔ قبلی نامعتبر می‌شود. در نتیجه خطای دسترسی، ناسازگاری و پاسخ ناقص تا دریافت نمونهٔ معتبر پذیرش تازه را متوقف نگه می‌دارند. میزبانی به ManagementUser و ManagementPassword در Tx14Bytes نیاز دارد.

آزمون --tx14-byte-operational با حد واقعی Stream برابر ۱٬۰۴۸٬۵۷۶ بایت و سیاست مصنوعی SQL برابر ۲٬۰۹۷٬۱۵۲ بایت، ناسازگاری را رد کرد و درخواست تازه در SQL رد شد. پس از برگرداندن سیاست ثبت‌شده به حد قابل نگهداشت و نمونه‌گیری دوباره، پذیرش و بازیابی موفق شدند. سناریوی کهنگی، فشار شبیه‌سازی‌شده و بازپخش offset ۵ نیز موفق بود. تلاش اولیه برای تزریق policy مدیریتی در محیط حاضر در effective_policy_definition ظاهر نشد و به‌عنوان آزمون موفق محسوب نشد.

dotnet build SmsGateway.slnx -c Release --no-restore با صفر خطا و هشدار، dotnet test SmsGateway.slnx -c Release --no-build با ۱۵ آزمون موفق و scripts/Test-Architecture.ps1 موفق بودند. آزمون تغییر پویای policy یا operator policy و فشار چندگره‌ای هنوز باقی است. کنترل فعلی مبتنی بر مشاهدهٔ دوره‌ای تنظیم مؤثر است.
