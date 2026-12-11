# نتایج آزمون محلی V5

## ۱۱ دسامبر ۲۰۲۶

آزمون هم‌زمانی TX09 و TX10، حفظ رزرو مبهم و بازپخش برداشت روی SQL توسعه موفق شد. [گزارش برداشت](TX09_CAPTURE_REPORT.md).

هر سه بستهٔ شبیه‌ساز روی Kestrel و سپس روی IIS، بازپخش درخواست، تأیید DLR و ثبت SQL را گذراندند. [گزارش شبیه‌ساز](PROVIDER_SIMULATOR_REPORT.md).

آزمون انتهابه‌انتها با سه سایت IIS، intent پایدار، پذیرش TX06، گذار همان DLR از PendingCorrelation به Linked و بازپخش بدون درخواست HTTP یا اثر SQL اضافه را تأیید کرد. [گزارش ارسال و DLR](IIS_DISPATCH_E2E_REPORT.md).

چهار رقابت TX12 با claim و intent روی SQL توسعه موفق شدند. چهار آزادسازی TX10، هشت سطر دفتر کل متوازن و اعتبار نهایی ۹۸ ثبت شد. [گزارش لغو](TX12_TX10_CANCELLATION_REPORT.md).

آزمون SQL توسعه برای TX04/TX05 و رگرسیون RabbitMQ DLR موفق شدند. بازپخش نتیجهٔ مبهم با یک بار فراخوانی شبیه‌ساز به همان نتیجهٔ پایدار رسید. [گزارش TX04/TX05](TX04_TX05_DISPATCH_REPORT.md).

مسیر TX06/TX08 با شبیه‌ساز HTTP، SQL و RabbitMQ تک‌گره‌ای موفق شد. هویت نامعتبر، ACK پس از تأیید، انتشار بدون مسیر، قطع مصرف‌کننده پس از commit و بازپخش بدون intent مالی تکراری بررسی شدند. [گزارش اجرا](TX06_TX08_HOSTING_REPORT.md).

POC تازهٔ TX07/TX08 پس از اعمال مایگریشن `DurableInboundReceipt` روی SQL توسعه موفق شد: انتشار بدون مقصد رد شد، انتشار دارای مقصد تأیید شد، قطع مصرف‌کننده و اتصال SQL بدون ACK کارگزار بازیابی شدند، تکرار همان ReceiptId یک رکورد SQL گذاشت و قطع پس از commit و پیش از ACK نیز بدون اثر تکراری بازیابی شد. جزئیات در [TX07_TX08_DLR_LOCAL_REPORT.md](/TX07_TX08_DLR_LOCAL_REPORT.md) آمده است.

آزمون تطبیق TX08 با migration `DlrCorrelationEffects` نیز موفق شد: DLR زودرس pending، تطبیق بعدی اتمیک، تکرار هم‌زمان بدون اثر اضافی، قرنطینهٔ دو تعارض و بازپخش پس از commit پیش از ACK. شمار SQL پس از بازپخش: دو رویداد معنایی، دو نمای وضعیت و دو intent بررسی مالی؛ بدون ثبت دفتر کل. [گزارش مستقل](/TX08_CORRELATION_REPORT.md).

| شناسه | وضعیت | شاهد |
| --- | --- | --- |
| LOCAL-ENV-01 | PASS_LOCAL | RabbitMQ و SQL Server توسعه در حال اجرا؛ WSL توزیع نصب‌شده ندارد؛ Redis service یا executable در PATH یافت نشد. |
| LOCAL-QQ-01 | PASS_LOCAL | `tests/Manual/Test-LocalQuorumQueue.ps1`: ایجاد صف quorum با نام یکتا روی RabbitMQ موجود، انتشار و دریافت دقیق یک پیام، سپس حذف صف. فقط یک replica/گره؛ publisher confirm در این آزمون سنجیده نشد. |
| LOCAL-TX02-01 | PASS_LOCAL | `--sql-operational-relay-post-commit-kill`: پس از commit واقعی، نشست اختصاصی SQL قطع شد؛ مدرک و offset یکتا، Outbox منتشر و بودجه ثابت ماند. |
| LOCAL-TX02-02 | PASS_LOCAL | `--sql-stream-rotation-load`: ۱۲ رویداد، ۲۴ قسمت، ۱۲ بازپخش، ۳ قطع TCP، ۳ تلاش اضافی و ۳۱ جایگاه رزروشده؛ توقف ظرفیت رخ نداد. پذیرش/تخلیه/تعویض: ۹۶/۶۲۷/۳۷ میلی‌ثانیه. |
| LOCAL-BUILD-01 | PASS_LOCAL | `dotnet build SmsGateway.slnx -c Release --no-restore`: صفر هشدار و خطا؛ `dotnet test SmsGateway.slnx -c Release --no-build`: ۱۵ موفق. |
| LOCAL-CLUSTER-01 | BLOCKED_LOCAL | سه گرهٔ ایزوله ساخته نشدند؛ حافظهٔ آزاد پس از آزمون‌ها حدود ۲٫۰ گیبی‌بایت بود، WSL Ubuntu و Docker/Podman حاضر نبودند. ساخت سه گرهٔ تازه کنار سرویس‌های موجود بدون حاشیهٔ ایمن حافظه انجام نشد. |
| LOCAL-REDIS-01 | BLOCKED_LOCAL | Redis قابل اجرا/سرویس در محیط شناسایی نشد؛ قطع و بازیابی آن آزمون نشد. |
| LOCAL-DLR-01 | NOT_RUN | مسیر پایدار DLR، ACK پس از ثبت، dedup و آزمون‌های خرابی وابسته هنوز پیاده/متصل نشده‌اند. |

هیچ پیامک واقعی ارسال نشد. سناریوهای دیگر پیوست، از جمله از دست رفتن quorum، خرابی گره، قطع SQL/Redis/RabbitMQ، consumer crash و آزمون مالی/Unknown، در این نوبت اجرا نشدند و نباید موفق فرض شوند.
