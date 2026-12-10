# آزمون محلی بازیابی TX02 پس از قطع اتصال SQL

## شبیه‌ساز سه میزبان

سه آزمون در `SimulatedThreeHostJournalTests`، پردازشگر واقعی `OutboxPump` را به ژورنال حافظه‌ای با شرط اکثریت دو گره متصل می‌کنند. آزمون تازه پس از ثبت روی گره‌ها، ثبت تأیید در SQL شبیه‌سازی‌شده را ناممکن می‌کند. سپس یک گره خاموش و تولیدکننده در بخش اقلیت شبکه قرار می‌گیرد؛ Outbox معوق می‌ماند. پس از دسترسی به اکثریت و بازیابی SQL، همان شناسه در offset صفر تأیید می‌شود و هر replica فقط یک رویداد دارد. هر سه آزمون گذشتند.

## SQL و RabbitMQ توسعه

حالت `--sql-operational-relay-sql-cut` از `SqlPublicationStore`، `RabbitConfirmedJournal` و `OutboxPump` واقعی استفاده کرد. پس از append تأییدشدهٔ RabbitMQ، **فقط اتصال تأیید SQL همان کلاینت آزمایشی** به پورت غیرقابل‌دسترس هدایت شد؛ خطای اتصال گرفت و رویداد در Outbox معوق ماند. پردازشگر میزبانی‌شده با اتصال سالم بازپخش کرد، موقعیت واقعی Stream را در SQL روی offset ۱ ثبت کرد و تأیید متعارض رد شد. بودجهٔ SQL هر دو تلاش را ثبت و رویداد بعدی را در حد ظرفیت متوقف کرد. حالت قبلی `--sql-operational-relay` نیز گذشت.

آزمون گردش `--sql-stream-rotation-load` نیز با ۱۲ رویداد، ۲۴ قسمت، ۱۲ بازپخش درخواست و سه قطع TCP پس از تأیید RabbitMQ گذشت: `reserved_slots=31`، `replay_attempts=3`، `capacity_stop=0`، زمان پذیرش/تخلیه/تعویض `80/638/31 ms`. این یک اجرای کوچک توسعه است، نه سنجش بار هدف.

```powershell
dotnet test tests/SmsGateway.Domain.Tests/SmsGateway.Domain.Tests.csproj -c Release --filter FullyQualifiedName~SimulatedThreeHostJournalTests
dotnet run --project tests/Manual/Tx02ConnectionCut -c Release -- --sql-operational-relay-sql-cut
dotnet run --project tests/Manual/Tx02ConnectionCut -c Release --no-build -- --sql-operational-relay
dotnet run --project tests/Manual/Tx02ConnectionCut -c Release --no-build -- --sql-stream-rotation-load
```

اطلاعات ورود RabbitMQ و `TX02_SQL_CONNECTION` از محیط خوانده شدند و در Git ثبت نشدند. آزمون‌ها پیامک واقعی ارسال نکردند.

## محدودیت‌ها

سه گرهٔ شبیه‌ساز فرایند، دیسک یا میزبان مستقل ندارند. قطع SQL محلی، قطع اتصال **یک کلاینت** است؛ سرویس SQL، شبکهٔ مشترک و همهٔ کلاینت‌ها قطع نشدند. RabbitMQ توسعه همچنان تک‌گره‌ای بود. بنابراین خرابی واقعی گره، خروج از quorum، قطع طولانی SQL، بار ۵ میلیون قسمت در ساعت همراه با ۱۰۰۰ DLR در ثانیه و حاشیهٔ بازپخش استقرار هنوز سنجیده نشده‌اند. مقدار پیش‌فرض حاشیه تغییر نکرد.
