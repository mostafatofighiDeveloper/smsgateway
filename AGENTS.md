# NextGen implementation rules (template — merge into repository AGENTS.md, do not overwrite existing instructions blindly)
- Read MASTER_PROMPT.md completely; V5 rules override its historical Appendix A where inconsistent. Read PROJECT_CONTEXT.md and IMPLEMENTATION_STATUS.md before changes.
- Start Phase 00: real repository audit, preserve legacy and user changes, no production mutations. Never send real SMS in tests.
- .NET 10/C#14, strict Clean Architecture modular monolith, SQL Server, MVC/Razor/Bootstrap admin API-only. No artificial table count; justify normal forms, constraints and performance.
- Safety invariants: durable admission before dispatch; DLR store-before-provider-ACK, broker ACK after durable effects; no blind retry on ambiguous provider send; no double charge, no stale balance, no unfenced failover; no cross-tenant access.
- Redis is reconstructable. Use confirmed operational journal and explicit ownership. Quorum-first DLR/MO POC, no silent TTL/overflow/delivery-limit loss. Escrow admission and local disk ACK off by default until proven and approved.
- Bounded async concurrency, batch SQL, no per-part synchronous DB lookup in dispatch; protect DLR resources. Do not add services/patterns without need.
- Run build/tests for every increment, record exact commands/results and known limitations; keep context/ADR/implementation status current. No fabricated success or metrics. Never disable tests or safety checks to meet deadline. Eight-week pilot target, production gated by evidence.
- Do not overwrite existing AGENTS.md or destroy files; merge this template with repository rules and report conflicts. Do not expose secrets.

- Write detailed commit titles and bodies in Persian. Push after every commit and report failures.
- GitHub origin is the shared source for home and work. Keep progress reports concise.

## Mandatory Next-Step Suggestion

At the end of every final response:

1. Review the current project status.
2. Identify the most important unfinished task.
3. Recommend the best next action.
4. Generate a complete, concise, ready-to-send prompt for executing that action.
5. Present the prompt in a separate code block under the heading "پرامپت پیشنهادی مرحله بعد".
6. Never recommend repeating a completed task.
7. Respect MASTER_PROMPT.md and the approved project architecture.
8. If blocked, suggest the exact action required to resolve the blocker.
9. If all tasks are complete, explicitly report completion.

This behavior is mandatory for every final response, regardless of the selected model or reasoning effort.

Keep suggestions concise and actionable.

Do not interrupt autonomous execution merely to provide a suggestion.

Apply this instruction immediately and preserve it across future sessions.

## راهبرد اجرای کم‌مصرف
مبنای ادامه IMPLEMENTATION_STATUS.md و IMPLEMENTATION_CHECKLIST.md است. فقط فایل‌های مرتبط با وظیفه خوانده شوند. جزئیات غیرضروری TX02/TX14 موقتاً متوقف‌اند، مگر نقص بحرانی صحت، امنیت یا جلوگیری از اثر تکراری. اولویت چرخهٔ عملیاتی End-to-End است. بسته‌های منسجم با تست هدفمند و رگرسیون ضروری، گزارش کوتاه، کامیت فارسی و پوش ادامه یابند. زیرساخت Production با معیار پذیرش در PRODUCTION_VALIDATION_PENDING.md ثبت شود. برای توسعه محلی درخواست زیرساخت پولی نشود.

## Mandatory Test Lab Synchronization

از این پس، هر توسعه، اصلاح، تغییر یا قابلیت جدید در پروژهٔ اصلی که بر عملکرد قابل مشاهدهٔ سامانه اثر دارد، باید هم‌زمان در Test Lab نیز منعکس شود. این الزام، در تمام مراحل آیندهٔ MASTER_PROMPT.md V5.0 و برای تغییرات SQL Server، Redis، RabbitMQ Streams و Quorum Queues، صف‌های جدید، موتور ارسال، Provider و Simulator، SMPP و HTTP، مسیریابی و TPS، زمان‌بندی، Delivery و MO، موتور مالی، Failover و Recovery، Benchmark و Performance و تنظیمات عملیاتی برقرار است.

برای هر قابلیت مرتبط، به‌روزرسانی Test Lab باید تنظیمات داینامیک پنل، وضعیت عملیاتی قابل مشاهده، شمارنده‌ها و نمودارهای مبتنی بر دادهٔ واقعی، امکان آزمایش، نمایش در نمودار معماری، ردیابی در Message Trace و نمایش خطاها و نتایج واقعی را دربرگیرد. هر مورد فقط در حد ارتباطش با قابلیت پیاده‌سازی شود و نبود داده یا پشتیبانی به‌صراحت نمایش داده شود.

به‌روزرسانی مرتبط Test Lab و آزمون‌های ضروری بخشی از Definition of Done هر وظیفه‌اند. هیچ قابلیت عملیاتی پیش از تکمیل این موارد، تکمیل‌شده اعلام نشود. Test Lab جایگزین آزمون واحد، یکپارچگی و تزریق خطا نیست. برای تغییرات داخلی بدون اثر قابل مشاهده، صفحه یا امکان اضافی ساخته نشود. از اجزای مشترک استفاده شود و از پیچیدگی و مصرف توکن بی‌رویه جلوگیری شود.
