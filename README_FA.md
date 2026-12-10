# راهنمای بسته V5.0 — SMS Gateway NextGen

این بسته مرجع طراحی و اجرای Codex است، نه سورس قابل اجرا یا SQL DDL. پرامپت اصلی انگلیسی است تا قراردادهای اجرایی کدکس دقیق و یکپارچه باشند؛ این راهنما فارسی است. همه تصمیمات تأییدشده V4.2 حفظ شده‌اند. اصلاحات ممیزی V4.8 مبنای محافظه‌کارانه اجرا هستند؛ Quorum Queue برای DLR/MO باید در POC با Streams مقایسه شود. OpenIddict گزینه بررسی اولیه است. فعال‌سازی پذیرش اضطراری و ACK دیسک محلی تا اثبات ایمنی ممنوع است. ظرفیت‌ها هدف آزمایش‌اند.

## فایل‌ها
- MASTER_PROMPT.md: پرامپت مستقل، معماری، دیتابیس، تمام قراردادهای اصلی، امنیت، پنل MVC/Bootstrap و برنامه هشت هفته‌ای؛ شامل ضمیمه کامل طراحی کاندید V4.4 با اصلاحات اولویت‌دار V5 در بخش ۶.
- AGENTS_TEMPLATE.md: قواعد کوتاه دائمی برای ادغام با AGENTS.md موجود؛ عمداً نام Template دارد تا فایل کاربر بازنویسی نشود.

## شروع
۱. فایل MASTER_PROMPT.md را در ریشه پوشه پروژه قرار دهید. اگر فایل همنام دارید ابتدا نسخه پشتیبان تهیه کنید یا نام جدید بدهید.
۲. Codex را روی Repository واقعی باز کنید.
۳. دستور زیر را وارد کنید. Codex باید ابتدا ممیزی واقعی و برنامه اجرایی را ثبت کند؛ سپس توسعه ایمن را شروع کند.

```text
Read MASTER_PROMPT.md in full, including Appendix A. Read existing AGENTS.md and merge the applicable V5 rules from AGENTS_TEMPLATE.md without overwriting user changes. Follow V5 precedence over the historical appendix. Begin Phase 00: inspect the actual repository, create the evidence-based audit, feature parity matrix, architecture decisions, database review, and persistent implementation context. Then implement the approved design sequentially, build and test each increment, fix errors, and update status. Never perform destructive or live production operations without explicit authorization. Do not mark anything complete without evidence. Keep unnecessary reporting minimal.
```

## موارد نیازمند اثبات
- رفتار واقعی SMPP و زمان ACK/ارسال مجدد DLR؛ سیاست Quorum Queue/Streams با نسخه نصب‌شده.
- نرمال‌سازی و DDL نهایی پس از بررسی قواعد تجاری قدیم؛ ۱۰۶ جدول صرفاً فهرست کاندید است.
- Fencing واقعی و Credit Escrow، ظرفیت دیسک/شبکه/CPU/RAM، SQL HA و بازیابی، رفتار در خرابی هم‌زمان.
- انتخاب Authorization Server و نگهداری اطلاعات طبق قرارداد و قانون.
- Benchmark واقعی مختلط و تست مهاجرت/بازگشت؛ هشت هفته هدف پایلوت است نه تضمین Production.
