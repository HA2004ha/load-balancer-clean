<div dir="rtl" lang="fa">

# اتاق کنترل Load Balancer

یک داشبورد محلی و بدون وابستگی اضافه که به‌جای ترمینال، اجرای پروژه را از مرورگر ممکن می‌کند:

- آمار لحظه‌ای `/_lb/stats` به‌همراه نمودار ترافیک، کش، خطا و Backendها
- کنترل Docker Compose: بالا آوردن، Stop/Start/Restart/Down و لاگ زندهٔ هر سرویس
- اجرای تست‌ها و بنچمارک با لاگ زنده: `pytest`، `verify_stack.py`، `benchmark.py --quick` و کامل
- ارسال درخواست HTTP به Load Balancer (Playground) با هدر و بدنهٔ دلخواه
- خواندن گزارش‌های فارسی پروژه، PDF و شواهد تست
- وضعیت PostgreSQL، replication، گواهی TLS و Redis موقت

> این داشبورد جایگزین خود Load Balancer نیست؛ یک لایهٔ کنترلی محلی روی همان کد و همان فرمان‌های موجود است.

---

## ۱. اجرای سریع

از ریشهٔ `load-balancer-clean`:

```bash
python3 dashboard/server.py
```

سپس در مرورگر باز کن:

```text
http://127.0.0.1:8765/
```

اگر پورت دیگری می‌خواهی:

```bash
python3 dashboard/server.py --port 9000
```

یا با اسکریپت:

```bash
./dashboard/run_dashboard.sh
```

هیچ `pip install`ی برای خود داشبورد لازم نیست؛ فقط Python 3.11+ استاندارد.

### پیش‌نیاز هر بخش

| بخش | پیش‌نیاز |
|---|---|
| آمار زنده | استک Docker بالا باشد: `docker compose -p lb_review up -d --build --wait` |
| تست‌ها | `.venv` + `requirements.txt` + Redis موقت روی `127.0.0.1:6391` |
| بررسی استک | استک بالا + `docker compose` |
| بنچمارک | `wrk`، `redis-cli`، `curl`، گواهی TLS و Redis موقت |
| گزارش‌ها | پوشهٔ هم‌سطح `load-balancer-private/` |

دکمه‌های «ساخت Virtualenv»، «نصب وابستگی‌ها» و «Redis موقت تست» در تب **تست و سنجش** همین کارها را انجام می‌دهند.

---

## ۲. تب‌ها

### نمای کلی

- کارت‌های KPI: درخواست/ثانیه، Cache hit ratio، خطا، throttle، Backend سالم و Worker زنده
- نمودار ترافیک لحظه‌ای (RPS، hit ratio و خطا)
- جدول Backendها: وضعیت، سهم ترافیک، تأخیر، اتصال فعال و Circuit Breaker
- جدول Workerها و آمار کش/Connection Pool
- وضعیت کوتاه سرویس‌ها و PostgreSQL/replication

### تست و سنجش

اجرای کارها با لاگ زنده و امکان توقف:

| کار | معادل ترمینال |
|---|---|
| تست‌ها | `REDIS_URL=redis://127.0.0.1:6391/0 .venv/bin/python -m pytest -q -ra` |
| بررسی استک | `.venv/bin/python tests/verify_stack.py` |
| بنچمارک سریع | `LB_PORT=9443 REDIS_URL=... .venv/bin/python tests/benchmark.py --quick` |
| بنچمارک کامل | `... tests/benchmark.py` |
| ساخت venv | `python3 -m venv .venv` |
| نصب وابستگی‌ها | `.venv/bin/python -m pip install -r requirements.txt` |
| Redis موقت | `redis-server --bind 127.0.0.1 --port 6391 --save '' --appendonly no` |

**هشدار:** تست‌های یکپارچه و بنچمارک، دیتابیس Redis هدف را `FLUSHDB` می‌کنند. فقط روی Redis موقت و دور ریختنی استفاده کن.

### ارسال درخواست

درخواست از سمت سرور داشبورد به آدرس LB فرستاده می‌شود. گزینه‌های آماده برای `/api/echo`، `/api/whoami`، `/api/users`، `/api/slow`، `/api/reports/summary`، `/api/meta` و `/_lb/stats` وجود دارد. پاسخ JSON، هدرها و متن خام قابل مشاهده است.

### گزارش‌ها

فهرست اسناد از `load-balancer-private/` خوانده می‌شود: گزارش فعلی، Deep Dive، Code Map، Runbook، شواهد تست، PDF و اسلایدها. Markdown در مرورگر رندر می‌شود و PDF در همان صفحه باز می‌شود.

### سرویس‌ها

- بالا آوردن/Stop/Start/Restart/Down کل استک
- ری‌استارت تک‌سرویس
- جدول کانتینرها و Health
- لاگ زندهٔ هر سرویس مثل `docker compose logs -f`

### تنظیمات

- آدرس LB، پروژهٔ Compose، Redis تست، مسیر Python محیط مجازی و فاصلهٔ به‌روزرسانی
- توکن دسترسی اختیاری
- معادل ترمینال همهٔ فرمان‌ها

تنظیمات در `dashboard/settings.json` ذخیره می‌شود و در Git نیست.

---

## ۳. امنیت

این داشبورد می‌تواند Docker Compose و تست‌ها را اجرا کند؛ پس سطح دسترسی بالایی دارد.

- پیش‌فرض فقط روی `127.0.0.1` گوش می‌دهد.
- هیچ endpointی برای اجرای دستور دلخواه وجود ندارد؛ فقط کارهای از پیش تعریف‌شده.
- اگر روی شبکه بازش می‌کنی، حتماً توکن بگذار:

```bash
DASH_TOKEN='یک-توکن-تصادفی' python3 dashboard/server.py --host 127.0.0.1
```

یا توکن را در تب تنظیمات ذخیره کن. سپس هدر `X-Dashboard-Token` لازم می‌شود.

- پشت reverse proxy با TLS قرار بده؛ خود داشبورد TLS ندارد.
- `/_lb/` در Load Balancer اصلی احراز هویت ندارد؛ دسترسی شبکه‌ای را محدود نگه دار.

---

## ۴. API داشبورد

| متد | مسیر | کار |
|---|---|---|
| GET | `/api/health` | نسخه، مسیرها و تنظیمات عمومی |
| GET | `/api/stats` | آمار تجمیعی LB |
| GET | `/api/stats/stream` | SSE آمار لحظه‌ای |
| GET | `/api/preflight` | بررسی پیش‌نیازها |
| GET | `/api/stack` | وضعیت کانتینرها |
| POST | `/api/stack/{up\|down\|stop\|start\|restart\|build\|restart_service}` | اجرای کار Compose |
| GET | `/api/logs/stream?service=balancer` | SSE لاگ سرویس |
| GET | `/api/jobs` | فهرست اجراها |
| POST | `/api/jobs` | اجرای کار (`kind` و `params`) |
| GET | `/api/jobs/{id}/stream` | SSE لاگ زندهٔ کار |
| POST | `/api/jobs/{id}/cancel` | توقف کار |
| POST | `/api/request` | ارسال درخواست به LB |
| GET | `/api/reports` | فهرست اسناد |
| GET | `/api/reports/content` | متن Markdown |
| GET | `/api/reports/file` | فایل PDF/PPTX/HTML |
| GET | `/api/db` | وضعیت primary/replica و replication |
| GET | `/api/tls` | اطلاعات گواهی |
| GET | `/api/redis` | وضعیت Redis موقت |
| GET/POST | `/api/config` | خواندن/ذخیرهٔ تنظیمات |

`kind`های مجاز: `pytest`، `verify_stack`، `benchmark_quick`، `benchmark_full`، `venv_setup`، `pip_install`، `test_redis_start`، `test_redis_stop`، `gen_tls`، `cache_flush`، `compose_up`، `compose_down`، `compose_stop`، `compose_start`، `compose_restart`، `compose_build`، `compose_restart_service`.

---

## ۵. عیب‌یابی

| نشانه | علت احتمالی | کار |
|---|---|---|
| `LB آفلاین` | استک بالا نیست | تب سرویس‌ها → «بالا آوردن» |
| `docker: command not found` | Docker در PATH نیست | Docker را نصب/فعال کن |
| `No module named redis` | venv ساخته نشده | تب تست → ساخت venv و نصب وابستگی‌ها |
| تست‌ها به Redis وصل نمی‌شوند | Redis :6391 خاموش است | «Redis موقت تست» را روشن کن |
| `permission denied` برای Docker | کاربر در گروه docker نیست | `sudo usermod -aG docker $USER` و ورود دوباره |
| گزارش‌ها خالی‌اند | پوشهٔ `load-balancer-private` نیست | کنار `load-balancer-clean` قرار بگیرد |
| پورت 8765 اشغال است | اجرای قبلی | `--port 8766` |

---

## ۶. ساختار

```text
dashboard/
├── server.py          سرور HTTP استاندارد + API + SSE + اجرای کارها
├── static/
│   ├── index.html     چیدمان RTL
│   ├── styles.css     تم تاریک
│   └── app.js         آمار، نمودار، تست‌ها، گزارش‌ها، Playground
├── run_dashboard.sh
├── README_FA.md
└── settings.json      ساخته می‌شود؛ در Git نیست
```

---

## ۷. محدودیت‌ها

- داشبورد یک ابزار محلی برای دمو و بررسی است، نه پنل تولیدی چندکاربره.
- آمار از `/_lb/stats` و Redis می‌آید؛ اگر Redis قطع باشد، تجمیع Workerها ناقص می‌شود.
- شمارنده‌ها با ری‌استارت Worker صفر می‌شوند.
- لاگ‌ها در حافظه نگه داشته می‌شوند (حداکثر ۵۰۰۰ خط برای هر کار).
- اجرای هم‌زمان چند بنچمارک روی یک میزبان نتیجه را بی‌معنی می‌کند.

</div>
