import os
import time
import asyncio
from datetime import datetime, time as dt_time, timedelta, timezone

from dotenv import load_dotenv
from config import DOWNLOAD_LIMIT, UPLOAD_LIMIT
from telegram import Update
from telegram.error import NetworkError
from telegram.ext import Application, CommandHandler, ContextTypes

from db import (
    add_blocked_domain,
    get_bytes_since,
    get_recent_devices,
    get_setting,
    get_today_date_str,
    get_today_start_ts,
    get_top_domains,
    init_db,
    list_blocked_domains,
    remove_blocked_domain,
    set_setting,
)
from proxy import AsyncProxyServer

load_dotenv()

BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
ADMIN_CHAT_ID = int(os.getenv("ADMIN_CHAT_ID", "0"))
PROXY_HOST = os.getenv("PROXY_HOST", "0.0.0.0")
PROXY_PORT = int(os.getenv("PROXY_PORT", "8080"))
TZ_OFFSET_HOURS = int(os.getenv("TZ_OFFSET_HOURS", "3"))
LOCAL_TZ = timezone(timedelta(hours=TZ_OFFSET_HOURS))

proxy: AsyncProxyServer | None = None


async def send_telegram_message(context: ContextTypes.DEFAULT_TYPE, **kwargs) -> None:
    """Retry transient Telegram transport failures without failing the job."""
    for attempt in range(3):
        try:
            await context.bot.send_message(**kwargs)
            return
        except NetworkError:
            if attempt == 2:
                raise
            await asyncio.sleep(2 ** attempt)


def format_bytes(num_bytes: int) -> str:
    val = float(num_bytes)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if val < 1024.0:
            return f"{val:.2f} {unit}"
        val /= 1024.0
    return f"{val:.2f} PB"


def is_admin(update: Update) -> bool:
    return bool(update.effective_user and update.effective_user.id == ADMIN_CHAT_ID)


async def deny_if_not_admin(update: Update) -> bool:
    if not is_admin(update):
        if update.message:
            await update.message.reply_text("⛔ غير مصرح لك باستخدام هذا البوت.")
        return True
    return False


async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if await deny_if_not_admin(update):
        return
    text = (
        f"🛡️ *لوحة تحكم البروكسي* (منفذ `{PROXY_PORT}`)\n\n"
        "• `/block domain.com` — حظر دومين\n"
        "• `/unblock domain.com` — إلغاء حظر دومين\n"
        "• `/blocked` — عرض الدومينات المحظورة\n"
        "• `/speed 5` — ضبط سرعة ثابتة للجميع بالميجابت (0 لإلغاء الحد)\n"
        "• `/devices` — الأجهزة المتصلة بالبروكسي\n"
        "• `/stats` — إحصائيات اليوم وأكثر الدومينات استهلاكاً\n"
        "• `/alert 500 10` — إشعار عند استهلاك 500MB خلال 10 دقائق\n"
    )
    await update.message.reply_text(text, parse_mode="Markdown")


async def cmd_block(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if await deny_if_not_admin(update):
        return
    if not context.args:
        await update.message.reply_text("الاستخدام: `/block youtube.com`", parse_mode="Markdown")
        return

    domain = context.args[0]
    if not add_blocked_domain(domain):
        await update.message.reply_text("❌ صيغة الدومين غير صحيحة.")
        return

    if proxy:
        proxy.reload_blocked_domains()
    await update.message.reply_text(f"🚫 تم حظر الدومين: `{domain}`", parse_mode="Markdown")


async def cmd_unblock(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if await deny_if_not_admin(update):
        return
    if not context.args:
        await update.message.reply_text("الاستخدام: `/unblock youtube.com`", parse_mode="Markdown")
        return

    domain = context.args[0]
    if not remove_blocked_domain(domain):
        await update.message.reply_text("ℹ️ الدومين غير موجود في قائمة الحظر.")
        return

    if proxy:
        proxy.reload_blocked_domains()
    await update.message.reply_text(f"✅ تم إلغاء حظر الدومين: `{domain}`", parse_mode="Markdown")


async def cmd_blocked(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if await deny_if_not_admin(update):
        return
    domains = list_blocked_domains()
    if not domains:
        await update.message.reply_text("لا توجد دومينات محظورة حالياً.")
        return
    lines = ["🚫 *الدومينات المحظورة:*"] + [f"• `{d}`" for d in domains]
    await update.message.reply_text("\n".join(lines), parse_mode="Markdown")


async def cmd_speed(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if await deny_if_not_admin(update):
        return
    if not context.args:
        up = int(get_setting("upload_limit_bps", str(UPLOAD_LIMIT)))
        down = int(get_setting("download_limit_bps", str(DOWNLOAD_LIMIT)))
        status = f"رفع {up / 1024:g} KB/s، تنزيل {down / 1024:g} KB/s"
        await update.message.reply_text(
            f"⚡ السرعة الحالية: *{status}*\nلتغييرها: `/speed 5` أو `/speed 0`",
            parse_mode="Markdown",
        )
        return

    try:
        mbps = float(context.args[0])
        if mbps < 0:
            raise ValueError
    except ValueError:
        await update.message.reply_text("❌ أدخل رقماً صحيحاً بالميجابت.", parse_mode="Markdown")
        return

    set_setting("speed_limit_mbps", str(mbps))
    rate = max(0, int(mbps * 1_000_000 / 8))
    set_setting("upload_limit_bps", str(rate))
    set_setting("download_limit_bps", str(rate))
    if proxy:
        proxy.set_legacy_limit_mbps(mbps)

    msg = "تم إلغاء حد السرعة." if mbps <= 0 else f"⚡ تم ضبط السرعة الثابتة على `{mbps:g} Mbps`."
    await update.message.reply_text(msg, parse_mode="Markdown")


async def cmd_settings(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if await deny_if_not_admin(update):
        return
    up = int(get_setting("upload_limit_bps", str(UPLOAD_LIMIT)))
    down = int(get_setting("download_limit_bps", str(DOWNLOAD_LIMIT)))
    await update.message.reply_text(
        "⚙️ *إعدادات السرعة الحالية:*\n"
        f"• الرفع: {up / 1024:g} KB/s\n"
        f"• التنزيل: {down / 1024:g} KB/s\n"
        "استخدم `/speed N` لضبط الحدين معاً بالميجابت، أو `/speed 0` لإلغاء الحدود.",
        parse_mode="Markdown",
    )


async def cmd_devices(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if await deny_if_not_admin(update):
        return
    if proxy:
        proxy.flush_now()
    devices = get_recent_devices(since_seconds=3600)
    if not devices:
        await update.message.reply_text("لم تتصل أي أجهزة بالبروكسي خلال الساعة الأخيرة.")
        return

    lines = [f"📱 *الأجهزة المتصلة عبر البروكسي ({len(devices)}):*\n"]
    for i, (ip, last_seen, used) in enumerate(devices, 1):
        t_str = datetime.fromtimestamp(last_seen, tz=LOCAL_TZ).strftime("%H:%M:%S")
        lines.append(f"{i}) `{ip}` — {format_bytes(used)} (آخر نشاط {t_str})")
    await update.message.reply_text("\n".join(lines), parse_mode="Markdown")


def build_usage_report(title: str) -> str:
    if proxy:
        proxy.flush_now()
    today_start = get_today_start_ts(TZ_OFFSET_HOURS)
    today_date = get_today_date_str(TZ_OFFSET_HOURS)

    total_bytes = get_bytes_since(today_start)
    top_domains = get_top_domains(today_date, limit=10)

    lines = [
        f"📊 *{title}* ({today_date})\n",
        f"• إجمالي الاستهلاك اليوم: *{format_bytes(total_bytes)}*\n",
        "🌐 *أكثر الدومينات استهلاكاً:*",
    ]
    if not top_domains:
        lines.append("لا توجد بيانات مسجلة اليوم بعد.")
    else:
        for i, (domain, b) in enumerate(top_domains, 1):
            lines.append(f"{i}) `{domain}` — {format_bytes(b)}")
    return "\n".join(lines)


async def cmd_stats(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if await deny_if_not_admin(update):
        return
    await update.message.reply_text(build_usage_report("إحصائيات الاستخدام"), parse_mode="Markdown")


async def cmd_alert(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if await deny_if_not_admin(update):
        return
    if len(context.args) != 2:
        mb = get_setting("alert_threshold_mb", "500")
        mins = get_setting("alert_window_minutes", "10")
        await update.message.reply_text(
            f"🔔 التنبيه الحالي: *{mb} MB* خلال *{mins} دقيقة*.\n"
            "للتعديل: `/alert 300 5`",
            parse_mode="Markdown",
        )
        return

    try:
        mb, mins = int(context.args[0]), int(context.args[1])
        if mb <= 0 or mins <= 0:
            raise ValueError
    except ValueError:
        await update.message.reply_text("❌ أدخل أرقاماً موجبة فقط.", parse_mode="Markdown")
        return

    set_setting("alert_threshold_mb", str(mb))
    set_setting("alert_window_minutes", str(mins))
    await update.message.reply_text(
        f"✅ تم ضبط تنبيه الاستهلاك المفرط: *{mb} MB* خلال *{mins} دقيقة*.",
        parse_mode="Markdown",
    )


async def job_check_spike(context: ContextTypes.DEFAULT_TYPE) -> None:
    if proxy:
        proxy.flush_now()

    threshold_mb = float(get_setting("alert_threshold_mb", "500"))
    window_mins = int(get_setting("alert_window_minutes", "10"))
    last_alert_ts = int(get_setting("last_alert_ts", "0"))

    now_ts = int(time.time())
    window_bytes = get_bytes_since(now_ts - window_mins * 60)
    window_mb = window_bytes / (1024 * 1024)

    if window_mb >= threshold_mb and (now_ts - last_alert_ts) >= window_mins * 60:
        today_date = get_today_date_str(TZ_OFFSET_HOURS)
        top = get_top_domains(today_date, limit=5)

        lines = [
            "🚨 *تنبيه استهلاك مفرط للبيانات!*",
            f"تم استهلاك *{format_bytes(window_bytes)}* خلال آخر *{window_mins} دقيقة*.",
        ]
        if top:
            lines.append("\nأبرز الدومينات اليوم:")
            for d, b in top:
                lines.append(f"• `{d}` — {format_bytes(b)}")

        await send_telegram_message(
            context,
            chat_id=ADMIN_CHAT_ID,
            text="\n".join(lines),
            parse_mode="Markdown",
        )
        set_setting("last_alert_ts", str(now_ts))


async def job_daily_summary(context: ContextTypes.DEFAULT_TYPE) -> None:
    report = build_usage_report("ملخص الاستهلاك اليومي")
    await send_telegram_message(
        context,
        chat_id=ADMIN_CHAT_ID,
        text=report,
        parse_mode="Markdown",
    )


async def on_startup(app: Application) -> None:
    global proxy
    upload_limit = int(get_setting("upload_limit_bps", str(UPLOAD_LIMIT)))
    download_limit = int(get_setting("download_limit_bps", str(DOWNLOAD_LIMIT)))
    proxy = AsyncProxyServer(
        host=PROXY_HOST,
        port=PROXY_PORT,
        tz_offset_hours=TZ_OFFSET_HOURS,
        upload_limit=upload_limit,
        download_limit=download_limit,
    )
    await proxy.start()


async def on_shutdown(app: Application) -> None:
    if proxy:
        await proxy.stop()


def main() -> None:
    if not BOT_TOKEN or not ADMIN_CHAT_ID:
        raise RuntimeError("تأكد من ضبط TELEGRAM_BOT_TOKEN و ADMIN_CHAT_ID في ملف .env")

    init_db()

    app = (
        Application.builder()
        .token(BOT_TOKEN)
        .post_init(on_startup)
        .post_shutdown(on_shutdown)
        .build()
    )

    app.add_handler(CommandHandler(["start", "help"], cmd_start))
    app.add_handler(CommandHandler("block", cmd_block))
    app.add_handler(CommandHandler("unblock", cmd_unblock))
    app.add_handler(CommandHandler("blocked", cmd_blocked))
    app.add_handler(CommandHandler("speed", cmd_speed))
    app.add_handler(CommandHandler(["settings", "get_speed"], cmd_settings))
    app.add_handler(CommandHandler("devices", cmd_devices))
    app.add_handler(CommandHandler("stats", cmd_stats))
    app.add_handler(CommandHandler("alert", cmd_alert))

    if app.job_queue is None:
        raise RuntimeError(
            'JobQueue is unavailable. Install dependencies with '
            '`python -m pip install -r requirements.txt`.'
        )

    job_options = {
        "max_instances": 1,
        "coalesce": True,
        "misfire_grace_time": 120,
    }
    app.job_queue.run_repeating(
        job_check_spike, interval=60, first=60, job_kwargs=job_options
    )
    app.job_queue.run_daily(
        job_daily_summary,
        time=dt_time(hour=23, minute=55, tzinfo=LOCAL_TZ),
        job_kwargs=job_options,
    )

    app.run_polling()


if __name__ == "__main__":
    main()
