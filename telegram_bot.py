import asyncio
import contextlib
import io
import json
import os
import threading
import time
import requests

BOT_TOKEN = os.environ.get("BOT_TOKEN", "9037918262:AAGdN4UATvUEEwN4qfsA4YqL4numuXSzQ74").strip()
ADMIN_ID = os.environ.get("ADMIN_ID", "7378079900").strip()
API_BASE = f"https://api.telegram.org/bot{BOT_TOKEN}"

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
if BASE_DIR not in __import__("sys").path:
    __import__("sys").path.insert(0, BASE_DIR)

ACCOUNTS_FILE = os.path.join(BASE_DIR, "accounts.json")

_log_lock = threading.Lock()
_live_logs = []
_worker_tasks = {}
_loop_thread = None
_main_loop = None


def append_log(line: str):
    ts = time.strftime("%H:%M:%S")
    clean = str(line).strip()
    if not clean:
        return
    with _log_lock:
        _live_logs.append(f"[{ts}] {clean}")
        if len(_live_logs) > 250:
            del _live_logs[:-180]


def get_logs_text(limit: int = 25) -> str:
    with _log_lock:
        if not _live_logs:
            return "এখনো কোনো লগ নেই।"
        return "\n".join(_live_logs[-limit:])


def tg_send(chat_id: str, text: str):
    if not BOT_TOKEN or not chat_id:
        return
    chunks = [text[i:i + 3900] for i in range(0, len(text), 3900)] or [""]
    for part in chunks[:3]:
        try:
            requests.post(
                f"{API_BASE}/sendMessage",
                json={"chat_id": chat_id, "text": part},
                timeout=12,
            )
        except Exception:
            pass


def _load_accounts_local():
    accs = []
    if os.path.isfile(ACCOUNTS_FILE):
        try:
            with open(ACCOUNTS_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
                if isinstance(data, list):
                    accs = [x for x in data if isinstance(x, dict) and x.get("uid")]
        except Exception:
            pass
    if not accs:
        try:
            import main3 as _m3
            if hasattr(_m3, "load_accounts"):
                loaded = _m3.load_accounts()
                if isinstance(loaded, list):
                    accs = [x for x in loaded if isinstance(x, dict) and x.get("uid")]
        except Exception:
            pass
    return accs


def _save_accounts_local(accs):
    try:
        with open(ACCOUNTS_FILE, "w", encoding="utf-8") as f:
            json.dump(accs, f, indent=2, ensure_ascii=False)
    except Exception:
        pass


def _ensure_bg_loop():
    global _loop_thread, _main_loop
    if _main_loop is not None and _main_loop.is_running():
        return _main_loop

    ready_evt = threading.Event()

    def _runner():
        global _main_loop
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        _main_loop = loop
        ready_evt.set()
        loop.run_forever()

    _loop_thread = threading.Thread(target=_runner, daemon=True)
    _loop_thread.start()
    ready_evt.wait(timeout=5.0)
    return _main_loop


def _run_coro_bg(coro):
    loop = _ensure_bg_loop()
    return asyncio.run_coroutine_threadsafe(coro, loop)


async def _job_gen(chat_id: str, count: int, region: str, guild_id: str = ""):
    append_log(f"GEN started: {count} accounts ({region}) guild={guild_id or 'none'}")
    tg_send(chat_id, f"⏳ {count}টি {region} অ্যাকাউন্ট তৈরি শুরু হয়েছে...")
    buf = io.StringIO()
    created_items = []
    try:
        import guest_generator as _gg
        for idx in range(1, count + 1):
            with contextlib.redirect_stdout(buf):
                rec = await asyncio.to_thread(
                    _gg.AccountGenerator.create_one,
                    region=region,
                    prefix="A1M",
                    output_filename=ACCOUNTS_FILE,
                    active_mode=True,
                )
            if isinstance(rec, dict) and rec.get("uid"):
                rec["name"] = f"A1M_{str(rec['uid'])[-4:]}"
                rec["clan_id"] = guild_id if guild_id.isdigit() else ""
                created_items.append(rec)
                append_log(f"Created [{idx}/{count}]: {rec.get('name')} | UID:{rec.get('uid')}")
            else:
                append_log(f"Retry [{idx}/{count}]: account creation attempt failed")

        for ln in buf.getvalue().splitlines()[-12:]:
            append_log(ln)

        if created_items:
            existing = _load_accounts_local()
            by_uid = {str(x["uid"]): x for x in existing}
            for item in created_items:
                by_uid[str(item["uid"])] = item
            _save_accounts_local(list(by_uid.values()))

        if guild_id.isdigit() and created_items:
            import main3 as _m3
            joined_ok = 0
            for item in created_items:
                try:
                    ad = await _m3.process_account_uid_pass(str(item["uid"]), str(item["password"]), region_hint=region)
                    if isinstance(ad, dict) and ad.get("token"):
                        ok, _ = await _m3.join_clan(ad["token"], guild_id, region_hint=region, server_url=ad.get("server_url"))
                        if ok:
                            joined_ok += 1
                            item["clan_id"] = guild_id
                except Exception:
                    pass
            _save_accounts_local(list({str(x["uid"]): x for x in (_load_accounts_local() + created_items)}.values()))
            append_log(f"Guild join result: {joined_ok}/{len(created_items)} -> {guild_id}")

        tg_send(chat_id, f"✅ সম্পন্ন হয়েছে: {len(created_items)}/{count}টি অ্যাকাউন্ট তৈরি ও সেভ হয়েছে।")
    except Exception as exc:
        append_log(f"GEN error: {exc}")
        tg_send(chat_id, f"❌ Gen Error: {exc}")


async def _job_guild(chat_id: str, guild_id: str, region: str = "BD"):
    if not guild_id.isdigit():
        tg_send(chat_id, "⚠️ সঠিক Guild UID দিন। যেমন: /guild 12345678")
        return
    accs = _load_accounts_local()
    if not accs:
        tg_send(chat_id, "⚠️ কোনো সেভ থাকা অ্যাকাউন্ট পাওয়া যায়নি।")
        return
    tg_send(chat_id, f"⏳ {len(accs)}টি অ্যাকাউন্ট গিল্ড {guild_id}-এ যুক্ত করার চেষ্টা চলছে...")
    import main3 as _m3
    ok_cnt = 0
    for acc in accs:
        uid = str(acc.get("uid", "")).strip()
        pwd = str(acc.get("password", "")).strip()
        if not uid or not pwd:
            continue
        try:
            ad = await _m3.process_account_uid_pass(uid, pwd, region_hint=region)
            if isinstance(ad, dict) and ad.get("token"):
                ok, _ = await _m3.join_clan(ad["token"], guild_id, region_hint=region, server_url=ad.get("server_url"))
                if ok:
                    ok_cnt += 1
                    acc["clan_id"] = guild_id
        except Exception:
            pass
    _save_accounts_local(accs)
    append_log(f"Guild {guild_id}: {ok_cnt}/{len(accs)} joined")
    tg_send(chat_id, f"✅ গিল্ড {guild_id}-এ {ok_cnt}/{len(accs)}টি অ্যাকাউন্ট যুক্ত হয়েছে।")


async def _job_play(chat_id: str, count: int = 4, region: str = "BD"):
    accs = _load_accounts_local()
    if not accs:
        tg_send(chat_id, "⚠️ চালানোর মতো কোনো অ্যাকাউন্ট নেই। আগে /gen করুন।")
        return
    selected = accs[-count:] if count > 0 else accs
    import main3 as _m3
    started = 0
    for idx, acc in enumerate(selected, 1):
        uid = str(acc.get("uid", "")).strip()
        pwd = str(acc.get("password", "")).strip()
        if not uid or not pwd:
            continue
        old_t = _worker_tasks.get(uid)
        if old_t and not old_t.done():
            old_t.cancel()
        gid = f"tg_sq_{(idx - 1) // 4 + 1}"
        t = asyncio.create_task(_m3.account_loop_guest(uid, pwd, region_override=region, group_id=gid))
        _worker_tasks[uid] = t
        started += 1
        await asyncio.sleep(0.2)
    append_log(f"PLAY started: {started} bots ({region})")
    tg_send(chat_id, f"🚀 {started}টি বট ম্যাচ/গ্লোরি লুপে চালু হয়েছে!")


async def _job_cycle(chat_id: str, team_size: int = 4, play_sec: int = 120, gap_sec: int = 10, region: str = "BD"):
    accs = _load_accounts_local()
    if len(accs) < 2:
        tg_send(chat_id, "⚠️ সাইকেলিংয়ের জন্য কমপক্ষে ২টি অ্যাকাউন্ট লাগবে।")
        return
    teams = [accs[i:i + team_size] for i in range(0, len(accs), team_size)]
    tg_send(chat_id, f"🔄 অটো সাইকেলিং শুরু: {len(teams)}টি টিম ({play_sec}s খেলা / {gap_sec}s বিরতি)")
    import main3 as _m3
    while True:
        for idx, grp in enumerate(teams, 1):
            _stop_workers_only()
            append_log(f"CYCLE Team #{idx}/{len(teams)} starting ({len(grp)} bots)")
            for acc in grp:
                uid = str(acc.get("uid", "")).strip()
                pwd = str(acc.get("password", "")).strip()
                if uid and pwd:
                    _worker_tasks[uid] = asyncio.create_task(
                        _m3.account_loop_guest(uid, pwd, region_override=region, group_id=f"cyc_{idx}")
                    )
                    await asyncio.sleep(0.2)
            await asyncio.sleep(play_sec)
            _stop_workers_only()
            append_log(f"CYCLE Team #{idx} paused for {gap_sec}s")
            await asyncio.sleep(gap_sec)


def _stop_workers_only():
    for uid, t in list(_worker_tasks.items()):
        if t and not t.done():
            t.cancel()
    _worker_tasks.clear()


def stop_all_jobs():
    _stop_workers_only()
    loop = _main_loop
    if loop is not None and loop.is_running():
        def _cancel_all():
            for tk in asyncio.all_tasks(loop):
                if tk is not asyncio.current_task(loop):
                    tk.cancel()
        loop.call_soon_threadsafe(_cancel_all)
    append_log("All active tasks stopped via Telegram")


def handle_update(upd: dict):
    msg = upd.get("message") or {}
    chat = msg.get("chat") or {}
    chat_id = str(chat.get("id", "")).strip()
    user_id = str((msg.get("from") or {}).get("id", "")).strip()
    text = (msg.get("text") or "").strip()
    if not chat_id or not text:
        return
    if ADMIN_ID and user_id != ADMIN_ID and chat_id != ADMIN_ID:
        tg_send(chat_id, "⛔ আপনার User ID অনুমোদিত নয়।")
        return

    parts = text.split()
    cmd = parts[0].lower()

    if cmd in ("/start", "/menu", "/guide", "menu", "guide"):
        tg_send(
            chat_id,
            "👑 A1M VIP TELEGRAM CONTROLLER\n"
            "• /gen [সংখ্যা] [BD|IND] [GuildUID] — অ্যাকাউন্ট তৈরি\n"
            "• /list — সেভ থাকা অ্যাকাউন্ট লিস্ট\n"
            "• /guild <GuildUID> [BD|IND] — গিল্ডে জয়েন\n"
            "• /play [সংখ্যা] [BD|IND] — ম্যাচ/বট চালু\n"
            "• /cycle [টিমসাইজ] [খেলার_সেকেন্ড] [বিরতি_সেকেন্ড] — অটো রোটেশন\n"
            "• /status — রানিং বট ও অ্যাকাউন্ট স্ট্যাটাস\n"
            "• /logs — লাইভ প্রোগ্রেস ও লগ\n"
            "• /stopbot — সব বট বন্ধ করুন",
        )
    elif cmd in ("/gen", "gen"):
        cnt = int(parts[1]) if len(parts) > 1 and parts[1].isdigit() else 4
        reg = parts[2].upper() if len(parts) > 2 and parts[2].upper() in ("BD", "IND") else "BD"
        gid = parts[3] if len(parts) > 3 and parts[3].isdigit() else ""
        cnt = max(1, min(20, cnt))
        _run_coro_bg(_job_gen(chat_id, cnt, reg, gid))
    elif cmd in ("/list", "list"):
        accs = _load_accounts_local()
        if not accs:
            tg_send(chat_id, "📦 কোনো অ্যাকাউন্ট সেভ নেই।")
            return
        lines = [f"{i}. {a.get('name', 'A1M')} | UID: {a.get('uid')} | Guild: {a.get('clan_id') or '-'}" for i, a in enumerate(accs[:40], 1)]
        tg_send(chat_id, f"📦 Saved Accounts ({len(accs)}):\n" + "\n".join(lines))
    elif cmd in ("/guild", "guild"):
        gid = parts[1] if len(parts) > 1 else ""
        reg = parts[2].upper() if len(parts) > 2 and parts[2].upper() in ("BD", "IND") else "BD"
        _run_coro_bg(_job_guild(chat_id, gid, reg))
    elif cmd in ("/play", "play"):
        cnt = int(parts[1]) if len(parts) > 1 and parts[1].isdigit() else 4
        reg = parts[2].upper() if len(parts) > 2 and parts[2].upper() in ("BD", "IND") else "BD"
        _run_coro_bg(_job_play(chat_id, cnt, reg))
    elif cmd in ("/cycle", "cycle"):
        tsize = int(parts[1]) if len(parts) > 1 and parts[1].isdigit() else 4
        psec = int(parts[2]) if len(parts) > 2 and parts[2].isdigit() else 120
        gsec = int(parts[3]) if len(parts) > 3 and parts[3].isdigit() else 10
        _run_coro_bg(_job_cycle(chat_id, max(1, min(8, tsize)), max(15, psec), max(3, gsec), "BD"))
    elif cmd in ("/status", "status"):
        accs = _load_accounts_local()
        active_w = sum(1 for t in _worker_tasks.values() if t and not t.done())
        tg_send(chat_id, f"📊 Status: ONLINE\n📦 Accounts: {len(accs)}\n🤖 Active Bots: {active_w}")
    elif cmd in ("/logs", "logs"):
        tg_send(chat_id, "📜 Live Logs:\n" + get_logs_text(25))
    elif cmd in ("/stopbot", "stopbot", "/stop"):
        stop_all_jobs()
        tg_send(chat_id, "🛑 সব সক্রিয় বট ও লুপ বন্ধ করা হয়েছে।")
    else:
        tg_send(chat_id, "❓ অজানা কমান্ড। সব কমান্ড দেখতে /start লিখুন।")


def poll_loop():
    if not BOT_TOKEN:
        print("❌ BOT_TOKEN সেট করা নেই।", flush=True)
        return
    _ensure_bg_loop()
    offset = 0
    append_log("Telegram Bot Controller started")
    print("✅ Telegram Bot Polling চালু হয়েছে...", flush=True)
    while True:
        try:
            resp = requests.get(
                f"{API_BASE}/getUpdates",
                params={"offset": offset, "timeout": 25},
                timeout=35,
            )
            if resp.status_code == 200:
                payload = resp.json()
                for item in payload.get("result", []):
                    offset = int(item["update_id"]) + 1
                    handle_update(item)
            else:
                time.sleep(2)
        except Exception:
            time.sleep(2)


if __name__ == "__main__":
    poll_loop()
