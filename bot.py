"""Run one private Telegram admin bot and one background checker."""
import asyncio
import logging
import os
import time
from concurrent.futures import ThreadPoolExecutor
from functools import partial

import aiohttp
from dotenv import load_dotenv
from pymongo import MongoClient

from manager import Index, connect, parse_info, report

log = logging.getLogger("pixelmanager")


async def checker(session, run, index, wake, state):
    next_sync = next_full = cooldown = 0
    interval = max(600, int(os.getenv("CHECK_INTERVAL", "86400")))
    gap = max(1, int(os.getenv("CHECK_GAP", "3")))
    failures = 0
    while True:
        wake.clear()
        delay = 10
        try:
            now = time.monotonic()
            if state["sync"] or now >= next_sync:
                full = state["sync"] or now >= next_full
                state["sync"] = False
                await run(index.sync, full)
                next_sync = time.monotonic()+60
                if full:
                    next_full = time.monotonic()+86400
                state["ready"] = True
                if state["status"] == "Syncing":
                    state["status"] = "Ready"
            if state["check"]:
                state["check"] = False
                def queue_checks():
                    with index.db:
                        index.db.execute("UPDATE files SET due=0 WHERE pid!='' AND reason!='missing once'")
                await run(queue_checks)
            ids = await run(index.batch)
            if ids and time.monotonic() >= cooldown:
                ids = list(dict.fromkeys(ids))
                url = "https://pixeldrain.com/api/file/" + ",".join(ids) + "/info"
                async with session.get(url, allow_redirects=False) as response:
                    if response.status == 429:
                        wait = response.headers.get("Retry-After", "")
                        cooldown = time.monotonic()+max(60, int(wait) if wait.isdigit() else 300)
                        raise RuntimeError("rate limited")
                    results = parse_info(ids, response.status, await response.json())
                await run(index.apply, ids, results, interval)
                state["status"] = "Ready"
                failures = 0
                cooldown = time.monotonic()+gap
                delay = gap
        except Exception as error:
            failures += 1
            delay = min(300, 5 * 2**min(failures, 6))
            cooldown = max(cooldown, time.monotonic()+delay)
            state["status"] = "Retrying · " + type(error).__name__
            log.warning("Checker deferred (%s)", type(error).__name__)
        try:
            await asyncio.wait_for(wake.wait(), timeout=delay)
        except asyncio.TimeoutError:
            pass


class TelegramError(RuntimeError):
    pass


async def telegram(session, token, admins, db, wake, state):
    async def call(method, retried=False, **payload):
        async with session.post(f"https://api.telegram.org/bot{token}/{method}",
                                json=payload, allow_redirects=False) as response:
            try:
                data = await response.json()
            except (ValueError, aiohttp.ContentTypeError):
                raise TelegramError(f"{method} HTTP {response.status} invalid JSON") from None
            if not data.get("ok"):
                code = data.get("error_code", response.status)
                detail = " ".join(str(data.get("description", "no description")).replace(token, "[redacted]").split())[:240]
                wait = 0
                if code == 429:
                    wait = max(1, int(data.get("parameters", {}).get("retry_after", 30)))
                elif code == 409:
                    wait = 25
                reason = f"{method} HTTP {response.status} code={code} {detail}"
                if wait:
                    log.warning("Telegram %s | cooldown=%ss", reason, wait)
                    await asyncio.sleep(wait)
                    if code == 429 and method == "sendMessage" and not retried:
                        return await call(method, retried=True, **payload)
                raise TelegramError(reason)
            return data["result"]

    identity = await call("getMe")
    log.info("Manager connected @%s", identity["username"])
    offset = 0
    while True:
        try:
            updates = await call("getUpdates", offset=offset, timeout=25, allowed_updates=["message"])
            for update in updates:
                offset = update["update_id"]+1
                msg = update.get("message", {})
                chat = msg.get("chat", {})
                if chat.get("type") != "private" or msg.get("from", {}).get("id") not in admins:
                    continue
                command = msg.get("text", "").strip()
                if not command.startswith("/"):
                    continue
                cmd = command.split()[0].split("@")[0]
                if cmd in ("/sync", "/check"):
                    state[cmd[1:]] = True
                    wake.set()
                    answer = "Full Mongo sync queued." if cmd == "/sync" else "Availability checks queued."
                elif not state["ready"]:
                    answer = state["status"]
                else:
                    answer = await asyncio.to_thread(report, db, command)
                    if cmd == "/status":
                        answer += "\nChecker · " + state["status"]
                await call("sendMessage", chat_id=chat["id"], text=answer,
                           link_preview_options={"is_disabled": True})
        except TelegramError as error:
            log.warning("Telegram request failed | %s | retry polling in 5s", error)
            await asyncio.sleep(5)
        except Exception as error:
            log.warning("Telegram polling deferred (%s)", type(error).__name__)
            await asyncio.sleep(5)


async def main():
    load_dotenv()
    token = os.environ["BOT_TOKEN"].strip()
    admins = {int(x) for x in os.environ["ADMINS"].replace(",", " ").split()}
    if not token or not admins:
        raise ValueError("Missing BOT_TOKEN or ADMINS")
    path = os.getenv("INDEX_PATH", "data/pixel.sqlite3")
    state = dict(ready=False, sync=True, check=False, status="Syncing")
    wake = asyncio.Event()
    with MongoClient(os.environ["PIXELDRAIN_MONGO_URI"], serverSelectionTimeoutMS=15000,
                     socketTimeoutMS=60000, tz_aware=True) as client, ThreadPoolExecutor(1) as pool:
        async def run(fn, *args):
            return await asyncio.get_running_loop().run_in_executor(pool, partial(fn, *args))

        uploads = client[os.getenv("PIXELDRAIN_MONGO_DB", "pixelmanager")]["uploads"]
        await run(uploads.create_index, [("provider", 1), ("verified_at", 1)])
        await run(uploads.create_index, [("provider", 1), ("pixeldrain_id", 1)])
        index = await run(Index, uploads, path)
        db = connect(path, reader=True)
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=50)) as session:
            task = asyncio.create_task(checker(session, run, index, wake, state))
            try:
                await telegram(session, token, admins, db, wake, state)
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
                await run(index.db.close)
                db.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    try:
        asyncio.run(main())
    except TelegramError as exc:
        log.error("Telegram startup failed | %s", exc)
        raise SystemExit(1) from None
    except Exception as exc:
        log.error("Startup failed (%s). Check .env, Mongo access and Telegram token.", type(exc).__name__)
        raise SystemExit(1) from None
