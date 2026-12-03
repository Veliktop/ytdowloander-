import asyncio
import logging
import os
import re
import shutil
import tempfile
from pathlib import Path

import aiohttp
from aiogram import Bot, Dispatcher, F
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.filters import Command
from aiogram.types import (
    FSInputFile,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Message,
    ReplyKeyboardRemove,
)

BOT_TOKEN = os.getenv("BOT_TOKEN", "")
RAPID_API_KEY = os.getenv(
    "RAPID_API_KEY",
    "b42c075aa9msh4b0379afd95348ep137067jsn4fd80edc3904",
)
RAPID_API_HOST = "youtube-media-downloader.p.rapidapi.com"
RAPID_API_URL = f"https://{RAPID_API_HOST}/v2/video/details"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("yt_audio_bot")

bot = Bot(token=BOT_TOKEN, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
dp = Dispatcher()
download_lock = asyncio.Semaphore(1)


def extract_video_id(url: str) -> str | None:
    match = re.search(r"(?:v=|youtu\.be/|/embed/|/shorts/)([\w-]{11})", url)
    return match.group(1) if match else None


def extract_title(data: dict) -> str:
    for key in ("title", "name"):
        val = data.get(key)
        if isinstance(val, str) and val.strip():
            return val.strip()
    for block_key in ("video", "videoDetails", "details", "info", "data"):
        block = data.get(block_key)
        if isinstance(block, dict):
            for key in ("title", "name"):
                val = block.get(key)
                if isinstance(val, str) and val.strip():
                    return val.strip()
    return "Аудиодорожка"


def collect_audio_candidates(obj) -> list[dict]:
    found: list[dict] = []

    def walk(node):
        if isinstance(node, dict):
            url = None
            for k in ("url", "downloadUrl", "link", "src"):
                v = node.get(k)
                if isinstance(v, str) and v.startswith(("http://", "https://")):
                    url = v
                    break
            mime = str(node.get("mimeType") or node.get("mime") or "").lower()
            ext = str(node.get("extension") or node.get("ext") or "").lower()
            bitrate = node.get("bitrate") or node.get("audioBitrate") or 0
            try:
                bitrate_num = int(bitrate)
            except Exception:
                bitrate_num = 0

            if url and ("audio" in mime or ext in ("mp3", "m4a", "aac", "ogg", "opus", "webm")):
                found.append(
                    {
                        "url": url,
                        "ext": ext or ("m4a" if "mp4" in mime else "mp3"),
                        "bitrate": bitrate_num,
                    }
                )
            for v in node.values():
                walk(v)
        elif isinstance(node, list):
            for item in node:
                walk(item)

    walk(obj)
    found.sort(key=lambda x: x["bitrate"], reverse=True)
    return found


@dp.message(Command("start"))
async def cmd_start(message: Message):
    await message.answer(
        "<b>YouTube → MP3</b>",
        reply_markup=ReplyKeyboardRemove(),
    )


@dp.message(F.text.contains("youtu"))
async def handle_youtube(message: Message):
    url = message.text.strip().split()[0]
    video_id = extract_video_id(url)

    if not video_id:
        await message.answer("<b>Не удалось распознать ссылку</b>")
        return

    status = await message.answer("<i>Получаю аудио...</i>")

    async with download_lock:
        headers = {
            "x-rapidapi-key": RAPID_API_KEY,
            "x-rapidapi-host": RAPID_API_HOST,
        }
        params = {
            "videoId": video_id,
            "urlAccess": "normal",
            "videos": "false",
            "audios": "true",
        }

        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(
                    RAPID_API_URL, headers=headers, params=params, timeout=45
                ) as resp:
                    if resp.status != 200:
                        text = await resp.text()
                        log.warning("API HTTP %s: %s", resp.status, text[:300])
                        await status.edit_text(
                            f"<b>Ошибка API (HTTP {resp.status})</b>"
                        )
                        return
                    data = await resp.json()

            candidates = collect_audio_candidates(data)
            if not candidates:
                log.warning("Аудио не найдено в ответе: %s", str(data)[:800])
                await status.edit_text("<b>Аудиопоток не найден в ответе API</b>")
                return

            title = extract_title(data)
            safe_title = re.sub(r'[\\/*?:"<>|]+', "_", title)[:80] or "audio"

            await status.edit_text("<i>Скачиваю аудиофайл...</i>")

            tmp_dir = Path(tempfile.mkdtemp(prefix="yt_aud_"))
            try:
                downloaded_path: Path | None = None
                last_err = ""

                async with aiohttp.ClientSession(
                    headers={"User-Agent": "Mozilla/5.0"}
                ) as dl_session:
                    for cand in candidates[:4]:
                        ext = cand["ext"] if cand["ext"] in ("mp3", "m4a", "ogg", "opus") else "m4a"
                        file_path = tmp_dir / f"{safe_title}.{ext}"
                        try:
                            async with dl_session.get(
                                cand["url"], timeout=120, allow_redirects=True
                            ) as dl_resp:
                                if dl_resp.status != 200:
                                    last_err = f"HTTP {dl_resp.status}"
                                    continue
                                with open(file_path, "wb") as f:
                                    async for chunk in dl_resp.content.iter_chunked(64 * 1024):
                                        f.write(chunk)
                            if file_path.exists() and file_path.stat().st_size > 0:
                                downloaded_path = file_path
                                break
                        except Exception as e:
                            last_err = str(e)
                            continue

                if not downloaded_path:
                    raise RuntimeError(f"Не удалось скачать аудио ({last_err})")

                size_mb = downloaded_path.stat().st_size / (1024 * 1024)
                if size_mb > 50:
                    raise RuntimeError(
                        f"Файл слишком большой для Telegram ({size_mb:.1f} МБ)"
                    )

                await status.edit_text("<i>Отправляю файл...</i>")

                audio_kb = InlineKeyboardMarkup(
                    inline_keyboard=[[InlineKeyboardButton(text="Оригинал", url=url)]]
                )
                await message.answer_audio(
                    audio=FSInputFile(
                        downloaded_path, filename=downloaded_path.name
                    ),
                    title=title,
                    performer="YouTube",
                    reply_markup=audio_kb,
                )
                await status.delete()
            finally:
                shutil.rmtree(tmp_dir, ignore_errors=True)

        except Exception as e:
            log.exception("Ошибка при обработке видео")
            await status.edit_text(f"<b>Ошибка</b>\n<i>{str(e)[:200]}</i>")


async def main():
    if not BOT_TOKEN:
        raise SystemExit("Не задан BOT_TOKEN!")
    await bot.delete_webhook(drop_pending_updates=True)
    log.info("YouTube audio бот запущен")
    await dp.start_polling(bot)


if __name__ == "__main__":
    asyncio.run(main())
