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
from aiogram.exceptions import TelegramBadRequest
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
RAPID_API_HOST = "youtube-mp36.p.rapidapi.com"
RAPID_API_URL = f"https://{RAPID_API_HOST}/dl"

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


def make_progress_bar(percent: int) -> str:
    percent = max(0, min(100, int(percent or 0)))
    filled = percent // 10
    empty = 10 - filled
    return f"[{'■' * filled}{'□' * empty}] {percent}%"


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

    status = await message.answer("<i>Анализирую видео...</i>")

    async with download_lock:
        headers = {
            "x-rapidapi-key": RAPID_API_KEY,
            "x-rapidapi-host": RAPID_API_HOST,
        }
        params = {"id": video_id}

        try:
            async with aiohttp.ClientSession() as session:
                for _ in range(30):
                    async with session.get(
                        RAPID_API_URL, headers=headers, params=params, timeout=30
                    ) as resp:
                        if resp.status != 200:
                            await status.edit_text("<b>Сервер конвертации недоступен</b>")
                            return
                        data = await resp.json()

                    api_status = data.get("status")
                    if api_status in ("ok", "success") and data.get("link"):
                        break
                    if api_status == "processing":
                        bar = make_progress_bar(data.get("progress", 0))
                        try:
                            await status.edit_text(
                                f"<i>Обработка аудио...</i>\n<code>{bar}</code>"
                            )
                        except TelegramBadRequest:
                            pass
                        await asyncio.sleep(5)
                    else:
                        await status.edit_text("<b>Не удалось обработать видео</b>")
                        return
                else:
                    await status.edit_text("<b>Превышено время ожидания</b>")
                    return

            download_link = data["link"]
            title = (data.get("title") or "Аудиодорожка").strip()
            safe_title = re.sub(r'[\\/*?:"<>|]+', "_", title)[:80] or "audio"

            await status.edit_text("<i>Скачиваю аудиофайл...</i>")

            tmp_dir = Path(tempfile.mkdtemp(prefix="yt_mp3_"))
            try:
                mp3_path = tmp_dir / f"{safe_title}.mp3"

                async with aiohttp.ClientSession(
                    headers={"User-Agent": "Mozilla/5.0"}
                ) as dl_session:
                    async with dl_session.get(
                        download_link, timeout=120, allow_redirects=True
                    ) as dl_resp:
                        if dl_resp.status != 200:
                            raise RuntimeError(
                                f"Не удалось скачать файл (HTTP {dl_resp.status})"
                            )
                        with open(mp3_path, "wb") as f:
                            async for chunk in dl_resp.content.iter_chunked(64 * 1024):
                                f.write(chunk)

                if not mp3_path.exists() or mp3_path.stat().st_size == 0:
                    raise RuntimeError("Скачанный файл пустой")

                size_mb = mp3_path.stat().st_size / (1024 * 1024)
                if size_mb > 50:
                    raise RuntimeError(
                        f"Файл слишком большой для отправки ({size_mb:.1f} МБ)"
                    )

                await status.edit_text("<i>Отправляю файл...</i>")

                audio_kb = InlineKeyboardMarkup(
                    inline_keyboard=[[InlineKeyboardButton(text="Оригинал", url=url)]]
                )
                await message.answer_audio(
                    audio=FSInputFile(mp3_path, filename=f"{safe_title}.mp3"),
                    title=title,
                    performer="YouTube",
                    reply_markup=audio_kb,
                )
                await status.delete()
            finally:
                shutil.rmtree(tmp_dir, ignore_errors=True)

        except Exception as e:
            log.exception("Ошибка при скачивании аудио")
            await status.edit_text(f"<b>Ошибка</b>\n<i>{str(e)[:200]}</i>")


async def main():
    if not BOT_TOKEN:
        raise SystemExit("Не задан BOT_TOKEN!")
    await bot.delete_webhook(drop_pending_updates=True)
    log.info("YouTube audio бот запущен")
    await dp.start_polling(bot)


if __name__ == "__main__":
    asyncio.run(main())
