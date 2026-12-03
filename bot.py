
import os
import re
import json
import asyncio
import logging
import aiohttp

from urllib.parse import urlparse

from aiogram import Bot, Dispatcher, F
from aiogram.types import Message, BufferedInputFile
from aiogram.filters import CommandStart


# ==================================================
# НАСТРОЙКИ
# ==================================================

BOT_TOKEN = os.getenv("BOT_TOKEN", "")
RAPID_API_KEY = os.getenv("RAPID_API_KEY", "")

RAPID_API_HOST = "youtube-media-downloader.p.rapidapi.com"
RAPID_API_URL = f"https://{RAPID_API_HOST}/v2/video/details"

MAX_FILE_SIZE = 50 * 1024 * 1024

# Тайм-ауты
TIMEOUT = aiohttp.ClientTimeout(
    total=600,
    connect=30,
    sock_connect=30,
    sock_read=180
)

# Ограничение одновременных загрузок
download_semaphore = asyncio.Semaphore(1)


# ==================================================
# ЛОГИРОВАНИЕ
# ==================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logger = logging.getLogger(__name__)


# ==================================================
# TELEGRAM
# ==================================================

bot = Bot(token=BOT_TOKEN)
dp = Dispatcher()


# ==================================================
# ВСПОМОГАТЕЛЬНЫЕ ФУНКЦИИ
# ==================================================

def extract_video_id(url: str):
    patterns = [
        r"(?:youtube\.com/watch\?v=)([a-zA-Z0-9_-]{11})",
        r"(?:youtu\.be/)([a-zA-Z0-9_-]{11})",
        r"(?:youtube\.com/shorts/)([a-zA-Z0-9_-]{11})",
        r"(?:youtube\.com/embed/)([a-zA-Z0-9_-]{11})",
    ]

    for pattern in patterns:
        match = re.search(pattern, url)

        if match:
            return match.group(1)

    return None


def safe_error_text(value, limit=400):
    """Скрывает URL и потенциально секретные параметры."""

    value = str(value)

    value = re.sub(
        r"https?://\S+",
        "[URL скрыт]",
        value
    )

    value = re.sub(
        r"(?i)(signature|sig|token|key|api_key)=([^&\s]+)",
        r"\1=[СКРЫТО]",
        value
    )

    return value[:limit]


def collect_audio_candidates(data):
    candidates = []
    seen = set()

    audio_extensions = {
        "mp3", "m4a", "aac", "ogg",
        "opus", "webm", "weba", "wav"
    }

    def walk(obj):

        if isinstance(obj, dict):

            url = (
                obj.get("url")
                or obj.get("downloadUrl")
                or obj.get("download_url")
                or obj.get("link")
                or obj.get("src")
            )

            if isinstance(url, str) and url.startswith("http"):

                mime = str(
                    obj.get("mimeType")
                    or obj.get("mime_type")
                    or obj.get("type")
                    or ""
                ).lower()

                extension = str(
                    obj.get("extension")
                    or obj.get("ext")
                    or ""
                ).lower().replace(".", "")

                if not extension:
                    extension = urlparse(url).path.split(".")[-1].lower()

                if "audio" in mime or extension in audio_extensions:

                    if url not in seen:

                        seen.add(url)

                        bitrate = (
                            obj.get("bitrate")
                            or obj.get("audioBitrate")
                            or obj.get("bit_rate")
                            or 0
                        )

                        try:
                            bitrate = int(bitrate)
                        except (TypeError, ValueError):
                            bitrate = 0

                        candidates.append({
                            "url": url,
                            "mime": mime,
                            "extension": extension,
                            "bitrate": bitrate
                        })

            for value in obj.values():
                walk(value)

        elif isinstance(obj, list):

            for item in obj:
                walk(item)

    walk(data)

    candidates.sort(
        key=lambda item: item["bitrate"],
        reverse=True
    )

    return candidates


async def send_debug(message: Message, lines: list):

    debug_text = (
        "🔧 ОТЛАДКА ЗАГРУЗКИ\n\n"
        + "\n".join(lines)
    )

    # Telegram ограничивает длину сообщения
    debug_text = debug_text[:3900]

    try:
        await message.answer(debug_text)
    except Exception:
        logger.exception("Не удалось отправить отладку")


# ==================================================
# СКАЧИВАНИЕ ФАЙЛА ЧАСТЯМИ
# ==================================================

async def download_file(session, url, candidate, debug):

    host = urlparse(url).hostname or "unknown"

    debug.append(f"\nСервер: {host}")
    debug.append(f"Формат: {candidate['extension']}")

    audio_chunks = []
    downloaded = 0

    async with session.get(
        url,
        headers={
            "User-Agent": "Mozilla/5.0"
        },
        allow_redirects=True
    ) as response:

        debug.append(f"HTTP: {response.status}")

        content_type = response.headers.get(
            "Content-Type", "unknown"
        )

        content_length = response.headers.get(
            "Content-Length", "unknown"
        )

        final_host = urlparse(str(response.url)).hostname

        debug.append(f"Content-Type: {content_type}")
        debug.append(f"Content-Length: {content_length}")
        debug.append(f"Final host: {final_host}")

        if response.status != 200:

            error_body = await response.text()

            debug.append(
                "Ответ сервера: "
                + safe_error_text(error_body)
            )

            return None

        # Читаем файл частями
        async for chunk in response.content.iter_chunked(
            256 * 1024
        ):

            audio_chunks.append(chunk)
            downloaded += len(chunk)

            # Проверка размера
            if downloaded > MAX_FILE_SIZE:

                debug.append("Файл превышает лимит 50 МБ.")
                return None

            # Логирование каждого примерно 1 МБ
            if downloaded // (1024 * 1024) != (
                downloaded - len(chunk)
            ) // (1024 * 1024):

                logger.info(
                    "Download progress: %s bytes",
                    downloaded
                )

        debug.append(
            f"Получено байт: {downloaded}"
        )

        if downloaded == 0:
            debug.append("Получен пустой файл.")
            return None

        if (
            "text/html" in content_type.lower()
            or b"<html" in b"".join(audio_chunks[:1]).lower()
        ):

            debug.append(
                "Вместо аудио получена HTML-страница."
            )

            return None

        return b"".join(audio_chunks)


# ==================================================
# ОСНОВНАЯ ЗАГРУЗКА
# ==================================================

async def download_audio(video_url: str, message: Message):

    debug = []

    video_id = extract_video_id(video_url)

    if not video_id:

        await message.answer(
            "Не удалось определить ID видео."
        )

        return

    debug.append(f"Video ID: {video_id}")
    debug.append(f"API host: {RAPID_API_HOST}")

    headers = {
        "X-RapidAPI-Key": RAPID_API_KEY,
        "X-RapidAPI-Host": RAPID_API_HOST
    }

    async with aiohttp.ClientSession(
        timeout=TIMEOUT
    ) as session:

        # ------------------------------------------
        # 1. ЗАПРОС API
        # ------------------------------------------

        debug.append("\n1. ЗАПРОС API")

        params = {
            "videoId": video_id,
            "urlAccess": "normal",
            "videos": "false",
            "audios": "true"
        }

        try:

            async with session.get(
                RAPID_API_URL,
                headers=headers,
                params=params
            ) as response:

                api_status = response.status

                response_text = await response.text()

                debug.append(
                    f"API HTTP: {api_status}"
                )

                debug.append(
                    "API Content-Type: "
                    + response.headers.get(
                        "Content-Type", "unknown"
                    )
                )

                if api_status != 200:

                    debug.append(
                        "API ERROR: "
                        + safe_error_text(response_text)
                    )

                    await send_debug(message, debug)
                    return

                try:

                    data = json.loads(response_text)

                except json.JSONDecodeError:

                    debug.append("API вернул невалидный JSON.")

                    await send_debug(message, debug)
                    return

        except Exception as error:

            debug.append(
                f"Ошибка API: {type(error).__name__}"
            )

            debug.append(
                safe_error_text(error)
            )

            await send_debug(message, debug)
            return

        # ------------------------------------------
        # 2. ПОИСК АУДИО
        # ------------------------------------------

        candidates = collect_audio_candidates(data)

        debug.append("\n2. ПОИСК АУДИО")
        debug.append(
            f"Найдено аудиоссылок: {len(candidates)}"
        )

        if not candidates:

            debug.append("Аудиоссылки не найдены.")

            if isinstance(data, dict):

                debug.append(
                    "Ключи API: "
                    + ", ".join(
                        str(key)
                        for key in list(data.keys())[:30]
                    )
                )

            await send_debug(message, debug)
            return

        for index, candidate in enumerate(
            candidates[:10], 1
        ):

            host = urlparse(
                candidate["url"]
            ).hostname or "unknown"

            debug.append(
                f"{index}. "
                f"ext={candidate['extension']}, "
                f"mime={candidate['mime'] or 'unknown'}, "
                f"bitrate={candidate['bitrate']}, "
                f"host={host}"
            )

        # ------------------------------------------
        # 3. СКАЧИВАНИЕ
        # ------------------------------------------

        debug.append("\n3. ПОПЫТКИ СКАЧИВАНИЯ")

        last_error = "Неизвестная ошибка"

        for index, candidate in enumerate(
            candidates[:5], 1
        ):

            debug.append(f"\nПопытка #{index}")

            try:

                audio_data = await download_file(
                    session,
                    candidate["url"],
                    candidate,
                    debug
                )

                if audio_data is None:

                    last_error = "Не удалось получить аудио"
                    continue

                extension = (
                    candidate["extension"] or "audio"
                )

                filename = f"{video_id}.{extension}"

                debug.append("ЗАГРУЗКА УСПЕШНА")

                # ----------------------------------
                # ОТПРАВКА В TELEGRAM
                # ----------------------------------

                await message.answer_audio(
                    audio=BufferedInputFile(
                        audio_data,
                        filename=filename
                    ),
                    caption="Готово."
                )

                return

            except asyncio.TimeoutError:

                last_error = "Timeout"

                debug.append(
                    "Истекло время ожидания загрузки."
                )

                logger.warning(
                    "Timeout while downloading audio"
                )

            except Exception as error:

                last_error = type(error).__name__

                debug.append(
                    f"Исключение: {type(error).__name__}"
                )

                debug.append(
                    safe_error_text(error)
                )

                logger.exception(
                    "Download attempt failed"
                )

        # ------------------------------------------
        # 4. ИТОГ
        # ------------------------------------------

        debug.append("\n4. ИТОГ")

        debug.append(
            f"Все попытки неудачны. "
            f"Последняя ошибка: {last_error}"
        )

        await send_debug(message, debug)


# ==================================================
# TELEGRAM HANDLERS
# ==================================================

@dp.message(CommandStart())
async def start_handler(message: Message):

    await message.answer(
        "Отправь ссылку на YouTube-видео или Shorts."
    )


@dp.message(F.text)
async def video_handler(message: Message):

    url = message.text.strip()

    if (
        "youtube.com" not in url
        and "youtu.be" not in url
    ):

        await message.answer(
            "Отправь ссылку на YouTube."
        )

        return

    async with download_semaphore:

        status_message = await message.answer(
            "Получаю информацию и загружаю аудио..."
        )

        try:

            await download_audio(
                url,
                message
            )

        except Exception as error:

            logger.exception(
                "Unhandled bot error"
            )

            await message.answer(
                "Внутренняя ошибка: "
                + type(error).__name__
            )

        finally:

            try:
                await status_message.delete()
            except Exception:
                pass


# ==================================================
# ЗАПУСК
# ==================================================

async def main():

    if not BOT_TOKEN:
        raise RuntimeError(
            "Не задан BOT_TOKEN в Railway Variables"
        )

    if not RAPID_API_KEY:
        raise RuntimeError(
            "Не задан RAPID_API_KEY в Railway Variables"
        )

    await bot.delete_webhook(
        drop_pending_updates=True
    )

    logger.info("Bot started successfully")

    await dp.start_polling(bot)


if __name__ == "__main__":
    asyncio.run(main())
