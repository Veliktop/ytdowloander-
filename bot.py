
import os
import re
import asyncio
import logging

from urllib.parse import urlparse

import aiohttp

from aiogram import Bot, Dispatcher, F
from aiogram.types import Message, BufferedInputFile
from aiogram.filters import CommandStart


# ==================================================
# CONFIG
# ==================================================

BOT_TOKEN = os.getenv("BOT_TOKEN", "")
RAPID_API_KEY = os.getenv("RAPID_API_KEY", "")

RAPID_API_HOST = "youtube-media-downloader.p.rapidapi.com"
RAPID_API_URL = f"https://{RAPID_API_HOST}/v2/video/details"

MAX_FILE_SIZE = 50 * 1024 * 1024

MAX_DOWNLOAD_ATTEMPTS = 3
CHUNK_SIZE = 256 * 1024

DOWNLOAD_TIMEOUT = aiohttp.ClientTimeout(
    total=180,
    connect=20,
    sock_connect=20,
    sock_read=45
)

API_TIMEOUT = aiohttp.ClientTimeout(
    total=40,
    connect=15,
    sock_connect=15,
    sock_read=30
)

download_semaphore = asyncio.Semaphore(1)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logger = logging.getLogger(__name__)

dp = Dispatcher()


# ==================================================
# HELPERS
# ==================================================

def extract_video_id(url):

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


def safe_error_text(value, limit=350):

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
                            or obj.get("audio_bitrate")
                            or obj.get("bit_rate")
                            or 0
                        )

                        size = (
                            obj.get("contentLength")
                            or obj.get("content_length")
                            or obj.get("fileSize")
                            or obj.get("filesize")
                            or obj.get("size")
                            or 0
                        )

                        try:
                            bitrate = int(bitrate)
                        except (TypeError, ValueError):
                            bitrate = 0

                        try:
                            size = int(size)
                        except (TypeError, ValueError):
                            size = 0

                        candidates.append({
                            "url": url,
                            "mime": mime,
                            "extension": extension,
                            "bitrate": bitrate,
                            "size": size
                        })

            for value in obj.values():
                walk(value)

        elif isinstance(obj, list):

            for item in obj:
                walk(item)

    walk(data)

    candidates.sort(
        key=lambda item: (
            item["size"] == 0,
            item["size"] if item["size"] else 0
        )
    )

    return candidates


async def send_debug(message, lines):

    text = "🔧 ОТЛАДКА ЗАГРУЗКИ\n\n" + "\n".join(lines)

    try:
        await message.answer(text[:3900])
    except Exception:
        logger.exception("Cannot send debug message")


# ==================================================
# RANGE PARSING
# ==================================================

def parse_content_range(value):

    if not value:
        return None

    match = re.match(
        r"bytes\s+(\d+)-(\d+)/(\d+|\*)",
        value.strip(),
        re.IGNORECASE
    )

    if not match:
        return None

    start = int(match.group(1))
    end = int(match.group(2))

    total = match.group(3)

    if total == "*":
        total = None
    else:
        total = int(total)

    return start, end, total


# ==================================================
# DOWNLOAD
# ==================================================

async def download_file(session, candidate, debug):

    url = candidate["url"]
    host = urlparse(url).hostname or "unknown"

    debug.append(f"Сервер: {host}")
    debug.append(f"Формат: {candidate['extension']}")

    buffer = bytearray()
    expected_size = candidate.get("size") or None

    for attempt in range(1, MAX_DOWNLOAD_ATTEMPTS + 1):

        offset = len(buffer)

        debug.append(f"\nПопытка загрузки #{attempt}")
        debug.append(f"Уже получено: {offset} байт")

        headers = {
            "User-Agent": "Mozilla/5.0",
            "Accept-Encoding": "identity"
        }

        if offset > 0:
            headers["Range"] = f"bytes={offset}-"

        try:

            async with session.get(
                url,
                headers=headers,
                allow_redirects=True,
                timeout=DOWNLOAD_TIMEOUT
            ) as response:

                debug.append(f"HTTP: {response.status}")

                debug.append(
                    "Content-Type: "
                    + response.headers.get("Content-Type", "unknown")
                )

                debug.append(
                    "Accept-Ranges: "
                    + response.headers.get("Accept-Ranges", "unknown")
                )

                debug.append(
                    "Content-Range: "
                    + response.headers.get("Content-Range", "unknown")
                )

                debug.append(
                    "Final host: "
                    + (urlparse(str(response.url)).hostname or "unknown")
                )

                if response.status == 416:

                    if (
                        expected_size is not None
                        and len(buffer) == expected_size
                    ):
                        return bytes(buffer)

                    return None

                if response.status not in (200, 206):

                    error_body = await response.text()

                    debug.append(
                        "Ответ сервера: "
                        + safe_error_text(error_body)
                    )

                    return None

                if response.status == 206:

                    content_range = parse_content_range(
                        response.headers.get("Content-Range")
                    )

                    if content_range is None:
                        debug.append("Некорректный Content-Range.")
                        return None

                    range_start, range_end, range_total = content_range

                    if range_start != offset:
                        debug.append(
                            f"Неверное начало диапазона: {range_start}, "
                            f"ожидалось {offset}."
                        )
                        return None

                    if range_total is not None:
                        expected_size = range_total

                elif offset > 0 and response.status == 200:

                    debug.append(
                        "Сервер не поддерживает продолжение. "
                        "Начинаем загрузку заново."
                    )

                    buffer.clear()
                    offset = 0

                    content_length = response.headers.get("Content-Length")

                    if content_length and content_length.isdigit():
                        expected_size = int(content_length)

                else:

                    content_length = response.headers.get("Content-Length")

                    if content_length and content_length.isdigit():
                        expected_size = int(content_length)

                if (
                    expected_size is not None
                    and expected_size > MAX_FILE_SIZE
                ):
                    debug.append("Файл превышает лимит 50 МБ.")
                    return None

                previous_mb = len(buffer) // (1024 * 1024)

                async for chunk in response.content.iter_chunked(CHUNK_SIZE):

                    buffer.extend(chunk)

                    if len(buffer) > MAX_FILE_SIZE:
                        debug.append("Файл превысил лимит 50 МБ.")
                        return None

                    current_mb = len(buffer) // (1024 * 1024)

                    if current_mb > previous_mb:
                        previous_mb = current_mb

                        logger.info(
                            "Download progress: %s / %s bytes",
                            len(buffer),
                            expected_size or "unknown"
                        )

                if (
                    expected_size is not None
                    and len(buffer) != expected_size
                ):

                    debug.append(
                        f"Неполный файл: {len(buffer)} "
                        f"из {expected_size} байт."
                    )

                    continue

                if not buffer:
                    debug.append("Получен пустой файл.")
                    return None

                content_type = response.headers.get(
                    "Content-Type", ""
                ).lower()

                if "text/html" in content_type:
                    debug.append("Вместо аудио получен HTML.")
                    return None

                debug.append(
                    f"Успешно получено: {len(buffer)} байт"
                )

                return bytes(buffer)

        except asyncio.TimeoutError:

            debug.append(
                "Тайм-аут. Пробуем продолжить загрузку."
            )

            logger.warning(
                "Download timeout. Received %s bytes",
                len(buffer)
            )

        except (
            aiohttp.ClientPayloadError,
            aiohttp.ClientConnectionError,
            ConnectionError,
            OSError
        ) as error:

            debug.append(
                f"Обрыв соединения: {type(error).__name__}"
            )

            debug.append(safe_error_text(error))

            logger.warning(
                "Connection interrupted: %s, received %s bytes",
                type(error).__name__,
                len(buffer)
            )

        except Exception as error:

            debug.append(f"Ошибка: {type(error).__name__}")
            debug.append(safe_error_text(error))

            logger.exception("Unexpected download error")

            return None

    debug.append("Исчерпаны попытки продолжения загрузки.")

    return None


# ==================================================
# CONVERT TO MP3
# ==================================================

async def convert_to_mp3(audio_data, debug):

    process = None

    try:

        debug.append("\nКОНВЕРТАЦИЯ В MP3")

        process = await asyncio.create_subprocess_exec(
            "ffmpeg",
            "-hide_banner",
            "-loglevel", "error",
            "-i", "pipe:0",
            "-map", "0:a:0",
            "-vn",
            "-c:a", "libmp3lame",
            "-b:a", "128k",
            "-ar", "44100",
            "-ac", "2",
            "-f", "mp3",
            "pipe:1",
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE
        )

        mp3_data, error = await asyncio.wait_for(
            process.communicate(input=audio_data),
            timeout=180
        )

        if process.returncode != 0:

            debug.append("FFmpeg не смог обработать аудио.")

            debug.append(
                safe_error_text(
                    error.decode("utf-8", errors="replace")
                )
            )

            return None

        if not mp3_data:
            debug.append("FFmpeg вернул пустой MP3.")
            return None

        if len(mp3_data) > MAX_FILE_SIZE:
            debug.append("MP3 превышает лимит 50 МБ.")
            return None

        debug.append("Конвертация успешна.")
        debug.append(f"Размер MP3: {len(mp3_data)} байт")

        return mp3_data

    except FileNotFoundError:

        debug.append("FFmpeg не установлен на Railway.")
        logger.exception("FFmpeg executable not found")

        return None

    except asyncio.TimeoutError:

        debug.append("Превышено время конвертации.")

        if process and process.returncode is None:
            process.kill()
            await process.wait()

        return None

    except Exception as error:

        debug.append(
            f"Ошибка конвертации: {type(error).__name__}"
        )

        debug.append(safe_error_text(error))

        logger.exception("FFmpeg conversion error")

        return None


# ==================================================
# API REQUEST
# ==================================================

async def get_audio_candidates(session, video_id, debug):

    params = {
        "videoId": video_id,
        "urlAccess": "normal",
        "videos": "false",
        "audios": "true"
    }

    headers = {
        "X-RapidAPI-Key": RAPID_API_KEY,
        "X-RapidAPI-Host": RAPID_API_HOST
    }

    async with session.get(
        RAPID_API_URL,
        headers=headers,
        params=params,
        timeout=API_TIMEOUT
    ) as response:

        debug.append(f"API HTTP: {response.status}")

        if response.status != 200:

            error_body = await response.text()

            debug.append(safe_error_text(error_body))

            return None

        data = await response.json(content_type=None)

        return collect_audio_candidates(data)


# ==================================================
# MAIN DOWNLOAD
# ==================================================

async def download_audio(video_url, message):

    debug = []

    video_id = extract_video_id(video_url)

    if not video_id:

        await message.answer("Не удалось определить ID видео.")

        return

    debug.append(f"Video ID: {video_id}")
    debug.append(f"API host: {RAPID_API_HOST}")

    connector = aiohttp.TCPConnector(
        limit=5,
        ttl_dns_cache=300
    )

    async with aiohttp.ClientSession(
        connector=connector
    ) as session:

        # API

        debug.append("\n1. ЗАПРОС API")

        try:

            candidates = await get_audio_candidates(
                session,
                video_id,
                debug
            )

        except Exception as error:

            debug.append(
                f"Ошибка API: {type(error).__name__}"
            )

            debug.append(safe_error_text(error))

            await send_debug(message, debug)

            return

        if candidates is None:

            await send_debug(message, debug)

            return

        # CANDIDATES

        debug.append("\n2. АУДИОПОТОКИ")
        debug.append(f"Найдено: {len(candidates)}")

        if not candidates:

            debug.append("Аудиопотоки не найдены.")

            await send_debug(message, debug)

            return

        for index, candidate in enumerate(candidates[:10], 1):

            host = urlparse(candidate["url"]).hostname or "unknown"

            debug.append(
                f"{index}. "
                f"{candidate['extension']} | "
                f"{candidate['mime']} | "
                f"bitrate={candidate['bitrate']} | "
                f"size={candidate['size']} | "
                f"{host}"
            )

        # DOWNLOAD

        debug.append("\n3. ЗАГРУЗКА")

        downloaded_file = None

        for index, candidate in enumerate(candidates[:2], 1):

            debug.append(f"\nПоток #{index}")

            downloaded_file = await download_file(
                session,
                candidate,
                debug
            )

            if downloaded_file:
                break

        # CONVERT AND SEND

        if downloaded_file:

            debug.append("\nЗагрузка завершена.")
            debug.append(
                f"Исходный размер: {len(downloaded_file)} байт"
            )

            mp3_file = await convert_to_mp3(
                downloaded_file,
                debug
            )

            if not mp3_file:

                await send_debug(message, debug)

                return

            try:

                await message.answer_audio(
                    audio=BufferedInputFile(
                        mp3_file,
                        filename=f"{video_id}.mp3"
                    ),
                    caption="Готово."
                )

                logger.info(
                    "MP3 sent successfully: %s bytes",
                    len(mp3_file)
                )

                return

            except Exception as error:

                debug.append(
                    "Ошибка отправки Telegram: "
                    + type(error).__name__
                )

                debug.append(safe_error_text(error))

                logger.exception("Telegram send error")

                await send_debug(message, debug)

                return

        debug.append("\nИТОГ: не удалось скачать аудио.")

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
            "Получаю аудио..."
        )

        try:

            await download_audio(
                url,
                message
            )

        except Exception as error:

            logger.exception("Unhandled bot error")

            await message.answer(
                "Ошибка бота: "
                + type(error).__name__
            )

        finally:

            try:
                await status_message.delete()
            except Exception:
                pass


# ==================================================
# STARTUP DIAGNOSTICS
# ==================================================

async def main():

    logger.info("====================================")
    logger.info("BOT PROCESS STARTING")
    logger.info("Python version: %s", os.sys.version)
    logger.info("====================================")

    if not BOT_TOKEN:
        raise RuntimeError(
            "BOT_TOKEN не задан в Railway Variables"
        )

    if not RAPID_API_KEY:
        raise RuntimeError(
            "RAPID_API_KEY не задан в Railway Variables"
        )

    logger.info("Environment variables checked")

    # Проверяем FFmpeg
    try:

        process = await asyncio.create_subprocess_exec(
            "ffmpeg",
            "-version",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE
        )

        stdout, stderr = await asyncio.wait_for(
            process.communicate(),
            timeout=10
        )

        if process.returncode == 0:

            first_line = stdout.decode(
                "utf-8",
                errors="replace"
            ).splitlines()[0]

            logger.info("FFmpeg available: %s", first_line)

        else:

            logger.error(
                "FFmpeg check failed: %s",
                stderr.decode("utf-8", errors="replace")[:500]
            )

    except FileNotFoundError:

        logger.error("FFmpeg NOT FOUND")

    except Exception:

        logger.exception("FFmpeg check error")

    bot = Bot(token=BOT_TOKEN)

    try:

        logger.info("Checking Telegram connection...")

        me = await bot.get_me()

        logger.info(
            "Telegram connection successful. Bot: @%s",
            me.username
        )

        logger.info("Deleting old webhook...")

        await bot.delete_webhook(
            drop_pending_updates=True
        )

        logger.info("Starting polling...")

        await dp.start_polling(bot)

    finally:

        await bot.session.close()

        logger.info("Telegram session closed")


if __name__ == "__main__":

    print("=== BOT PROCESS STARTING ===", flush=True)

    try:

        asyncio.run(main())

    except KeyboardInterrupt:

        print("Bot stopped manually", flush=True)

    except Exception:

        logger.exception("FATAL STARTUP ERROR")

        raise

    finally:

        print("=== BOT PROCESS EXITED ===", flush=True)
