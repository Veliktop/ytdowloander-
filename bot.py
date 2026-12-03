import os
import re
import json
import asyncio
import logging
from urllib.parse import urlparse

import aiohttp

from aiogram import Bot, Dispatcher, F
from aiogram.filters import CommandStart
from aiogram.types import Message, BufferedInputFile


# ============================================================
# CONFIG
# ============================================================

BOT_TOKEN = os.getenv("BOT_TOKEN", "")

RAPID_API_KEY = os.getenv("RAPID_API_KEY", "")
RAPID_API_HOST = "youtube-media-downloader.p.rapidapi.com"
RAPID_API_URL = f"https://{RAPID_API_HOST}/v2/video/details"

# Регион, передаваемый RapidAPI.
# Для проверки Германии можно установить YOUTUBE_REGION=DE.
YOUTUBE_REGION = os.getenv("YOUTUBE_REGION", "US").upper()

MAX_FILE_SIZE = 50 * 1024 * 1024
MAX_DOWNLOAD_ATTEMPTS = 3
CHUNK_SIZE = 256 * 1024

API_TIMEOUT = aiohttp.ClientTimeout(
    total=45,
    connect=15,
    sock_read=30
)

DOWNLOAD_TIMEOUT = aiohttp.ClientTimeout(
    total=180,
    connect=30,
    sock_read=60
)

download_semaphore = asyncio.Semaphore(1)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logger = logging.getLogger(__name__)


# ============================================================
# BOT
# ============================================================

bot = Bot(token=BOT_TOKEN)
dp = Dispatcher()


# ============================================================
# HELPERS
# ============================================================

def extract_video_id(text: str):
    """Извлекает YouTube video ID из ссылки или текста."""

    patterns = [
        r"(?:youtube\.com/watch\?v=)([a-zA-Z0-9_-]{11})",
        r"(?:youtu\.be/)([a-zA-Z0-9_-]{11})",
        r"(?:youtube\.com/shorts/)([a-zA-Z0-9_-]{11})",
        r"(?:youtube\.com/embed/)([a-zA-Z0-9_-]{11})",
    ]

    for pattern in patterns:
        match = re.search(pattern, text)

        if match:
            return match.group(1)

    if re.fullmatch(r"[a-zA-Z0-9_-]{11}", text.strip()):
        return text.strip()

    return None


def safe_error_text(value: str, limit: int = 500):
    """Ограничивает размер текста ошибки."""

    if not value:
        return ""

    value = str(value).strip()

    if len(value) > limit:
        value = value[:limit] + "..."

    return value


def format_size(size):
    if not size:
        return "unknown"

    try:
        size = int(size)
    except (ValueError, TypeError):
        return "unknown"

    if size < 1024:
        return f"{size} B"

    if size < 1024 * 1024:
        return f"{size / 1024:.2f} KB"

    return f"{size / (1024 * 1024):.2f} MB"


def get_extension(url: str, item: dict):
    """Определяет расширение аудиофайла."""

    extension = (
        item.get("extension")
        or item.get("ext")
        or ""
    )

    if extension:
        extension = str(extension).lower().replace(".", "")

        if extension in ("m4a", "mp4"):
            return "m4a"

        if extension in ("webm", "weba"):
            return "weba"

        return extension

    mime = str(
        item.get("mimeType")
        or item.get("mime")
        or item.get("contentType")
        or ""
    ).lower()

    if "mp4" in mime:
        return "m4a"

    if "webm" in mime:
        return "weba"

    path = urlparse(url).path.lower()

    if path.endswith(".m4a"):
        return "m4a"

    if path.endswith(".webm"):
        return "weba"

    return "bin"


# ============================================================
# AUDIO CANDIDATES
# ============================================================

def collect_audio_candidates(data):
    """
    Рекурсивно собирает аудиопотоки из ответа API.
    Поддерживает разные варианты структуры JSON.
    """

    candidates = []
    seen_urls = set()

    def walk(obj, audio_context=False):
        if isinstance(obj, dict):

            current_audio_context = audio_context

            for key in obj.keys():
                if str(key).lower() in (
                    "audio",
                    "audios",
                    "audioformats",
                    "audioformatslist",
                    "audiofiles",
                    "audiostreams",
                ):
                    current_audio_context = True

            url = (
                obj.get("url")
                or obj.get("downloadUrl")
                or obj.get("download_url")
                or obj.get("link")
            )

            if isinstance(url, str) and url.startswith("http"):
                mime = str(
                    obj.get("mimeType")
                    or obj.get("mime")
                    or obj.get("contentType")
                    or ""
                ).lower()

                extension = get_extension(url, obj)

                is_audio = (
                    current_audio_context
                    or mime.startswith("audio/")
                    or extension in ("m4a", "weba", "webm", "mp3", "aac", "opus")
                )

                if is_audio and url not in seen_urls:
                    seen_urls.add(url)

                    size = (
                        obj.get("size")
                        or obj.get("contentLength")
                        or obj.get("fileSize")
                    )

                    bitrate = (
                        obj.get("bitrate")
                        or obj.get("audioBitrate")
                        or 0
                    )

                    try:
                        bitrate = int(bitrate)
                    except (ValueError, TypeError):
                        bitrate = 0

                    try:
                        size = int(size) if size else None
                    except (ValueError, TypeError):
                        size = None

                    candidates.append({
                        "url": url,
                        "mime": mime,
                        "extension": extension,
                        "size": size,
                        "bitrate": bitrate,
                    })

            for key, value in obj.items():
                child_context = current_audio_context

                if str(key).lower() in (
                    "audio",
                    "audios",
                    "audioformats",
                    "audioformatslist",
                    "audiofiles",
                    "audiostreams",
                ):
                    child_context = True

                walk(value, child_context)

        elif isinstance(obj, list):
            for item in obj:
                walk(item, audio_context)

    walk(data)

    # Сначала потоки с известным размером, затем остальные.
    candidates.sort(
        key=lambda item: (
            item["size"] is None,
            item["size"] or 0
        )
    )

    return candidates


# ============================================================
# DEBUG
# ============================================================

async def send_debug(message: Message, debug: list):
    """Отправляет диагностическую информацию."""

    if not debug:
        return

    text = "\n".join(str(line) for line in debug)

    # Telegram ограничивает длину сообщения.
    if len(text) > 3900:
        text = text[:3900] + "\n...лог обрезан"

    try:
        await message.answer(
            "```text\n" + text + "\n```",
            parse_mode="Markdown"
        )
    except Exception:
        logger.exception("Не удалось отправить debug")


def parse_content_range(value: str):
    if not value:
        return None

    match = re.match(
        r"bytes\s+(\d+)-(\d+)/(\d+|\*)",
        value
    )

    if not match:
        return None

    start = int(match.group(1))
    end = int(match.group(2))

    total = None if match.group(3) == "*" else int(match.group(3))

    return start, end, total


# ============================================================
# DOWNLOAD
# ============================================================

async def download_file(url: str, debug: list):
    """
    Загружает аудиофайл.
    Записывает подробную информацию об ответе CDN.
    """

    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/131.0.0.0 Safari/537.36"
        ),
        "Accept": "*/*",
        "Accept-Encoding": "identity",
    }

    for attempt in range(1, MAX_DOWNLOAD_ATTEMPTS + 1):

        debug.append(
            f"\nПопытка загрузки: {attempt}/{MAX_DOWNLOAD_ATTEMPTS}"
        )

        try:
            async with aiohttp.ClientSession(
                timeout=DOWNLOAD_TIMEOUT,
                headers=headers
            ) as session:

                async with session.get(
                    url,
                    allow_redirects=True
                ) as response:

                    final_url = str(response.url)
                    final_host = urlparse(final_url).hostname or "unknown"

                    debug.append(
                        f"HTTP status: {response.status}"
                    )

                    debug.append(
                        f"Final host: {final_host}"
                    )

                    debug.append(
                        f"Content-Type: "
                        f"{response.headers.get('Content-Type', 'unknown')}"
                    )

                    debug.append(
                        f"Content-Length: "
                        f"{response.headers.get('Content-Length', 'unknown')}"
                    )

                    debug.append(
                        f"Accept-Ranges: "
                        f"{response.headers.get('Accept-Ranges', 'unknown')}"
                    )

                    debug.append(
                        f"Content-Range: "
                        f"{response.headers.get('Content-Range', 'unknown')}"
                    )

                    debug.append(
                        f"Redirects: {len(response.history)}"
                    )

                    if response.status not in (200, 206):

                        error_body = await response.text(
                            errors="replace"
                        )

                        debug.append(
                            "Ответ сервера: "
                            + (
                                safe_error_text(error_body)
                                or "[пустое тело]"
                            )
                        )

                        debug.append(
                            "Response headers: "
                            + str({
                                key: value
                                for key, value in response.headers.items()
                                if key.lower() in (
                                    "content-type",
                                    "content-length",
                                    "server",
                                    "x-guploader-uploadid",
                                    "www-authenticate",
                                    "accept-ranges",
                                    "content-range",
                                )
                            })
                        )

                        for redirect in response.history:
                            debug.append(
                                f"Redirect HTTP: {redirect.status}"
                            )

                        # 403 обычно не исправляется повторным запросом.
                        if response.status == 403:
                            debug.append(
                                "403 Forbidden: CDN отклонил запрос."
                            )
                            return None

                        if response.status in (429, 500, 502, 503, 504):
                            if attempt < MAX_DOWNLOAD_ATTEMPTS:
                                await asyncio.sleep(attempt * 2)
                                continue

                        return None

                    content_range = response.headers.get(
                        "Content-Range"
                    )

                    if response.status == 206:
                        parsed = parse_content_range(content_range)

                        if not parsed:
                            debug.append(
                                "Некорректный Content-Range."
                            )
                            return None

                    content_type = response.headers.get(
                        "Content-Type",
                        ""
                    ).lower()

                    if (
                        "text/html" in content_type
                        or "application/json" in content_type
                    ):
                        debug.append(
                            "Вместо аудио сервер вернул текст или JSON."
                        )
                        return None

                    content_length = response.headers.get(
                        "Content-Length"
                    )

                    if content_length:
                        try:
                            if int(content_length) > MAX_FILE_SIZE:
                                debug.append(
                                    "Файл превышает лимит 50 MB."
                                )
                                return None
                        except ValueError:
                            pass

                    buffer = bytearray()

                    async for chunk in response.content.iter_chunked(
                        CHUNK_SIZE
                    ):
                        buffer.extend(chunk)

                        if len(buffer) > MAX_FILE_SIZE:
                            debug.append(
                                "Загрузка остановлена: превышен лимит 50 MB."
                            )
                            return None

                    if not buffer:
                        debug.append(
                            "Получено 0 байт."
                        )
                        return None

                    debug.append(
                        f"Получено: {format_size(len(buffer))}"
                    )

                    return bytes(buffer)

        except asyncio.TimeoutError:
            debug.append(
                f"Таймаут загрузки, попытка {attempt}."
            )

            if attempt < MAX_DOWNLOAD_ATTEMPTS:
                await asyncio.sleep(attempt * 2)

        except aiohttp.ClientError as error:
            debug.append(
                f"Ошибка aiohttp: {safe_error_text(error)}"
            )

            if attempt < MAX_DOWNLOAD_ATTEMPTS:
                await asyncio.sleep(attempt * 2)

        except Exception as error:
            debug.append(
                f"Неожиданная ошибка: {safe_error_text(error)}"
            )

            logger.exception("Ошибка download_file")
            return None

    return None


# ============================================================
# FFMPEG
# ============================================================

async def convert_to_mp3(data: bytes, debug: list):
    """Конвертирует аудио в MP3 через FFmpeg."""

    command = [
        "ffmpeg",
        "-hide_banner",
        "-loglevel", "error",
        "-i", "pipe:0",
        "-vn",
        "-codec:a", "libmp3lame",
        "-b:a", "128k",
        "-ar", "44100",
        "-ac", "2",
        "-f", "mp3",
        "pipe:1",
    ]

    try:
        process = await asyncio.create_subprocess_exec(
            *command,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )

        stdout, stderr = await process.communicate(data)

        if process.returncode != 0:
            debug.append(
                "FFmpeg завершился с ошибкой: "
                + safe_error_text(
                    stderr.decode("utf-8", errors="replace")
                )
            )
            return None

        if not stdout:
            debug.append(
                "FFmpeg вернул пустой MP3."
            )
            return None

        debug.append(
            f"MP3 готов: {format_size(len(stdout))}"
        )

        return stdout

    except FileNotFoundError:
        debug.append(
            "FFmpeg не найден. Проверьте установку FFmpeg."
        )
        return None

    except Exception as error:
        debug.append(
            f"Ошибка FFmpeg: {safe_error_text(error)}"
        )

        logger.exception("Ошибка конвертации")
        return None


# ============================================================
# RAPIDAPI
# ============================================================

async def get_audio_candidates(video_id: str, debug: list):
    """Получает информацию о видео и аудиопотоках."""

    params = {
        "videoId": video_id,
        "urlAccess": "normal",
        "videos": "false",
        "audios": "true",
        "region": YOUTUBE_REGION,
    }

    headers = {
        "X-RapidAPI-Key": RAPID_API_KEY,
        "X-RapidAPI-Host": RAPID_API_HOST,
    }

    debug.append(
        f"Video ID: {video_id}"
    )

    debug.append(
        f"API host: {RAPID_API_HOST}"
    )

    debug.append(
        f"YOUTUBE_REGION: {YOUTUBE_REGION}"
    )

    try:
        async with aiohttp.ClientSession(
            timeout=API_TIMEOUT
        ) as session:

            async with session.get(
                RAPID_API_URL,
                params=params,
                headers=headers
            ) as response:

                debug.append(
                    f"API HTTP: {response.status}"
                )

                response_text = await response.text()

                if response.status != 200:
                    debug.append(
                        "API error: "
                        + safe_error_text(response_text)
                    )
                    return None, []

                try:
                    data = json.loads(response_text)
                except json.JSONDecodeError:
                    debug.append(
                        "API вернул некорректный JSON."
                    )
                    return None, []

                candidates = collect_audio_candidates(data)

                debug.append(
                    f"Найдено аудиопотоков: {len(candidates)}"
                )

                for index, candidate in enumerate(
                    candidates[:10],
                    start=1
                ):
                    host = urlparse(
                        candidate["url"]
                    ).hostname or "unknown"

                    debug.append(
                        f"{index}. "
                        f"{candidate['extension']} | "
                        f"{candidate['mime'] or 'unknown'} | "
                        f"{format_size(candidate['size'])} | "
                        f"{candidate['bitrate']} kbps | "
                        f"{host}"
                    )

                return data, candidates

    except asyncio.TimeoutError:
        debug.append(
            "Таймаут при обращении к RapidAPI."
        )

    except aiohttp.ClientError as error:
        debug.append(
            f"Ошибка подключения к RapidAPI: {safe_error_text(error)}"
        )

    except Exception as error:
        debug.append(
            f"Ошибка API: {safe_error_text(error)}"
        )

        logger.exception("Ошибка get_audio_candidates")

    return None, []


# ============================================================
# MAIN DOWNLOAD LOGIC
# ============================================================

async def download_audio(message: Message, video_id: str):
    """Основной процесс получения и отправки аудио."""

    debug = []

    async with download_semaphore:

        status_message = await message.answer(
            "Получаю информацию о видео..."
        )

        try:
            data, candidates = await get_audio_candidates(
                video_id,
                debug
            )

            if not data:
                await status_message.edit_text(
                    "Не удалось получить информацию о видео."
                )

                await send_debug(message, debug)
                return

            if not candidates:
                await status_message.edit_text(
                    "Аудиопотоки не найдены."
                )

                await send_debug(message, debug)
                return

            mp3_data = None

            # Проверяем до 5 потоков.
            for index, candidate in enumerate(
                candidates[:5],
                start=1
            ):

                debug.append(
                    f"\nПроверяется поток {index}."
                )

                await status_message.edit_text(
                    f"Загружаю аудио... ({index}/{min(len(candidates), 5)})"
                )

                audio_data = await download_file(
                    candidate["url"],
                    debug
                )

                if not audio_data:
                    continue

                await status_message.edit_text(
                    "Конвертирую в MP3..."
                )

                mp3_data = await convert_to_mp3(
                    audio_data,
                    debug
                )

                if mp3_data:
                    break

            if not mp3_data:
                await status_message.edit_text(
                    "Не удалось скачать аудио.\n"
                    "Подробности ниже."
                )

                await send_debug(message, debug)
                return

            await status_message.edit_text(
                "Отправляю файл..."
            )

            filename = f"{video_id}.mp3"

            audio_file = BufferedInputFile(
                mp3_data,
                filename=filename
            )

            await message.answer_audio(
                audio=audio_file,
                title="YouTube Audio",
                performer="YouTube Downloader"
            )

            await status_message.delete()

        except Exception as error:
            logger.exception("Ошибка download_audio")

            debug.append(
                f"Критическая ошибка: {safe_error_text(error)}"
            )

            try:
                await status_message.edit_text(
                    "Произошла ошибка при обработке видео."
                )
            except Exception:
                pass

            await send_debug(message, debug)


# ============================================================
# HANDLERS
# ============================================================

@dp.message(CommandStart())
async def start_handler(message: Message):
    await message.answer(
        "Привет!\n\n"
        "Отправь ссылку на YouTube-видео, "
        "и я попробую скачать его аудио в MP3."
    )


@dp.message(F.text)
async def text_handler(message: Message):
    text = message.text.strip()

    video_id = extract_video_id(text)

    if not video_id:
        await message.answer(
            "Не удалось распознать YouTube-ссылку.\n"
            "Отправь обычную ссылку на видео."
        )
        return

    await download_audio(message, video_id)


# ============================================================
# STARTUP
# ============================================================

async def main():
    if not BOT_TOKEN:
        raise RuntimeError(
            "Не задан BOT_TOKEN."
        )

    if not RAPID_API_KEY:
        raise RuntimeError(
            "Не задан RAPID_API_KEY."
        )

    logger.info("Проверка FFmpeg...")

    try:
        process = await asyncio.create_subprocess_exec(
            "ffmpeg",
            "-version",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )

        stdout, _ = await process.communicate()

        if process.returncode == 0:
            first_line = stdout.decode(
                "utf-8",
                errors="replace"
            ).splitlines()[0]

            logger.info("FFmpeg: %s", first_line)
        else:
            logger.error("FFmpeg не прошёл проверку.")

    except FileNotFoundError:
        logger.error("FFmpeg не установлен!")

    logger.info("Проверка Telegram API...")

    try:
        me = await bot.get_me()

        logger.info(
            "Бот запущен: @%s",
            me.username
        )

    except Exception:
        logger.exception(
            "Не удалось подключиться к Telegram."
        )
        raise

    logger.info(
        "YouTube region: %s",
        YOUTUBE_REGION
    )

    await bot.delete_webhook(
        drop_pending_updates=True
    )

    logger.info("Запуск polling...")

    await dp.start_polling(bot)


if __name__ == "__main__":
    try:
        asyncio.run(main())

    except KeyboardInterrupt:
        logger.info("Бот остановлен.")
