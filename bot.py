import asyncio
import html
import logging
import os
import re
import shutil
import subprocess
import time

from urllib.parse import urlparse, parse_qs

import aiohttp

from aiogram import Bot, Dispatcher, F
from aiogram.types import Message, BufferedInputFile
from aiogram.filters import CommandStart


# ============================================================
# CONFIG
# ============================================================

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
RAPID_API_KEY = os.getenv("RAPID_API_KEY", "").strip()
ADMIN_ID = os.getenv("ADMIN_ID", "").strip()

RAPID_API_HOST = "youtube-media-downloader.p.rapidapi.com"
RAPID_API_URL = f"https://{RAPID_API_HOST}/v2/video/details"

MAX_FILE_SIZE = 50 * 1024 * 1024
CHUNK_SIZE = 256 * 1024
DOWNLOAD_WORKERS = 2

API_TIMEOUT = aiohttp.ClientTimeout(
    total=90,
    connect=25,
    sock_connect=25,
    sock_read=60,
)

DOWNLOAD_TIMEOUT = aiohttp.ClientTimeout(
    total=240,
    connect=30,
    sock_connect=30,
    sock_read=90,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger("youtube_bot")

bot = Bot(token=BOT_TOKEN)
dp = Dispatcher()

download_semaphore = asyncio.Semaphore(1)


# ============================================================
# ERRORS
# ============================================================

class BotError(Exception):
    pass


class ApiError(BotError):
    pass


class DownloadError(BotError):
    pass


class ConversionError(BotError):
    pass


# ============================================================
# YOUTUBE URL
# ============================================================

def extract_video_id(text: str) -> str | None:
    text = text.strip()

    # Direct video ID
    if re.fullmatch(r"[a-zA-Z0-9_-]{11}", text):
        return text

    try:
        parsed = urlparse(text)
    except Exception:
        return None

    host = parsed.netloc.lower().replace("www.", "")

    if host == "youtu.be":
        video_id = parsed.path.strip("/").split("/")[0]
        return video_id if re.fullmatch(r"[a-zA-Z0-9_-]{11}", video_id) else None

    if host not in (
        "youtube.com",
        "m.youtube.com",
        "music.youtube.com",
    ):
        return None

    if parsed.path == "/watch":
        video_id = parse_qs(parsed.query).get("v", [None])[0]
        return video_id if video_id and re.fullmatch(r"[a-zA-Z0-9_-]{11}", video_id) else None

    match = re.match(
        r"^/(?:shorts|embed|live)/([a-zA-Z0-9_-]{11})",
        parsed.path,
    )

    if match:
        return match.group(1)

    return None


# ============================================================
# HELPERS
# ============================================================

def safe_filename(title: str) -> str:
    title = html.unescape(title or "audio")

    title = re.sub(r'[\\/*?:"<>|]', "", title)
    title = re.sub(r"\s+", " ", title)
    title = title.strip(" .")

    if not title:
        title = "audio"

    return title[:150]


def parse_size(value) -> int | None:
    if value is None:
        return None

    try:
        result = int(float(value))
        return result if result > 0 else None
    except (ValueError, TypeError):
        return None


def parse_bitrate(item: dict) -> int:
    for key in (
        "bitrate",
        "audioBitrate",
        "bitRate",
        "averageBitrate",
    ):
        value = item.get(key)

        if value is None:
            continue

        try:
            return int(float(value))
        except (ValueError, TypeError):
            pass

    return 0


def get_extension(item: dict) -> str:
    mime = str(
        item.get("mimeType")
        or item.get("mime")
        or item.get("type")
        or ""
    ).lower()

    ext = str(
        item.get("extension")
        or item.get("ext")
        or ""
    ).lower().strip(".")

    if "webm" in mime or "opus" in mime:
        return "webm"

    if "mp4" in mime or "m4a" in mime or "aac" in mime:
        return "m4a"

    if ext in ("m4a", "mp4", "webm", "opus", "aac", "mp3"):
        return ext

    return "m4a"


def get_audio_url(item: dict) -> str | None:
    for key in (
        "url",
        "downloadUrl",
        "downloadURL",
        "directUrl",
        "link",
    ):
        value = item.get(key)

        if isinstance(value, str) and value.startswith(("http://", "https://")):
            return value

    return None


def get_title(data: dict) -> str:
    possible = [
        data.get("title"),
        (data.get("video") or {}).get("title")
        if isinstance(data.get("video"), dict)
        else None,
    ]

    for value in possible:
        if isinstance(value, str) and value.strip():
            return value.strip()

    return "audio"


# ============================================================
# RAPIDAPI
# ============================================================

async def get_video_info(
    session: aiohttp.ClientSession,
    video_id: str,
) -> dict:

    headers = {
        "X-RapidAPI-Key": RAPID_API_KEY,
        "X-RapidAPI-Host": RAPID_API_HOST,
    }

    params = {
        "videoId": video_id,
        "urlAccess": "normal",
        "videos": "false",
        "audios": "true",
        "subtitles": "false",
        "related": "false",
        "suggested": "false",
        "translations": "false",
        "country": "US",
    }

    try:
        async with session.get(
            RAPID_API_URL,
            headers=headers,
            params=params,
            timeout=API_TIMEOUT,
        ) as response:

            body = await response.text()

            if response.status != 200:
                logger.error(
                    "RapidAPI HTTP %s: %s",
                    response.status,
                    body[:500],
                )
                raise ApiError(
                    f"RapidAPI вернул HTTP {response.status}"
                )

            try:
                data = await response.json(content_type=None)
            except Exception as exc:
                raise ApiError("RapidAPI вернул некорректный JSON") from exc

            if not isinstance(data, dict):
                raise ApiError("Неожиданный формат ответа API")

            return data

    except asyncio.TimeoutError as exc:
        raise ApiError("Тайм-аут при обращении к RapidAPI") from exc

    except aiohttp.ClientError as exc:
        raise ApiError(f"Ошибка соединения с RapidAPI: {exc}") from exc


# ============================================================
# AUDIO CANDIDATES
# ============================================================

def collect_audio_candidates(data: dict) -> list[dict]:
    """
    Ищет аудиопотоки внутри поля audios.
    Поддерживает как список, так и вложенные словари.
    """

    roots = []

    for key in (
        "audios",
        "audioStreams",
        "audio",
        "audioFormats",
    ):
        value = data.get(key)

        if value is not None:
            roots.append(value)

    candidates = []
    visited = set()

    def walk(obj):
        if isinstance(obj, dict):
            object_id = id(obj)

            if object_id in visited:
                return

            visited.add(object_id)

            url = get_audio_url(obj)

            if url:
                size = parse_size(
                    obj.get("size")
                    or obj.get("contentLength")
                    or obj.get("fileSize")
                )

                candidate = {
                    "url": url,
                    "size": size,
                    "bitrate": parse_bitrate(obj),
                    "extension": get_extension(obj),
                    "raw": obj,
                }

                candidates.append(candidate)

            for value in obj.values():
                if isinstance(value, (dict, list)):
                    walk(value)

        elif isinstance(obj, list):
            for item in obj:
                walk(item)

    for root in roots:
        walk(root)

    # Убираем повторяющиеся URL
    unique = {}
    for candidate in candidates:
        unique[candidate["url"]] = candidate

    candidates = list(unique.values())

    # Только потоки с известным размером и в пределах лимита
    candidates = [
        item for item in candidates
        if item["size"] is not None
        and item["size"] > 0
        and item["size"] <= MAX_FILE_SIZE
    ]

    # Сначала лучший битрейт, затем размер
    candidates.sort(
        key=lambda item: (
            item["bitrate"],
            item["size"],
        ),
        reverse=True,
    )

    return candidates


# ============================================================
# RANGE DOWNLOAD
# ============================================================

async def download_range(
    session: aiohttp.ClientSession,
    url: str,
    start: int,
    end: int,
    expected_total: int,
) -> bytes:

    headers = {
        "Range": f"bytes={start}-{end}",
        "Accept-Encoding": "identity",
        "User-Agent": "Mozilla/5.0",
    }

    try:
        async with session.get(
            url,
            headers=headers,
            timeout=DOWNLOAD_TIMEOUT,
        ) as response:

            if response.status != 206:
                raise DownloadError(
                    f"CDN не поддерживает Range: HTTP {response.status}"
                )

            content_range = response.headers.get("Content-Range", "")

            match = re.fullmatch(
                r"bytes\s+(\d+)-(\d+)/(\d+)",
                content_range.strip(),
                re.IGNORECASE,
            )

            if not match:
                raise DownloadError("CDN вернул некорректный Content-Range")

            actual_start = int(match.group(1))
            actual_end = int(match.group(2))
            actual_total = int(match.group(3))

            if (
                actual_start != start
                or actual_end != end
                or actual_total != expected_total
            ):
                raise DownloadError("CDN вернул неправильный диапазон данных")

            data = await response.read()

            expected_length = end - start + 1

            if len(data) != expected_length:
                raise DownloadError(
                    f"Неполный диапазон: получено {len(data)}, "
                    f"ожидалось {expected_length}"
                )

            return data

    except asyncio.TimeoutError as exc:
        raise DownloadError("Тайм-аут при загрузке части аудио") from exc

    except aiohttp.ClientError as exc:
        raise DownloadError(f"Ошибка CDN: {exc}") from exc


async def download_audio(
    session: aiohttp.ClientSession,
    candidate: dict,
) -> bytes:

    url = candidate["url"]
    total_size = candidate["size"]

    if not total_size or total_size > MAX_FILE_SIZE:
        raise DownloadError("Недопустимый размер аудио")

    # Делим файл на две части
    middle = total_size // DOWNLOAD_WORKERS

    ranges = [
        (0, middle - 1),
        (middle, total_size - 1),
    ]

    hostname = urlparse(url).hostname or "unknown"

    logger.info(
        "Download started | host=%s | size=%.2f MB | workers=%s",
        hostname,
        total_size / 1024 / 1024,
        DOWNLOAD_WORKERS,
    )

    started = time.monotonic()

    tasks = [
        download_range(
            session,
            url,
            start,
            end,
            total_size,
        )
        for start, end in ranges
    ]

    try:
        parts = await asyncio.gather(*tasks)
    except Exception:
        logger.exception("Range download failed")
        raise

    result = b"".join(parts)

    if len(result) != total_size:
        raise DownloadError(
            f"Размер файла не совпадает: {len(result)} / {total_size}"
        )

    if len(result) > MAX_FILE_SIZE:
        raise DownloadError("Файл превышает лимит размера")

    elapsed = max(time.monotonic() - started, 0.001)
    speed = len(result) / elapsed / 1024 / 1024

    logger.info(
        "Download completed | %.2f MB | %.2f sec | %.2f MB/s",
        len(result) / 1024 / 1024,
        elapsed,
        speed,
    )

    return result


# ============================================================
# FFMPEG
# ============================================================

def convert_to_mp3(audio_data: bytes) -> bytes:
    ffmpeg_path = shutil.which("ffmpeg")

    if not ffmpeg_path:
        raise ConversionError("FFmpeg не найден")

    command = [
        ffmpeg_path,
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
        process = subprocess.run(
            command,
            input=audio_data,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=180,
            check=False,
        )

    except subprocess.TimeoutExpired as exc:
        raise ConversionError("FFmpeg превысил время конвертации") from exc

    except Exception as exc:
        raise ConversionError(f"Не удалось запустить FFmpeg: {exc}") from exc

    if process.returncode != 0:
        error_text = process.stderr.decode(
            "utf-8",
            errors="replace",
        )

        logger.error("FFmpeg error: %s", error_text[:1500])

        raise ConversionError("Ошибка конвертации аудио в MP3")

    mp3_data = process.stdout

    if not mp3_data:
        raise ConversionError("FFmpeg создал пустой MP3")

    if len(mp3_data) > MAX_FILE_SIZE:
        raise ConversionError("Готовый MP3 превышает лимит 50 МБ")

    logger.info(
        "Conversion completed | %.2f MB",
        len(mp3_data) / 1024 / 1024,
    )

    return mp3_data


# ============================================================
# DOWNLOAD PIPELINE
# ============================================================

async def process_video(
    session: aiohttp.ClientSession,
    video_id: str,
) -> tuple[str, bytes]:

    last_error = None

    # Повторно запрашиваем метаданные, чтобы получить свежую CDN-ссылку
    for attempt in range(1, 4):
        try:
            logger.info(
                "Processing video | id=%s | attempt=%s",
                video_id,
                attempt,
            )

            data = await get_video_info(session, video_id)

            title = get_title(data)
            candidates = collect_audio_candidates(data)

            if not candidates:
                raise ApiError(
                    "API не вернул аудиопотоки с известным размером"
                )

            logger.info(
                "Video found | title=%s | candidates=%s",
                title[:100],
                len(candidates),
            )

            candidate = candidates[0]

            logger.info(
                "Selected audio | ext=%s | bitrate=%s | size=%.2f MB",
                candidate["extension"],
                candidate["bitrate"],
                candidate["size"] / 1024 / 1024,
            )

            audio_data = await download_audio(
                session,
                candidate,
            )

            mp3_data = await asyncio.to_thread(
                convert_to_mp3,
                audio_data,
            )

            return title, mp3_data

        except Exception as exc:
            last_error = exc

            logger.warning(
                "Attempt %s failed: %s",
                attempt,
                str(exc)[:300],
            )

            if attempt < 3:
                await asyncio.sleep(attempt * 2)

    raise BotError(
        f"Не удалось обработать видео после 3 попыток: {last_error}"
    )


# ============================================================
# TELEGRAM HANDLERS
# ============================================================

@dp.message(CommandStart())
async def start_handler(message: Message):
    await message.answer("Пришли ссылку на YouTube-видео.")


@dp.message(F.text)
async def video_handler(message: Message):
    text = (message.text or "").strip()

    video_id = extract_video_id(text)

    if not video_id:
        await message.answer("Не удалось распознать ссылку на YouTube.")
        return

    status = await message.answer("Загружаю аудио...")

    async with download_semaphore:
        try:
            async with aiohttp.ClientSession() as session:
                title, mp3_data = await process_video(
                    session,
                    video_id,
                )

            filename = safe_filename(title) + ".mp3"

            audio_file = BufferedInputFile(
                mp3_data,
                filename=filename,
            )

            await status.edit_text("Отправляю MP3...")

            await message.answer_audio(
                audio=audio_file,
                title=title[:250],
                performer="",
                filename=filename,
            )

            await status.delete()

            logger.info(
                "Sent successfully | user=%s | title=%s | size=%.2f MB",
                message.from_user.id if message.from_user else "unknown",
                title[:100],
                len(mp3_data) / 1024 / 1024,
            )

        except Exception as exc:
            logger.exception("Video processing failed")

            error_message = str(exc)

            if len(error_message) > 500:
                error_message = error_message[:500]

            try:
                await status.edit_text(
                    "Не удалось скачать аудио.\n"
                    f"<code>{html.escape(error_message)}</code>",
                    parse_mode="HTML",
                )
            except Exception:
                await message.answer("Не удалось скачать аудио.")


# ============================================================
# STARTUP
# ============================================================

async def main():
    if not BOT_TOKEN:
        raise RuntimeError("BOT_TOKEN is missing")

    if not RAPID_API_KEY:
        raise RuntimeError("RAPID_API_KEY is missing")

    logger.info("Checking FFmpeg...")

    ffmpeg_path = shutil.which("ffmpeg")

    if not ffmpeg_path:
        raise RuntimeError("FFmpeg not installed")

    logger.info("FFmpeg OK")

    logger.info("Checking Telegram connection...")

    me = await bot.get_me()

    logger.info(
        "Telegram OK | bot=@%s",
        me.username,
    )

    # Необязательное короткое сообщение администратору
    if ADMIN_ID:
        try:
            await bot.send_message(
                int(ADMIN_ID),
                "Бот запущен.",
            )
        except Exception:
            logger.exception("Could not send startup notification")

    logger.info("BOT STARTED")

    try:
        await dp.start_polling(bot)
    finally:
        await bot.session.close()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("BOT STOPPED")
    except Exception:
        logger.exception("Fatal startup error")
        raise
