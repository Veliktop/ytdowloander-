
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

YOUTUBE_REGION = os.getenv("YOUTUBE_REGION", "US").upper()

MAX_FILE_SIZE = 50 * 1024 * 1024

# Download configuration
DOWNLOAD_WORKERS = 2
DOWNLOAD_ATTEMPTS = 3

# API timeout
API_TIMEOUT = aiohttp.ClientTimeout(
    total=60,
    connect=20,
    sock_connect=20,
    sock_read=40
)

# CDN timeout
DOWNLOAD_TIMEOUT = aiohttp.ClientTimeout(
    total=180,
    connect=25,
    sock_connect=25,
    sock_read=45
)

CHUNK_SIZE = 256 * 1024

download_semaphore = asyncio.Semaphore(1)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logger = logging.getLogger(__name__)

bot = Bot(token=BOT_TOKEN)
dp = Dispatcher()


# ============================================================
# HTTP SESSION
# ============================================================

def create_connector():
    return aiohttp.TCPConnector(
        limit=10,
        limit_per_host=6,
        ttl_dns_cache=300,
        keepalive_timeout=30
    )


# ============================================================
# HELPERS
# ============================================================

def log(message):
    logger.info(message)


def extract_video_id(text):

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


def format_size(size):

    if not size:
        return "unknown"

    if size < 1024:
        return f"{size} B"

    if size < 1024 * 1024:
        return f"{size / 1024:.2f} KB"

    return f"{size / 1024 / 1024:.2f} MB"


def safe_error(error, limit=300):

    value = str(error)

    # Avoid exposing signed CDN URLs in logs.
    value = re.sub(
        r"https?://\S+",
        "[URL скрыт]",
        value
    )

    return value[:limit]


def parse_size(value):

    try:
        return int(value)
    except (ValueError, TypeError):
        return 0


def get_extension(url, item):

    extension = str(
        item.get("extension")
        or item.get("ext")
        or ""
    ).lower().replace(".", "")

    mime = str(
        item.get("mimeType")
        or item.get("mime")
        or item.get("contentType")
        or ""
    ).lower()

    if extension in ("m4a", "mp4"):
        return "m4a"

    if extension in ("webm", "weba"):
        return "weba"

    if "audio/mp4" in mime or "audio/mp4" in mime:
        return "m4a"

    if "webm" in mime:
        return "weba"

    if "mp4" in mime:
        return "m4a"

    path = urlparse(url).path.lower()

    if path.endswith(".m4a"):
        return "m4a"

    if path.endswith(".webm"):
        return "weba"

    return "unknown"


# ============================================================
# FIND AUDIO STREAMS
# ============================================================

def collect_audio_candidates(data):

    candidates = []
    visited = set()

    audio_keys = {
        "audio",
        "audios",
        "audioformats",
        "audioformatslist",
        "audiofiles",
        "audiostreams",
    }

    def walk(obj, audio_context=False):

        if isinstance(obj, dict):

            context = audio_context or any(
                str(key).lower() in audio_keys
                for key in obj
            )

            url = (
                obj.get("url")
                or obj.get("downloadUrl")
                or obj.get("download_url")
                or obj.get("link")
            )

            if isinstance(url, str) and url.startswith("https://"):

                mime = str(
                    obj.get("mimeType")
                    or obj.get("mime")
                    or obj.get("contentType")
                    or ""
                ).lower()

                extension = get_extension(url, obj)

                is_audio = (
                    context
                    or mime.startswith("audio/")
                    or extension in ("m4a", "weba")
                )

                if is_audio and url not in visited:

                    visited.add(url)

                    size = parse_size(
                        obj.get("contentLength")
                        or obj.get("size")
                        or obj.get("fileSize")
                    )

                    bitrate = parse_size(
                        obj.get("bitrate")
                        or obj.get("audioBitrate")
                    )

                    candidates.append({
                        "url": url,
                        "mime": mime,
                        "extension": extension,
                        "size": size,
                        "bitrate": bitrate,
                    })

            for key, value in obj.items():

                child_context = (
                    context or str(key).lower() in audio_keys
                )

                walk(value, child_context)

        elif isinstance(obj, list):

            for item in obj:
                walk(item, audio_context)

    walk(data)

    return candidates


def select_audio_stream(candidates):

    valid = [
        item for item in candidates
        if (
            item["extension"] in ("m4a", "weba")
            and item["size"] > 0
            and item["size"] <= MAX_FILE_SIZE
        )
    ]

    if not valid:
        return None

    # Prefer M4A, then highest bitrate.
    valid.sort(
        key=lambda item: (
            item["extension"] == "m4a",
            item["bitrate"],
            item["size"]
        ),
        reverse=True
    )

    return valid[0]


# ============================================================
# RAPIDAPI
# ============================================================

async def get_audio_stream(session, video_id, debug):

    params = {
        "videoId": video_id,
        "urlAccess": "normal",
        "videos": "false",
        "audios": "true",
        "subtitles": "false",
        "related": "false",
        "suggested": "false",
        "translations": "false",
        "country": YOUTUBE_REGION,
    }

    headers = {
        "X-RapidAPI-Key": RAPID_API_KEY,
        "X-RapidAPI-Host": RAPID_API_HOST,
        "Accept": "application/json",
    }

    started = asyncio.get_running_loop().time()

    async with session.get(
        RAPID_API_URL,
        params=params,
        headers=headers,
        timeout=API_TIMEOUT
    ) as response:

        debug.append(
            f"RapidAPI HTTP: {response.status}"
        )

        body = await response.text()

        if response.status != 200:
            raise RuntimeError(
                f"RapidAPI HTTP {response.status}: "
                f"{body[:300]}"
            )

        try:
            data = json.loads(body)
        except json.JSONDecodeError:
            raise RuntimeError("Invalid API JSON")

        candidates = collect_audio_candidates(data)

        debug.append(
            f"Audio streams: {len(candidates)}"
        )

        stream = select_audio_stream(candidates)

        if not stream:
            raise RuntimeError(
                "No suitable audio stream found"
            )

        debug.append(
            f"Selected: {stream['extension']}"
        )

        debug.append(
            f"Size: {format_size(stream['size'])}"
        )

        debug.append(
            f"Bitrate: {stream['bitrate']} kbps"
        )

        debug.append(
            f"CDN: {urlparse(stream['url']).hostname}"
        )

        debug.append(
            f"API time: "
            f"{asyncio.get_running_loop().time() - started:.2f}s"
        )

        return stream


# ============================================================
# RANGE DOWNLOAD
# ============================================================

def parse_content_range(value):

    match = re.fullmatch(
        r"bytes (\d+)-(\d+)/(\d+)",
        value or ""
    )

    if not match:
        return None

    return tuple(map(int, match.groups()))


async def download_range(
    session,
    url,
    start,
    end,
    total_size,
    worker,
    debug
):

    expected = end - start + 1

    headers = {
        "Range": f"bytes={start}-{end}",
        "Accept-Encoding": "identity",
    }

    started = asyncio.get_running_loop().time()

    async with session.get(
        url,
        headers=headers,
        allow_redirects=True,
        timeout=DOWNLOAD_TIMEOUT
    ) as response:

        if response.status != 206:
            raise RuntimeError(
                f"Worker {worker}: expected 206, "
                f"got {response.status}"
            )

        content_range = parse_content_range(
            response.headers.get("Content-Range")
        )

        if content_range != (start, end, total_size):
            raise RuntimeError(
                f"Worker {worker}: invalid Content-Range"
            )

        data = bytearray()

        async for chunk in response.content.iter_chunked(
            CHUNK_SIZE
        ):

            data.extend(chunk)

            if len(data) > expected:
                raise RuntimeError(
                    f"Worker {worker}: excess data"
                )

        if len(data) != expected:
            raise RuntimeError(
                f"Worker {worker}: incomplete range "
                f"{len(data)}/{expected}"
            )

        elapsed = (
            asyncio.get_running_loop().time() - started
        )

        speed = (
            len(data) / elapsed / 1024 / 1024
            if elapsed > 0 else 0
        )

        debug.append(
            f"Worker {worker}: "
            f"{format_size(len(data))} | "
            f"{speed:.3f} MB/s"
        )

        return bytes(data)


# ============================================================
# PARALLEL DOWNLOAD
# ============================================================

async def download_parallel(
    session,
    stream,
    debug
):

    total_size = stream["size"]

    if total_size <= 0:
        raise RuntimeError("Unknown stream size")

    if total_size > MAX_FILE_SIZE:
        raise RuntimeError("File exceeds 50 MB")

    workers = DOWNLOAD_WORKERS

    ranges = []

    for index in range(workers):

        start = total_size * index // workers

        end = (
            total_size * (index + 1) // workers
        ) - 1

        if start <= end:
            ranges.append((start, end))

    debug.append(
        f"Download method: PARALLEL {workers}"
    )

    debug.append(
        f"Total size: {format_size(total_size)}"
    )

    started = asyncio.get_running_loop().time()

    tasks = [
        download_range(
            session,
            stream["url"],
            start,
            end,
            total_size,
            index + 1,
            debug
        )
        for index, (start, end) in enumerate(ranges)
    ]

    results = await asyncio.gather(
        *tasks,
        return_exceptions=True
    )

    errors = [
        result for result in results
        if isinstance(result, BaseException)
    ]

    if errors:
        raise RuntimeError(
            "Parallel download failed: "
            + safe_error(errors[0])
        )

    parts = results

    downloaded = sum(
        len(part) for part in parts
    )

    if downloaded != total_size:
        raise RuntimeError(
            f"Final size mismatch: "
            f"{downloaded}/{total_size}"
        )

    audio_data = b"".join(parts)

    if len(audio_data) != total_size:
        raise RuntimeError("Final assembly failed")

    elapsed = (
        asyncio.get_running_loop().time() - started
    )

    speed = (
        downloaded / elapsed / 1024 / 1024
        if elapsed > 0 else 0
    )

    debug.append(
        f"TOTAL: {format_size(downloaded)}"
    )

    debug.append(
        f"DOWNLOAD TIME: {elapsed:.2f}s"
    )

    debug.append(
        f"TOTAL SPEED: {speed:.3f} MB/s"
    )

    return audio_data


# ============================================================
# FRESH LINK + RETRIES
# ============================================================

async def download_with_retries(
    session,
    video_id,
    debug
):

    for attempt in range(1, DOWNLOAD_ATTEMPTS + 1):

        debug.append(
            f"\nDOWNLOAD ATTEMPT {attempt}/{DOWNLOAD_ATTEMPTS}"
        )

        try:

            # Refresh metadata and CDN URL each attempt.
            stream = await get_audio_stream(
                session,
                video_id,
                debug
            )

            audio_data = await download_parallel(
                session,
                stream,
                debug
            )

            return audio_data, stream["extension"]

        except asyncio.CancelledError:
            raise

        except Exception as error:

            debug.append(
                f"ATTEMPT ERROR: {safe_error(error)}"
            )

            logger.warning(
                "Download attempt %s failed: %s",
                attempt,
                safe_error(error)
            )

            if attempt < DOWNLOAD_ATTEMPTS:
                await asyncio.sleep(attempt * 2)

    return None, None


# ============================================================
# FFMPEG
# ============================================================

async def convert_to_mp3(data, debug):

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
            stderr=asyncio.subprocess.PIPE
        )

        stdout, stderr = await process.communicate(data)

        if process.returncode != 0:

            debug.append(
                "FFmpeg error: "
                + safe_error(
                    stderr.decode(
                        "utf-8",
                        errors="replace"
                    )
                )
            )

            return None

        if not stdout:
            raise RuntimeError("Empty MP3 output")

        if len(stdout) > MAX_FILE_SIZE:
            raise RuntimeError("MP3 exceeds 50 MB")

        debug.append(
            f"MP3 size: {format_size(len(stdout))}"
        )

        return stdout

    except FileNotFoundError:

        debug.append("FFmpeg not installed")
        return None


# ============================================================
# DEBUG
# ============================================================

async def send_debug(message, debug):

    if not debug:
        return

    text = "\n".join(debug)

    if len(text) > 3900:
        text = text[:3900] + "\n...log truncated"

    try:
        await message.answer(
            "```text\n" + text + "\n```",
            parse_mode="Markdown"
        )
    except Exception:
        logger.exception("Debug send failed")


# ============================================================
# MAIN DOWNLOAD LOGIC
# ============================================================

async def download_audio(message, video_id):

    debug = []

    async with download_semaphore:

        status = await message.answer(
            "Получаю информацию о видео..."
        )

        connector = create_connector()

        try:

            async with aiohttp.ClientSession(
                connector=connector
            ) as session:

                await status.edit_text(
                    "Получаю аудиопоток..."
                )

                audio_data, extension = (
                    await download_with_retries(
                        session,
                        video_id,
                        debug
                    )
                )

            if not audio_data:

                await status.edit_text(
                    "Не удалось скачать аудио."
                )

                await send_debug(message, debug)
                return

            await status.edit_text(
                "Конвертирую в MP3..."
            )

            mp3_data = await convert_to_mp3(
                audio_data,
                debug
            )

            if not mp3_data:

                await status.edit_text(
                    "Ошибка конвертации MP3."
                )

                await send_debug(message, debug)
                return

            await status.edit_text(
                "Отправляю аудио в Telegram..."
            )

            audio_file = BufferedInputFile(
                mp3_data,
                filename=f"{video_id}.mp3"
            )

            await message.answer_audio(
                audio=audio_file,
                title="YouTube Audio",
                performer="Audio Downloader"
            )

            await status.delete()

            logger.info(
                "SUCCESS | %s | %s | %s",
                video_id,
                extension,
                format_size(len(mp3_data))
            )

        except asyncio.CancelledError:
            raise

        except Exception as error:

            logger.exception("Download error")

            debug.append(
                f"FATAL: {safe_error(error)}"
            )

            try:
                await status.edit_text(
                    "Ошибка обработки видео."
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
        "чтобы получить аудио в MP3."
    )


@dp.message(F.text)
async def text_handler(message: Message):

    text = message.text.strip()

    video_id = extract_video_id(text)

    if not video_id:

        await message.answer(
            "Не удалось распознать YouTube-ссылку."
        )

        return

    await download_audio(message, video_id)


# ============================================================
# STARTUP
# ============================================================

async def main():

    if not BOT_TOKEN:
        raise RuntimeError("BOT_TOKEN is missing")

    if not RAPID_API_KEY:
        raise RuntimeError("RAPID_API_KEY is missing")

    logger.info("Checking FFmpeg...")

    try:

        process = await asyncio.create_subprocess_exec(
            "ffmpeg",
            "-version",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE
        )

        stdout, _ = await process.communicate()

        if process.returncode != 0:
            raise RuntimeError("FFmpeg check failed")

        logger.info(
            "FFmpeg: %s",
            stdout.decode(
                "utf-8",
                errors="replace"
            ).splitlines()[0]
        )

    except FileNotFoundError:
        raise RuntimeError("FFmpeg not installed")

    logger.info("Checking Telegram...")

    me = await bot.get_me()

    logger.info(
        "Bot started: @%s",
        me.username
    )

    logger.info(
        "Download workers: %s",
        DOWNLOAD_WORKERS
    )

    logger.info(
        "Region: %s",
        YOUTUBE_REGION
    )

    await bot.delete_webhook(
        drop_pending_updates=True
    )

    await dp.start_polling(bot)


if __name__ == "__main__":

    try:
        asyncio.run(main())

    except KeyboardInterrupt:
        logger.info("Bot stopped")

    except Exception:
        logger.exception("Fatal startup error")
