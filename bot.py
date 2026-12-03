
# ==================================================
# CONVERT AUDIO TO MP3
# ==================================================

async def convert_to_mp3(audio_data, debug):
    process = None

    try:
        debug.append("\n4. КОНВЕРТАЦИЯ В MP3")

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
            debug.append(safe_error_text(error.decode("utf-8", errors="replace")))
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
        debug.append("FFmpeg не установлен на сервере Railway.")
        return None

    except asyncio.TimeoutError:
        debug.append("Превышено время конвертации.")

        if process and process.returncode is None:
            process.kill()
            await process.wait()

        return None

    except Exception as error:
        debug.append(f"Ошибка конвертации: {type(error).__name__}")
        debug.append(safe_error_text(error))
        return None
