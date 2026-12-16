"""HermesExt Telegram video STT: submit an audio-only MP3, never video frames.

Called in asyncio.to_thread by gateway.run_inbound. Keeps the configured STT
provider; no provider/model/config selection occurs here. Temporary conversion
files are removed on success and failure. Cached original retention is owned by
Hermes and is intentionally not changed by this adapter fix.
"""
from __future__ import annotations
import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory

FFPROBE = '/usr/bin/ffprobe'
FFMPEG = '/usr/bin/ffmpeg'
VIDEO_FORMATS = 'mov,matroska,webm,avi,mpeg,mpegts,flv,ogg,asf'


def _failure(reason):
    return {'success': False, 'error': reason}


def transcribe_video_audio(file_path, transcribe_audio, source_guard):
    """Validate an authorized cached source, extract first audio track, transcribe.

    source_guard is Hermes' existing credential-file read guard. A rejected or
    malformed source is never converted. Provider failures are reduced to safe
    machine codes; raw provider payloads, stderr and filenames are not emitted.
    """
    try:
        if source_guard(file_path):
            return _failure('source_read_denied')
    except Exception:
        return _failure('source_read_denied')
    path = Path(file_path)
    try:
        if path.is_symlink() or not path.is_file():
            return _failure('media_unavailable')
        source = str(path.resolve())
        probe = subprocess.run(
            [FFPROBE, '-v', 'error', '-protocol_whitelist', 'file,pipe',
             '-format_whitelist', VIDEO_FORMATS, '-select_streams', 'a', '-show_entries', 'stream=index', '-of', 'json', source],
            capture_output=True, text=True, timeout=60, stdin=subprocess.DEVNULL,
        )
        if probe.returncode:
            return _failure('audio_probe_failed')
        probe_data = json.loads(probe.stdout)
        if not isinstance(probe_data, dict):
            return _failure('audio_probe_failed')
        if not probe_data.get('streams'):
            return _failure('no_audio_stream')
        with TemporaryDirectory(prefix='hermes_ext-video-stt-') as tmp:
            audio = Path(tmp) / 'speech.mp3'
            converted = subprocess.run(
                [FFMPEG, '-nostdin', '-v', 'error', '-y', '-protocol_whitelist', 'file,pipe',
                 '-format_whitelist', VIDEO_FORMATS, '-i', source, '-map', '0:a:0', '-vn', '-sn', '-dn', '-ac', '1',
                 '-ar', '16000', '-b:a', '48k', str(audio)],
                capture_output=True, timeout=900, stdin=subprocess.DEVNULL,
            )
            if converted.returncode or not audio.is_file() or not audio.stat().st_size:
                return _failure('audio_conversion_failed')
            try:
                result = transcribe_audio(str(audio), None, 'gateway')
            except Exception:
                return _failure('stt_provider_failed')
            if not isinstance(result, dict) or not result.get('success'):
                return _failure('stt_provider_failed')
            if not isinstance(result.get('transcript'), str):
                return _failure('invalid_stt_response')
            return result
    except subprocess.TimeoutExpired:
        return _failure('audio_processing_timeout')
    except (OSError, ValueError, TypeError):
        return _failure('audio_processing_failed')
