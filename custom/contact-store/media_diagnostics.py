"""Read-only audio evidence for one already downloaded file; no provider calls.

This does not classify music, noise, quiet speech or foreign speech as no speech.
The all-zero case is reported as evidence only, never written into a job state.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
from pathlib import Path
import re
import subprocess


def _digest(path):
    h = hashlib.sha256()
    with path.open('rb') as f:
        for block in iter(lambda: f.read(1024 * 1024), b''):
            h.update(block)
    return h.hexdigest()


def _source_unchanged(path, before, digest):
    after = path.stat()
    return ((before.st_size, before.st_mtime_ns, before.st_ino) ==
            (after.st_size, after.st_mtime_ns, after.st_ino)
            and _digest(path) == digest)


def confirmed_no_audio(result, *, source_sha256, media_type):
    """Strict evidence gate. Low volume or an empty model answer is insufficient."""
    if (result.get('status') != 'inspected'
            or result.get('source_sha256') != source_sha256
            or result.get('source_stable') is not True
            or result.get('provider_called') is not False):
        return None
    streams = result.get('audio_streams')
    if not isinstance(streams, list):
        return None
    analysis = result.get('audio_analysis')
    if (analysis == 'no_audio_stream' and not streams
            and media_type in ('video', 'video_note')
            and result.get('video_streams', 0) > 0
            and result.get('full_container_decoded') is True):
        return 'no_audio_stream'
    if (analysis == 'selected_track_digital_silence' and len(streams) == 1
            and result.get('full_selected_track_decoded') is True
            and result.get('decoded_samples', 0) > 0
            and result.get('peak_db') is None):
        return 'digital_silence'
    return None


def inspect_file(path, *, expected_size=None, timeout=180):
    """Collect technical evidence without changing the source or any database.

    Full decode is required for digital-silence evidence. A timeout is explicitly
    incomplete, and source metadata is checked again after decode.
    """
    path = Path(path)
    before = path.stat()
    result = {'actual_size': before.st_size, 'expected_size': expected_size,
              'source_sha256': _digest(path), 'audio_analysis': 'not_started',
              'job_state_changed': False, 'provider_called': False}
    if expected_size is not None and before.st_size != expected_size:
        return dict(result, status='blocked', error_type='incomplete_download')
    try:
        p = subprocess.run(['/usr/bin/ffprobe', '-v', 'error',
                            '-show_entries', 'stream=index,codec_type,codec_name,sample_rate,channels,duration:format=duration',
                            '-of', 'json', str(path)],
                           capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        return dict(result, status='incomplete', error_type='probe_timeout')
    if p.returncode:
        return dict(result, status='blocked', error_type='audio_probe_failed')
    try:
        probe = json.loads(p.stdout)
        streams = probe.get('streams', [])
    except (ValueError, TypeError):
        return dict(result, status='blocked', error_type='invalid_probe_result')
    audio = [x for x in streams if x.get('codec_type') == 'audio']
    result.update(audio_streams=audio,
                  video_streams=sum(x.get('codec_type') == 'video' for x in streams),
                  duration_seconds=probe.get('format', {}).get('duration'))
    if not audio:
        if not result['video_streams']:
            return dict(result, status='blocked', error_type='no_playable_stream')
        try:
            p = subprocess.run(['/usr/bin/ffmpeg', '-nostdin', '-hide_banner',
                                '-loglevel', 'error', '-xerror', '-err_detect', 'explode',
                                '-i', str(path), '-map', '0:v', '-an', '-f', 'null', '-'],
                               capture_output=True, text=True, timeout=timeout)
        except subprocess.TimeoutExpired:
            return dict(result, status='incomplete', error_type='decode_timeout')
        if p.returncode:
            return dict(result, status='incomplete', error_type='container_decode_failed')
        if not _source_unchanged(path, before, result['source_sha256']):
            return dict(result, status='blocked', error_type='source_changed')
        return dict(result, status='inspected', audio_analysis='no_audio_stream',
                    source_stable=True, full_container_decoded=True)
    # Match current STT's selected 0:a:0. Other audio tracks are explicitly visible
    # and prevent a claim that the entire container has no sound or speech.
    try:
        p = subprocess.run(['/usr/bin/ffmpeg', '-nostdin', '-hide_banner',
                            '-loglevel', 'info', '-xerror', '-err_detect', 'explode',
                            '-i', str(path), '-map', '0:a:0', '-vn',
                            '-af', 'astats=metadata=0:reset=0', '-f', 'null', '-'],
                           capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        return dict(result, status='incomplete', audio_analysis='decode_incomplete',
                    error_type='decode_timeout')
    if p.returncode:
        return dict(result, status='incomplete', audio_analysis='decode_incomplete',
                    error_type='audio_decode_failed')
    if not _source_unchanged(path, before, result['source_sha256']):
        return dict(result, status='blocked', audio_analysis='source_changed',
                    error_type='source_changed')
    # Use only the Overall aggregate, never a silent single channel.
    overall = p.stderr.rsplit('Overall', 1)
    if len(overall) != 2:
        return dict(result, status='incomplete', audio_analysis='statistics_missing')
    peak = re.search(r'Peak level dB:\s*(-?inf|[-+\d.eE]+)', overall[1])
    samples = re.search(r'Number of samples:\s*([\d.eE+]+)', overall[1])
    if not peak or not samples:
        return dict(result, status='incomplete', audio_analysis='statistics_missing')
    peak_db, n = float(peak.group(1)), float(samples.group(1))
    if n <= 0 or math.isnan(peak_db):
        return dict(result, status='incomplete', audio_analysis='empty_decoded_audio')
    result.update(decoded_samples=n, peak_db=None if math.isinf(peak_db) else peak_db,
                  selected_audio_stream='0:a:0', full_selected_track_decoded=True,
                  source_stable=True)
    classification = ('selected_track_digital_silence' if peak_db == -math.inf
                      else 'nonzero_audio_requires_speech_review')
    return dict(result, status='inspected', audio_analysis=classification)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('file', type=Path)
    p.add_argument('--expected-size', type=int)
    p.add_argument('--timeout', type=int, default=180)
    a = p.parse_args()
    if a.expected_size is not None and a.expected_size < 0:
        p.error('expected size must be nonnegative')
    if a.timeout <= 0:
        p.error('timeout must be positive')
    print(json.dumps(inspect_file(a.file, expected_size=a.expected_size,
                                  timeout=a.timeout), ensure_ascii=False))


if __name__ == '__main__':
    main()
