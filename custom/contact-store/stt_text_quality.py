"""Conservative validation of text returned by STT; no inference about source silence.

Only an empty response, a response without letters/numbers, or an entire
response made of known, explicitly delimited non-speech markers is excluded.
Short words, digits and unrecognised bracketed text are retained verbatim.
"""
import hashlib
import re
import unicodedata

POLICY = "recognized-words-v1"
NON_SPEECH_ERRORS = ("no_recognized_words", "non_speech_marker", "unrecognized_speech_marker")
KNOWN_EMPTY_ERRORS = ("empty_transcript", *NON_SPEECH_ERRORS)
_MARKERS = {
    "music": "non_speech_marker", "background music": "non_speech_marker",
    "noise": "non_speech_marker", "background noise": "non_speech_marker",
    "applause": "non_speech_marker", "laughter": "non_speech_marker",
    "laughing": "non_speech_marker", "silence": "non_speech_marker",
    "музыка": "non_speech_marker", "фоновая музыка": "non_speech_marker",
    "шум": "non_speech_marker", "фоновый шум": "non_speech_marker",
    "аплодисменты": "non_speech_marker", "смех": "non_speech_marker",
    "тишина": "non_speech_marker",
    "inaudible": "unrecognized_speech_marker",
    "unintelligible": "unrecognized_speech_marker",
    "неразборчиво": "unrecognized_speech_marker",
    "неразборчивая речь": "unrecognized_speech_marker",
}
_MARKER = re.compile(r"\[([^\[\]\n]{1,64})\]|\(([^()\n]{1,64})\)|(?P<stars>\*{1,2})(?P<startext>[^*\n]{1,64})(?P=stars)|<([^<>\n]{1,64})>")

def has_words(value):
    return any(char.isalpha() or char.isnumeric() for char in value)

def _marker_reason(value):
    cursor = 0
    reasons = []
    for found in _MARKER.finditer(value):
        if has_words(value[cursor:found.start()]):
            return None
        content = found.group(1) or found.group(2) or found.group("startext") or found.group(5)
        normalized = " ".join(unicodedata.normalize("NFKC", content).casefold().split())
        reason = _MARKERS.get(normalized)
        if reason is None:
            return None
        reasons.append(reason)
        cursor = found.end()
    if not reasons or has_words(value[cursor:]):
        return None
    return "unrecognized_speech_marker" if "unrecognized_speech_marker" in reasons else "non_speech_marker"

def classify(text):
    if not isinstance(text, str):
        raise ValueError("invalid_transcript_type")
    stripped = text.strip()
    reason = ("empty_transcript" if not stripped else
              "no_recognized_words" if not has_words(stripped) else
              _marker_reason(stripped))
    return dict(policy=POLICY, recognized_words=reason is None,
                reason=reason, raw_characters=len(text),
                raw_sha256=hashlib.sha256(text.encode("utf-8")).hexdigest(),
                source_silence_confirmed=False)

def speech_text(text):
    return text.strip() if classify(text)["recognized_words"] else ""
