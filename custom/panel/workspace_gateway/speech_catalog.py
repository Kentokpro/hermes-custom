"""Russian speech presets from the OpenRouter public catalogs, checked 2026-12-08.

Rates are USD per million of the stated billing unit, not interchangeable
character/byte/token estimates. No browser-supplied voice/provider parameters.
"""
from copy import deepcopy

from .errors import GatewayError

DEFAULT_MODEL = "microsoft/mai-voice-2.1-flash"
RETIRED_MODELS = frozenset(("fish-audio/s1", "qwen/qwen-audio-3.1-tts-next"))
MODELS = (
    {"id": "elevenlabs/eleven-flash-v2.5", "label": "ElevenLabs Flash v2.5 — George, русский",
     "price_label": "USD 40 / 1 млн символов", "language": "ru",
     "voice": "george", "response_format": "mp3",
     "provider": {"options": {"elevenlabs": {"language_code": "ru"}}, "allow_fallbacks": False}},
    {"id": "elevenlabs/eleven-v4-turbo", "label": "ElevenLabs v4 Turbo — George, русский",
     "price_label": "USD 40 / 1 млн символов", "language": "ru",
     "voice": "george", "response_format": "mp3",
     "provider": {"options": {"elevenlabs": {"language_code": "ru"}}, "allow_fallbacks": False}},
    {"id": DEFAULT_MODEL, "label": "Microsoft MAI Voice 2.1 Flash — Маша, русский",
     "price_label": "USD 15 / 1 млн символов", "language": "ru",
     "voice": "ru-RU-Masha:MAI-Voice-2.1-Flash", "response_format": "mp3"},
    {"id": "qwen/qwen-audio-3.1-tts-flash", "label": "Qwen Audio 3.1 TTS Flash — Veter, русский",
     "price_label": "USD 0.23 / 1 млн входных текстовых токенов + USD 1.87 / 1 млн выходных аудиотокенов",
     "language": "ru", "voice": "qwen-audio-3.1-tts-flash-veter_ru",
     "response_format": "mp3"},
    {"id": "google/gemini-3.8-flash-lite-tts", "label": "Google Gemini 3.8 Flash Lite TTS — Kore, русский",
     "price_label": "USD 0.50 / 1 млн входных текстовых токенов + USD 6 / 1 млн выходных аудиотокенов",
     "language": "ru", "voice": "Kore", "response_format": "wav"},
    {"id": "fish-audio/s2.1-pro", "label": "Fish Audio S2.1 Pro — Артём, русский (фиксированный голос)",
     "price_label": "USD 15 / 1 млн байтов UTF-8", "language": "ru",
     "voice": "b871e425b6c0442baa5cf73f6c336bbe",
     "response_format": "mp3"},
    {"id": "deepgram/flux-tts", "label": "Deepgram Flux TTS",
     "price_label": "USD 45 / 1 млн символов", "language": "ru",
     "response_format": "mp3", "voice": "flux-andrei-ru"},
    {"id": "elevenlabs/eleven-turbo-v2.5", "label": "ElevenLabs Turbo v2.5",
     "price_label": "USD 40 / 1 млн символов", "language": "ru",
     "response_format": "mp3", "voice": "george",
     "provider": {"allow_fallbacks": False, "options": {"elevenlabs": {"language_code": "ru"}}}},
    {"id": "elevenlabs/eleven-v3", "label": "ElevenLabs v3",
     "price_label": "USD 80 / 1 млн символов", "language": "ru",
     "response_format": "mp3", "voice": "george",
     "provider": {"allow_fallbacks": False, "options": {"elevenlabs": {"language_code": "ru"}}}},
    {"id": "elevenlabs/eleven-v3-conversational", "label": "ElevenLabs v3 Conversational",
     "price_label": "USD 40 / 1 млн символов", "language": "ru",
     "response_format": "mp3", "voice": "george",
     "provider": {"allow_fallbacks": False, "options": {"elevenlabs": {"language_code": "ru"}}}},
    {"id": "elevenlabs/eleven-v4", "label": "ElevenLabs v4",
     "price_label": "USD 80 / 1 млн символов", "language": "ru",
     "response_format": "mp3", "voice": "george",
     "provider": {"allow_fallbacks": False, "options": {"elevenlabs": {"language_code": "ru"}}}},
    {"id": "fish-audio/s2-pro", "label": "Fish Audio S2 Pro",
     "price_label": "USD 15 / 1 млн байтов UTF-8", "language": "ru",
     "response_format": "mp3", "voice": "b871e425b6c0442baa5cf73f6c336bbe"},
    {"id": "fish-audio/s2.1-pro-free:free", "label": "Fish Audio S2.1 Pro (бесплатный)",
     "price_label": "Бесплатный маршрут", "language": "ru",
     "response_format": "mp3", "voice": "b871e425b6c0442baa5cf73f6c336bbe",
     "provider": {"allow_fallbacks": False, "only": ["fish-audio"]}},
    {"id": "google/gemini-2.5-flash-tts", "label": "Google Gemini 2.5 Flash TTS",
     "price_label": "USD 0.5 / 1 млн входных текстовых токенов + USD 10 / 1 млн выходных аудиотокенов", "language": "ru",
     "response_format": "wav", "voice": "Kore"},
    {"id": "google/gemini-2.5-pro-tts", "label": "Google Gemini 2.5 Pro TTS",
     "price_label": "USD 1 / 1 млн входных текстовых токенов + USD 20 / 1 млн выходных аудиотокенов", "language": "ru",
     "response_format": "wav", "voice": "Kore"},
    {"id": "google/gemini-3.1-flash-tts-preview", "label": "Google Gemini 3.1 Flash TTS Preview",
     "price_label": "USD 1 / 1 млн входных текстовых токенов + USD 20 / 1 млн выходных аудиотокенов", "language": "ru",
     "response_format": "wav", "voice": "Kore"},
    {"id": "google/gemini-3.8-flash-tts", "label": "Google Gemini 3.8 Flash TTS",
     "price_label": "USD 0.5 / 1 млн входных текстовых токенов + USD 9 / 1 млн выходных аудиотокенов", "language": "ru",
     "response_format": "wav", "voice": "Kore"},
    {"id": "heygen/heygen-voice-1", "label": "HeyGen Voice",
     "price_label": "USD 15 / 1 млн символов", "language": "ru",
     "response_format": "pcm", "voice": "nadine",
     "pcm_fixed": (44100, 1),
     "provider": {"allow_fallbacks": False, "options": {"heygen": {"language": "ru"}}}},
    {"id": "heygen/heygen-voice-1-turbo", "label": "HeyGen Voice Turbo",
     "price_label": "USD 4 / 1 млн символов", "language": "ru",
     "response_format": "pcm", "voice": "nadine",
     "pcm_fixed": (44100, 1),
     "provider": {"allow_fallbacks": False, "options": {"heygen": {"language": "ru"}}}},
    {"id": "heygen/heygen-voice-1-turbo:free", "label": "HeyGen Voice Turbo (бесплатный)",
     "price_label": "Бесплатный маршрут", "language": "ru",
     "response_format": "pcm", "voice": "nadine",
     "pcm_fixed": (44100, 1),
     "provider": {"allow_fallbacks": False, "options": {"heygen": {"language": "ru"}}, "only": ["heygen"]}},
    {"id": "microsoft/mai-voice-2.1", "label": "Microsoft AI MAI-Voice-2.1",
     "price_label": "USD 22 / 1 млн символов", "language": "ru",
     "response_format": "mp3", "voice": "ru-RU-Masha:MAI-Voice-2.1"},
    {"id": "minimax/speech-2.8-hd", "label": "MiniMax Speech 2.8 HD",
     "price_label": "USD 100 / 1 млн символов", "language": "ru",
     "response_format": "mp3", "voice": "Russian_ReliableMan"},
    {"id": "minimax/speech-2.8-turbo", "label": "MiniMax Speech 2.8 Turbo",
     "price_label": "USD 60 / 1 млн символов", "language": "ru",
     "response_format": "mp3", "voice": "Russian_ReliableMan"},
    {"id": "mistralai/voxtral-mini-tts-3-0", "label": "Mistral Voxtral TTS 3",
     "price_label": "USD 13 / 1 млн символов", "language": "ru",
     "response_format": "mp3", "voice": "voice_3132"},
    {"id": "speechify/simba-3.5", "label": "Speechify Simba 3.5",
     "price_label": "USD 15 / 1 млн символов", "language": "ru",
     "response_format": "mp3", "voice": "alec",
     "provider": {"allow_fallbacks": False, "options": {"speechify": {"language": "ru-RU"}}}},
    {"id": "x-ai/grok-voice-tts-1.0", "label": "Grok Voice TTS 1.0 — Eve",
     "price_label": "USD 15 / 1 млн символов", "language": "ru",
     "response_format": "mp3", "voice": "eve",
     "provider": {"allow_fallbacks": False, "options": {"xai": {"language": "ru"}}}},
    {"id": "assemblyai/assemblyai-tts-1-1", "label": "AssemblyAI TTS 1.1 · русский",
     "price_label": "USD 15 / 1 млн символов", "language": "ru",
     "response_format": "mp3", "voice": "aai-kliment",
     "provider": {"allow_fallbacks": False, "options": {"assemblyai": {"language": "ru"}}}},
    {"id": "bytedance-seed/seed-tts-3-0", "label": "ByteDance Seed-TTS 3.0 · русский",
     "price_label": "USD 20 / 1 млн символов", "language": "ru",
     "response_format": "mp3", "voice": "multi_male_pavel_v3_uranus_bigtts"},
    {"id": "elevenlabs/eleven-multilingual-v2", "label": "ElevenLabs Multilingual v2 · русский по тексту",
     "price_label": "USD 80 / 1 млн символов", "language": "ru",
     "response_format": "mp3", "voice": "george"},
    {"id": "fish-audio/drama-3", "label": "Fish Audio Drama 3 · русский",
     "price_label": "USD 10 / 1 млн байтов UTF-8", "language": "ru",
     "response_format": "mp3", "voice": "b871e425b6c0442baa5cf73f6c336bbe"},
    {"id": "fish-audio/s3-pro:free", "label": "Fish Audio S3 Pro (бесплатный) · русский",
     "price_label": "Бесплатный маршрут", "language": "ru",
     "response_format": "mp3", "voice": "b871e425b6c0442baa5cf73f6c336bbe",
     "provider": {"allow_fallbacks": False, "only": ["fish-audio"]}},
    {"id": "qwen/qwen-audio-3.0-tts-flash", "label": "Qwen Audio 3.0-TTS Flash · русский",
     "price_label": "USD 15 / 1 млн символов", "language": "ru",
     "response_format": "mp3", "voice": "loongjohn"},
    {"id": "qwen/qwen-audio-3.0-tts-plus", "label": "Qwen Audio 3.0-TTS Plus · русский",
     "price_label": "USD 20 / 1 млн символов", "language": "ru",
     "response_format": "mp3", "voice": "longanlingxin"},
    {"id": "qwen/qwen-audio-3.1-tts-plus", "label": "Qwen Audio 3.1-TTS Plus · русский",
     "price_label": "USD 30 / 1 млн символов", "language": "ru",
     "response_format": "mp3", "voice": "longanlingxin_v3.1"},
    {"id": "qwen/qwen3-tts-1.7b", "label": "Qwen3 TTS 1.7B · русский по тексту",
     "price_label": "USD 20 / 1 млн символов", "language": "ru",
     "response_format": "mp3", "voice": "vivian"},
)


def model_spec(model_id):
    for spec in MODELS:
        if spec["id"] == model_id:
            result = deepcopy(spec)
            result.setdefault("provider", {"allow_fallbacks": False})
            return result
    raise GatewayError("speech_model_unavailable", 400)


def selected_model(row):
    if row is None or row["model"] in RETIRED_MODELS:
        return DEFAULT_MODEL
    return row["model"]


def public_models():
    return [{key: spec[key] for key in ("id", "label", "price_label", "language")} for spec in MODELS]
