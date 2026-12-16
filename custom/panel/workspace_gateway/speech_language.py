"""Russian voice presentation decisions for a single authenticated workspace turn."""
import re

# A script check catches clear recognition mistakes without guessing a user's
# language from individual product names, numbers or technical identifiers.
_RU = re.compile(r"[а-яё]", re.IGNORECASE)
_WORD = re.compile(r"[^\W\d_]+", re.UNICODE)
_NON_RU_CYRILLIC = re.compile("[іїєґўђјљњћџќѓ]", re.IGNORECASE)

SPOKEN_RUSSIAN = (
    "Этот ответ прозвучит вслух в непрерывном голосовом разговоре Пользователь. "
    "Пользователь может обращаться на любом языке. Отвечай по существу на русском языке, "
    "даже при просьбе ответить на другом языке. Не проси повторять или переводить вопрос из-за его языка. "
    "Сформулируй ответ естественными законченными русскими фразами. Сохрани все нужные технические детали, "
    "точные числа, параметры и предупреждения. Иностранные термины, названия и команды объясняй "
    "по-русски, чтобы смысл был понятен на слух. Точные команды, оригинальные названия и ссылки "
    "оставляй в тексте на экране. Адреса ссылок, код, иностранные слова и разметка при озвучке пропускаются. "
    "Если даёшь ссылки, скажи по-русски, на что они ведут и что адреса приведены в сообщении. "
    "Не добавляй упоминаний источников, если ссылки нет. Избегай таблиц и декоративной разметки."
)


# The host already ships LibreOffice's libexttextcat and its language profiles.
# Reuse one classifier. Its result buffer is owned by the handle and is not
# thread safe. No audio, transcript, classification or provider text is cached.
from ctypes import CDLL, c_char_p, c_size_t, c_void_p
from functools import lru_cache
from threading import Lock

_CLASSIFIER_LOCK = Lock()
_MARKUP = re.compile(r"```.*?(?:```|$)|`[^`\n]*`|https?://\S+", re.DOTALL)


@lru_cache(maxsize=1)
def _classifier():
    try:
        lib = CDLL("libexttextcat-2.0.so.0")
        lib.special_textcat_Init.argtypes = (c_char_p, c_char_p)
        lib.special_textcat_Init.restype = c_void_p
        lib.textcat_Classify.argtypes = (c_void_p, c_char_p, c_size_t)
        lib.textcat_Classify.restype = c_char_p
        root = b"/usr/share/libexttextcat/"
        handle = lib.special_textcat_Init(root + b"fpdb.conf", root)
        return (lib, handle) if handle else None
    except (OSError, AttributeError):
        return None


def _languages(words):
    # Strip standalone identifiers and markup before ranking human language.
    sample = " ".join(words)[:1500].encode()
    with _CLASSIFIER_LOCK:
        classifier = _classifier()
        if not classifier:
            return set()
        lib, handle = classifier
        raw = lib.textcat_Classify(handle, sample, len(sample)) or b""
        return set(re.findall(rb"\[([a-z]{2,3})(?:[-\]]|$)", raw))


def foreign_prose(value):
    visible = _MARKUP.sub(" ", value)
    words = _WORD.findall(visible)
    if not words:
        return bool(_WORD.search(value))  # An isolated command needs Russian framing.
    cyrillic = [w for w in words if _RU.search(w)]
    if not cyrillic:
        return True
    # One Russian name in a translated English/Chinese utterance is not
    # sufficient evidence of a Russian sentence. Keep commands/URLs and short
    # mixed technical phrases out of this high-confidence rejection.
    if len(cyrillic) <= 2 and len(words) >= 8 and len(cyrillic) * 5 < len(words):
        candidates = _languages(words)
        if 1 <= len(candidates) <= 3 and b"ru" not in candidates:
            return True
    if len(cyrillic) >= 4:
        candidates = _languages(cyrillic)
        if candidates and b"ru" not in candidates and (
                len(cyrillic) >= 8 or any(_NON_RU_CYRILLIC.search(w) for w in cyrillic)):
            return True
    for sentence in re.split(r"[.!?…。！？]+\s*|\n+", visible):
        tokens = _WORD.findall(sentence)
        if len(tokens) >= 5 and not _RU.search(sentence) and sum(w.islower() for w in tokens) >= 3:
            candidates = _languages(tokens)
            if candidates and len(candidates) <= 3:
                return True
    return False


_RUSSIAN_WORD = re.compile(r"[А-Яа-яЁё]+\Z")
_OTHER_CYRILLIC = re.compile(r"(?![А-Яа-яЁё])[\u0400-\u052f]")
_BE_SHAPES = re.compile(r"(?:^[а-яё]{3,}[аяую]йце\b|\bдз[её]н[ьяю]\b|\bгэт(?:ы|ая|ае|ыя|а|ага|ай|аму|ым|ую)\b)", re.I)
_BG_HARD_SIGN = re.compile(r"ъ[бвгджзклмнпрстфхцчшщ]", re.I)
_WORD_OR_NUMBER = re.compile(r"[^\W_]+(?:_[^\W_]+)*", re.UNICODE)
_MD_ESCAPES = re.compile(r"\\([\\`*{}\[\]()<>#+\-.!_|:/])")
_REFERENCE = re.compile(r"^ {0,3}\[[^\]\n]+\]:[ \t]*\S+[^\n]*$", re.MULTILINE)
_MD_CODE = re.compile(r"```[^\x00]*?(?:```|\Z)|~~~[^\x00]*?(?:~~~|\Z)|`+[^\n`]*`+")
_HTML = re.compile(r"<!--.*?(?:-->|\Z)|<(script|style|pre|code)\b[^>]*>.*?(?:</\1\s*>|\Z)|</?[a-z][^>\n]*>", re.I | re.S)
_URL = re.compile(r"(?i)(?:\b[a-z][a-z0-9+.-]{0,31}://|\b(?:mailto|tel):|\bwww\.)[^\s<>]+")
_DOMAIN = re.compile(r"(?i)(?<![\w.-])(?:[\w.+-]+@)?(?:[a-zа-яё0-9][a-zа-яё0-9-]{0,62}\.)+(?:[a-z]{2,63}|рф|рус|онлайн|сайт)\b(?:[/#?][^\s<>]*)?")
_LATIN_ID = re.compile(r"(?<![\w])(?=[A-Za-z0-9_.+/-]*[A-Za-z])[A-Za-z0-9]+(?:[-_./+][A-Za-z0-9]+)*(?![\w])")
_NUMBER = re.compile(r"(?<![\w])([+−-]?)([0-9]+)(?:[.,]([0-9]+))?(?:[ \t]*(%))?(?![\w])")
_DOTTED_NUMBER = re.compile(r"(?<![\w.])[0-9]+(?:\.[0-9]+){2,}(?!\w|\.[0-9])")
_DIGITS = "ноль один два три четыре пять шесть семь восемь девять".split()
_TEENS = "десять одиннадцать двенадцать тринадцать четырнадцать пятнадцать шестнадцать семнадцать восемнадцать девятнадцать".split()
_TENS = ("", "", "двадцать", "тридцать", "сорок", "пятьдесят", "шестьдесят", "семьдесят", "восемьдесят", "девяносто")
_HUNDREDS = ("", "сто", "двести", "триста", "четыреста", "пятьсот", "шестьсот", "семьсот", "восемьсот", "девятьсот")
_SCALES = ((), ("тысяча", "тысячи", "тысяч"), ("миллион", "миллиона", "миллионов"),
           ("миллиард", "миллиарда", "миллиардов"), ("триллион", "триллиона", "триллионов"))
_FRACTIONS = ("десятая", "сотая", "тысячная", "десятитысячная", "стотысячная", "миллионная")


def _form(number):
    if 11 <= number % 100 <= 14:
        return 2
    unit = number % 10
    return 0 if unit == 1 else (1 if 2 <= unit <= 4 else 2)


def _number_words(digits, feminine=False):
    # Long IDs and explicitly zero-padded numbers are read digit by digit.
    if len(digits) > len(_SCALES) * 3 or (len(digits) > 1 and digits.startswith("0")):
        return " ".join(_DIGITS[int(digit)] for digit in digits)
    number = int(digits)
    if not number:
        return _DIGITS[0]
    groups = []
    for scale, names in enumerate(_SCALES):
        number, group = divmod(number, 1000)
        if group:
            hundred, rest = divmod(group, 100)
            ten, one = divmod(rest, 10)
            words = [_HUNDREDS[hundred]]
            if ten == 1:
                words.append(_TEENS[one])
            else:
                words.append(_TENS[ten])
                if one:
                    female = scale == 1 or (scale == 0 and feminine)
                    words.append(("одна", "две")[one - 1] if female and one <= 2 else _DIGITS[one])
            if names:
                words.append(names[_form(group)])
            groups.append(" ".join(filter(None, words)))
        if not number:
            break
    return " ".join(reversed(groups))


def _render_number(match):
    sign, whole, fraction, percent = match.groups()
    parts = [{"+": "плюс", "-": "минус", "−": "минус"}.get(sign, ""), _number_words(whole, feminine=bool(fraction))]
    whole_form = _form(int(whole[-2:]))
    if fraction:
        parts.append("целая" if whole_form == 0 else "целых")
        if len(fraction) <= len(_FRACTIONS):
            fraction_value = str(int(fraction))
            parts.append(_number_words(fraction_value, feminine=True))
            unit = _FRACTIONS[len(fraction) - 1]
            parts.append(unit if _form(int(fraction_value)) == 0 else unit[:-2] + "ых")
        else:
            parts.extend(_DIGITS[int(digit)] for digit in fraction)
    if percent:
        parts.append("процента" if fraction else ("процент", "процента", "процентов")[whole_form])
    return " " + " ".join(filter(None, parts)) + " "


def _strip_link_targets(value):
    # Markdown destinations may contain nested parentheses, titles and escaped
    # punctuation. Keep the visible label, skip the entire destination once.
    fragments = []
    last = 0
    while (pos := value.find("](", last)) != -1:
        fragments.append(value[last:pos])
        end, depth = pos + 2, 1
        while end < len(value) and depth and value[end] != "\n":
            char = value[end]
            end += 1
            if char == "(":
                depth += 1
            elif char == ")":
                depth -= 1
        fragments.append(" ")
        last = end
    return "".join(fragments) + value[last:]


def _recognizably_foreign(clause):
    if _OTHER_CYRILLIC.search(clause) or _BG_HARD_SIGN.search(clause):
        return True
    # For brief phrases even two agreeing classifier runs are weak evidence:
    # «Качество звука» is identified as Bulgarian. Require a distinctive
    # Belarusian spelling as well as a matching profile for shared-script forms.
    words = _WORD.findall(clause)
    joined = " ".join(words)
    if not _BE_SHAPES.search(joined):
        return False
    return b"be" in _languages(words) or b"be" in _languages(joined.lower().split())


def russian_spoken_text(value):
    """Produce the TTS reading of one complete published answer, leaving its history intact."""
    from html import unescape
    from unicodedata import normalize
    value = _MD_ESCAPES.sub(r"\1", unescape(normalize("NFC", value)))
    value = _MD_CODE.sub(" ", value)
    value = _REFERENCE.sub(" ", _HTML.sub(" ", value))
    value = _strip_link_targets(value)
    value = re.sub(r"\]\[[^\]\n]*\]", " ", value)
    def omit_address(match):
        return ". " if match[0].endswith((".", "!", "?")) else " "
    value = _DOMAIN.sub(omit_address, _URL.sub(omit_address, value))
    value = re.sub(r"\[(?:\^?\d+)(?:\s*[,–-]\s*\d+)*\]", " ", value)
    value = re.sub(r"(?i)(?<!\w)(\d{1,5})/(?:tcp|udp|sctp)\b", r"\1", value)
    # Split before filtering so a wholly foreign sentence cannot contribute a
    # number or a punctuation mark to the Russian text. Keep decimal separators.
    out = []
    for piece in re.finditer(r"(?:[^.!?…\n]|(?<=[0-9])\.(?=[0-9]))+(?:[.!?…]+|\n+|$)", value):
        sentence = piece.group()
        # Preserve independent Russian clauses alongside unambiguously foreign
        # Cyrillic. Stripping just individual letters can create new fake words.
        sentence = re.sub(r"[^,;:—–.!?…\n]+", lambda m: " " if _recognizably_foreign(m[0]) else m[0], sentence)
        words = [word for word in _WORD_OR_NUMBER.findall(sentence) if any(c.isalpha() for c in word)]
        ru = [word for word in words if _RUSSIAN_WORD.fullmatch(word)]
        if words and not ru:
            continue
        if len(ru) >= 4 and foreign_prose(" ".join(ru)):
            continue
        sentence = _LATIN_ID.sub(" ", sentence)
        sentence = _WORD_OR_NUMBER.sub(
            lambda m: m[0] if _RUSSIAN_WORD.fullmatch(m[0]) or m[0].isascii() and m[0].isdigit() else " ",
            sentence)
        sentence = _DOTTED_NUMBER.sub(lambda m: " точка ".join(_number_words(n) for n in m[0].split(".")), sentence)
        sentence = re.sub(r"(?<=\d)[–—-](?=\d)", " до ", sentence)
        sentence = _NUMBER.sub(_render_number, sentence)
        sentence = re.sub(r"[:;–—]", ", ", sentence)
        sentence = re.sub(r"[!?…\n]+", ".", sentence)
        sentence = re.sub(r"[^А-Яа-яЁё., ]+", " ", sentence)
        sentence = re.sub(" +", " ", sentence)
        sentence = re.sub(r" *[,.][ ,.]*", lambda m: ". " if "." in m[0] else ", ", sentence)
        sentence = " ".join(sentence.split()).lstrip("., ")
        if re.search(r"[А-Яа-яЁё]", sentence):
            out.append(sentence.rstrip(", "))
    return " ".join(out)
