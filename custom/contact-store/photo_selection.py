"""Select the exact static Telegram Photo size used for both bytes and metadata.

Only public size metadata is returned. Access hashes and expiring file references
are never included in diagnostic evidence. Video thumbnails are a separate kind.
"""
from dataclasses import dataclass
import hashlib
import json


@dataclass(frozen=True)
class Selection:
    thumb: object
    expected_bytes: int
    evidence: dict


def select_photo(photo):
    from telethon.tl import types
    from telethon.utils import stripped_photo_to_jpg
    candidates = []
    for index, size in enumerate(getattr(photo, 'sizes', ()) or ()):
        thumb = size
        content_sha = None
        if isinstance(size, types.PhotoSizeProgressive):
            values = size.sizes
            if not values or any(type(v) is not int or v <= 0 for v in values):
                continue
            expected = max(values)
            # Installed Telethon accepts PhotoSize but not a progressive object
            # as explicit thumb. Same type/location and final byte size.
            thumb = types.PhotoSize(type=size.type, w=size.w, h=size.h, size=expected)
        elif isinstance(size, types.PhotoSize):
            expected = size.size
        elif isinstance(size, types.PhotoCachedSize):
            expected = len(size.bytes)
            content_sha = hashlib.sha256(size.bytes).hexdigest()
        elif isinstance(size, types.PhotoStrippedSize):
            raw = size.bytes
            if len(raw) < 3 or raw[0] != 1:
                continue
            data = stripped_photo_to_jpg(raw)
            expected = len(data)
            content_sha = hashlib.sha256(data).hexdigest()
        else:
            continue
        if type(expected) is not int or expected <= 0:
            continue
        kind = type(size).__name__
        type_code = getattr(size, 'type', None)
        if not isinstance(type_code, str) or not type_code or len(type_code) > 16:
            continue
        evidence = dict(policy='static-photo-size-v1', selected_kind=kind,
                        thumb_type=type_code, expected_bytes=expected,
                        width=getattr(size, 'w', None), height=getattr(size, 'h', None),
                        bytes_sha256=content_sha, video_selected=False)
        candidates.append((expected, index, Selection(thumb, expected, evidence)))
    if not candidates:
        raise ValueError('photo_size_unavailable')
    return max(candidates, key=lambda item: (item[0], item[1]))[2]


def fingerprint(selection):
    return hashlib.sha256(json.dumps(selection.evidence, sort_keys=True,
        ensure_ascii=False, separators=(',', ':')).encode()).hexdigest()
