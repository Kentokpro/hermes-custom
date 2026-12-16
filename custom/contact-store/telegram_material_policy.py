"""Archive useful files, excluding Telegram sticker/custom-emoji media by TL attributes."""


def nonarchival_kind(message):
    document=getattr(message,'document',None)
    attributes=getattr(document,'attributes',()) or ()
    names={type(value).__name__ for value in attributes}
    if 'DocumentAttributeCustomEmoji' in names:
        return 'custom_emoji'
    if 'DocumentAttributeSticker' in names:
        return 'sticker'
    return None
