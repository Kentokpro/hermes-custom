"""Identity of the Document actually selected by Telethon download_media.

Message.file prefers a webpage's preview Photo. download_media instead prefers
its Document. Mixing their identities rejects a complete video as truncated.
No credentials, file references or Telegram session state are exposed here.
"""


class MediaIdentityError(ValueError):
    pass


def download_document_identity(message):
    if not message or not getattr(message, 'media', None):
        raise MediaIdentityError('media_unavailable')
    document = getattr(message, 'document', None)
    identifier = getattr(document, 'id', None)
    size = getattr(document, 'size', None)
    if type(identifier) is not int:
        raise MediaIdentityError('unsupported_audio_media_identity')
    if type(size) is not int or size <= 0:
        raise MediaIdentityError('invalid_source_size')
    return identifier, size, getattr(document, 'mime_type', '')
