"""Drop unaddressed chatter from every sender in one group before dispatch."""
import logging
import re

ADDRESS = re.compile(r'(?<![\w@])гермес(?!\w)|(?<![\w@])offline.invalid(?!\w)', re.IGNORECASE)

CHAT_ID = -__HC_ROOM__

logger = logging.getLogger('group_address_gate')


async def guard(update, context):
    from telegram.ext import ApplicationHandlerStop
    msg = update.effective_message
    if msg is not None and ADDRESS.search(msg.text or msg.caption or ''):
        return
    if msg is not None:
        logger.info('group-address-gate dropped chat=%s user=%s message=%s',
                    msg.chat_id, getattr(msg.from_user, 'id', None), msg.message_id)
    raise ApplicationHandlerStop


def install_all_senders(application, adapter):
    from telegram.ext import MessageHandler, filters
    application.add_handler(
        MessageHandler(filters.Chat(CHAT_ID),
                       guard, block=True), group=-1000)
    logger.info('group-address-gate installed chat=%s sender_scope=all priority=-1000',
                CHAT_ID)


# Preserve the test/installation entrypoint; the descriptive factory identity
# lets the running gateway install this widened gate without a restart.
install = install_all_senders


def register(ctx):
    ctx.register_telegram_handler(install_all_senders)
