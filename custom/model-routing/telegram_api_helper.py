"""Bounded Telegram API operations for the explicitly approved control group.

Executed by the managed Hermes launcher as hermes. Never print the bot token or
HTTP exception URLs. There is deliberately no generic sendMessage operation.
"""
import contextlib
import json
import sys
from urllib.request import Request, urlopen

CONTROL_CHAT = '-__HC_GROUP__'


def main():
    request = json.load(sys.stdin)
    method = request.get('method')
    params = request.get('params', {})
    if method not in {'getMe', 'getChat', 'getChatMember', 'createForumTopic'}:
        raise ValueError('unsupported Telegram operation')
    if method != 'getMe' and str(params.get('chat_id')) != CONTROL_CHAT:
        raise ValueError('control group mismatch')
    with contextlib.redirect_stdout(sys.stderr):
        import gateway.run  # load the installed profile's canonical environment
        from gateway.config import Platform, load_gateway_config
        config = load_gateway_config()
        platform = config.platforms.get(Platform.TELEGRAM)
        if not platform or not platform.enabled or not platform.token:
            raise RuntimeError('Telegram bot is unavailable')
        token = platform.token
    payload = json.dumps(params).encode()
    req = Request('https://api.telegram.org/bot' + token + '/' + method,
                  data=payload, headers={'Content-Type': 'application/json'})
    try:
        with urlopen(req, timeout=30) as response:
            body = json.load(response)
    except Exception as exc:
        # A create with a lost response has an unknown external outcome.
        raise RuntimeError('Telegram transport outcome unknown: ' + type(exc).__name__) from None
    if body.get('ok') is not True:
        raise RuntimeError('Telegram rejected operation; error_code=' + str(body.get('error_code')))
    print(json.dumps(body['result'], ensure_ascii=False))


if __name__ == '__main__':
    try:
        main()
    except Exception as exc:
        print(json.dumps({'error': type(exc).__name__, 'detail': str(exc)}))
        raise SystemExit(1)
