#!/usr/bin/env python3
"""Read-only Telegram identity resolver. Run as nsbridge with owner's MTProto session."""
import argparse
import asyncio
import json
import os
import re
import sys
from pathlib import Path

from telethon import TelegramClient
from telethon.errors import FloodWaitError
from telethon.tl.functions.contacts import GetContactsRequest

OWNER = __HC_ACCOUNT_A__
SESSION = "/var/lib/hermes_ext/telegram-bridge/client___HC_ACCOUNT_A__.session"

def classify(value):
    value = value.strip()
    if re.fullmatch(r"[1-9][0-9]{3,19}", value):
        return "id", int(value)
    m = re.fullmatch(r"(?:https?://)?t\.me/([A-Za-z][A-Za-z0-9_]{4,31})/?", value)
    if m:
        return "username", m.group(1)
    if re.fullmatch(r"@[A-Za-z][A-Za-z0-9_]{4,31}", value):
        return "username", value[1:]
    return "name", value

def serialize(u, source):
    return {"id": int(u.id), "username": getattr(u, "username", None), "first_name": getattr(u, "first_name", None), "last_name": getattr(u, "last_name", None), "source": source}

async def resolve(query):
    api_id = int(os.environ["TG_API_ID"])
    api_hash = os.environ["TG_API_HASH"]
    async with TelegramClient(SESSION, api_id, api_hash, flood_sleep_threshold=0) as client:
        me = await client.get_me()
        if int(me.id) != OWNER:
            raise RuntimeError("Unexpected Telegram account")
        kind, val = classify(query)
        candidates = {}
        if kind == "username":
            user = await client.get_entity(val)
            if not getattr(user, "bot", False) and getattr(user, "id", None):
                candidates[int(user.id)] = serialize(user, "username")
        elif kind == "id":
            # Bare numeric IDs may be impossible to resolve without access_hash in session cache.
            try:
                user = await client.get_entity(val)
                if getattr(user, "id", None):
                    candidates[int(user.id)] = serialize(user, "id")
            except (ValueError, TypeError):
                return {"status": "not_resolved", "query": query, "reason": "numeric_id_not_in_session_cache"}
        else:
            if len(val) < 2:
                return {"status": "need_detail", "query": query, "reason": "name_too_short"}
            # Contacts known to the authorized Telegram account only.
            result = await client(GetContactsRequest(hash=0))
            words = val.casefold().split()
            for u in result.users:
                name = " ".join(filter(None, (getattr(u,"first_name",None),getattr(u,"last_name",None)))).casefold()
                username = (getattr(u,"username",None) or "").casefold()
                if all(w in name or w in username for w in words):
                    candidates[int(u.id)] = serialize(u, "contacts")
            # Existing dialogs can include people not present in Telegram contacts.
            if not candidates:
                async for dialog in client.iter_dialogs(limit=250):
                    u = dialog.entity
                    if not getattr(u,"id",None) or not hasattr(u,"first_name"):
                        continue
                    name = " ".join(filter(None,(getattr(u,"first_name",None),getattr(u,"last_name",None)))).casefold()
                    username = (getattr(u,"username",None) or "").casefold()
                    if all(w in name or w in username for w in words):
                        candidates[int(u.id)] = serialize(u,"dialog")
        found = list(candidates.values())[:20]
        return {"status": "found" if len(found)==1 else ("ambiguous" if found else "not_found"), "query": query, "candidates": found, "truncated":len(candidates)>20}

async def main():
    p=argparse.ArgumentParser()
    p.add_argument("query")
    args=p.parse_args()
    try:
        print(json.dumps(await resolve(args.query),ensure_ascii=False))
    except FloodWaitError as ex:
        print(json.dumps({"status":"flood_wait","retry_after_seconds":ex.seconds}))
    except Exception as ex:
        print(json.dumps({"status":"error","error_type":type(ex).__name__}))
        sys.exit(1)

if __name__ == "__main__":
    asyncio.run(main())
