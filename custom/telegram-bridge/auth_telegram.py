import asyncio
import getpass
from pathlib import Path

import qrcode
from telethon import TelegramClient, errors

EXPECTED_ID = __HC_ACCOUNT_A__
BASE = Path("/var/lib/hermes_ext/telegram-bridge")


def read_config():
    result = {}
    for raw in Path("/etc/hermes_ext/telegram.env").read_text().splitlines():
        line = raw.strip()
        if line and not line.startswith("#"):
            key, value = line.split("=", 1)
            result[key.strip()] = value.strip()
    return result


async def main():
    config = read_config()

    client = TelegramClient(
        str(BASE / "client___HC_ACCOUNT_A__"),
        int(config["TG_API_ID"]),
        config["TG_API_HASH"],
        device_model="HermesExt Bridge",
        app_version="1.0",
    )

    try:
        # Подключение без автоматического входа
        await client.connect()

        if not await client.is_user_authorized():
            login = await client.qr_login()

            for attempt in range(5):
                qr = qrcode.QRCode(border=2)
                qr.add_data(login.url)
                qr.make(fit=True)

                print("\nTelegram клиента:")
                print("Настройки → Устройства → Подключить устройство")
                qr.print_ascii(tty=True)

                try:
                    await login.wait(timeout=30)
                    break

                except errors.SessionPasswordNeededError:
                    password = getpass.getpass(
                        "Telegram 2FA пароль: "
                    )
                    try:
                        await client.sign_in(password=password)
                    finally:
                        del password
                    break

                except asyncio.TimeoutError:
                    if attempt == 4:
                        raise RuntimeError(
                            "QR-код не подтверждён за 5 попыток"
                        )
                    await login.recreate()

        me = await client.get_me()

        if me is None or me.id != EXPECTED_ID:
            if me is not None:
                await client.log_out()
            raise RuntimeError(
                "Авторизован не тот Telegram-аккаунт"
            )

        print("\nАВТОРИЗАЦИЯ УСПЕШНА")
        print(f"Telegram ID: {me.id}")
        print("Файл сессии сохранён.")

    finally:
        if client.is_connected():
            await client.disconnect()


if __name__ == "__main__":
    asyncio.run(main())
