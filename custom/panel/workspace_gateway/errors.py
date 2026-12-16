"""Safe, stable transport errors without exception or filesystem disclosure."""


class GatewayError(Exception):
    def __init__(self, code: str, http_status: int = 400):
        self.code, self.http_status = code, http_status
        super().__init__(code)


class StaleAttempt(GatewayError):
    def __init__(self):
        super().__init__("stale_attempt", 409)

