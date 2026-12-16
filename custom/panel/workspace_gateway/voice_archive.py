"""Canonical immutable Workspace speech transcripts, using PostgreSQL peer auth."""
import base64
import json
import subprocess

from .errors import GatewayError
from .schema import text


class PostgresTranscripts:
    """The worker role needs only SELECT and INSERT on the Workspace table."""

    def _execute(self, sql, values=None):
        # The SQL and the destination are fixed. The payload travels on stdin
        # and contains only base64, never psql syntax or data on the command line.
        payload = base64.b64encode(json.dumps(values or {}, ensure_ascii=False).encode()).decode()
        program = (
            "\\set data '" + payload + "'\n"
            "BEGIN;\nSET LOCAL statement_timeout='3s';\nSET LOCAL lock_timeout='2s';\n"
            "SET LOCAL synchronous_commit=on;\n" + sql + "\nCOMMIT;\n"
        )
        try:
            result = subprocess.run(
                ["/usr/bin/psql", "-XqAtw", "-v", "ON_ERROR_STOP=1",
                 "-h", "/run/postgresql", "-U", "hermes", "-d", "hermes_ext"],
                input=program, text=True, encoding="utf-8", capture_output=True,
                timeout=7, env={"LC_ALL": "C", "PGCLIENTENCODING": "UTF8",
                                "PGCONNECT_TIMEOUT": "2", "PGAPPNAME": "hermes_ext-workspace-stt"},
            )
            if result.returncode:
                raise ValueError("archive_unavailable")
            return result.stdout.strip()
        except (OSError, ValueError, subprocess.SubprocessError) as exc:
            raise GatewayError("voice_storage_unavailable", 503) from exc

    _record = """jsonb_to_record(convert_from(decode(:'data','base64'),'UTF8')::jsonb) AS
        x(recording_id uuid, account_id bigint, actor_id text, conversation_id uuid,
          mode text, mime text, source_sha256 text, provider text, model text, transcript text)"""
    _table = "public.workspace_voice_transcripts"

    def check(self):
        sql = """SELECT current_user='hermes'
                  AND has_table_privilege(current_user,'public.workspace_voice_transcripts','INSERT')
                  AND has_table_privilege(current_user,'public.workspace_voice_transcripts','SELECT');"""
        if self._execute(sql) != "t":
            raise GatewayError("voice_storage_unavailable", 503)

    def put(self, record):
        columns = ("recording_id", "account_id", "actor_id", "conversation_id", "mode",
                   "mime", "source_sha256", "provider", "model", "transcript")
        names = ",".join(columns)
        checks = " AND ".join(f"t.{col}=x.{col}" for col in columns)
        # Separate statements under READ COMMITTED also see a concurrent winner.
        sql = f"""INSERT INTO {self._table} ({names})
                 SELECT {names} FROM {self._record} ON CONFLICT (recording_id) DO NOTHING;
                 SELECT 1 FROM {self._table} t, {self._record} WHERE {checks};"""
        if self._execute(sql, record) != "1":
            raise GatewayError("voice_storage_unavailable", 503)

    def read(self, actor, cid, rid):
        sql = f"""SELECT encode(convert_to(t.transcript,'UTF8'),'hex')
                 FROM {self._table} t, {self._record}
                 WHERE t.recording_id=x.recording_id AND t.actor_id=x.actor_id
                   AND t.account_id=x.account_id AND t.conversation_id=x.conversation_id;"""
        result = self._execute(sql, {"recording_id": rid, "account_id": actor.account_id,
                                     "actor_id": actor.actor_id, "conversation_id": cid})
        try:
            return text(bytes.fromhex(result).decode("utf-8"))
        except (GatewayError, ValueError, UnicodeError) as exc:
            raise GatewayError("voice_storage_unavailable", 503) from exc
