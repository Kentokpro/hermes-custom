"""Service lifecycle. Receipts and history survive stops; no queue replay command."""
from __future__ import annotations

import argparse
import os


def _registry_enabled():
    return os.environ.get('HERMES_EXT_E5_ENABLED') == '1'
import asyncio
import signal
from pathlib import Path

from .admission import Admission, CombinedAdmission
from .controller_client import VoicePermission
from .voice_archive import PostgresTranscripts
from .core import Gateway
from .engine import Engine
from .native_privacy import PrivacyGuardedNativeExecutor
from .server import Server, inherited_socket
from .settings import HERMES_HOME, gateway_config, worker_config
from .store import Store
from .worker_transport import RemoteExecutor, WorkerServer
from .speech_bridge import speech_permission


async def gateway_main(config_path):
    config = gateway_config(config_path)
    # The installer verifies and, if needed, migrates the existing transport database.
    await serve_gateway(config, initialize=False)


async def serve_gateway(config, *, initialize=True, diagnostics=None):
    """Shared lifecycle; callers must provide an independently validated config.

    The production entry above always uses the unchanged strict validator.
    The root-owned offline systemd gate has its own UUID-scoped validator and
    uses this same lifecycle rather than monkeypatching production settings.
    """
    executor = RemoteExecutor(Path(config['worker_socket']), config['worker_gid'], diagnostics=diagnostics)
    admission = CombinedAdmission(Path(config['policy_path']), executor, diagnostics=diagnostics)
    store = Store(Path(config['state_directory']), initialize=initialize)
    store.initialize_chat_catalog()
    engine = Engine(store, executor, admission)
    core = Gateway(store, executor, config['actors'], admission, engine, diagnostics=diagnostics, base_profile=executor.base_profile)
    core.e5_enabled = _registry_enabled()
    server = Server(core, caller_uid=config['frontend_uid'], caller_cgroup=config['frontend_cgroup'],
                    diagnostics=diagnostics)
    task = asyncio.create_task(server.serve(inherited_socket()))
    loop = asyncio.get_running_loop()
    for signum in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(signum, task.cancel)
    engine.start()
    try:
        await task
    except asyncio.CancelledError:
        pass
    finally:
        await asyncio.to_thread(engine.close)


def worker_main(config_path):
    config = worker_config(config_path)
    # Losing the existing receipts must stop startup so old attempts cannot be replayed.
    from .workspace_stt_runtime import attachment_speech_worker
    with attachment_speech_worker():
        serve_worker(config, initialize=False)


def serve_worker(config, *, initialize=True, diagnostics=None):
    """Same native executor and worker lifecycle for validated service configs."""
    executor = PrivacyGuardedNativeExecutor(config['native_settings'])
    admission = Admission(Path(config['policy_path']), HERMES_HOME / 'ESTOP',
                          tool_mode=config['native_settings'].tool_mode, diagnostics=diagnostics,
                          actors=config['actors'], execution_enabled=config['native_settings'].execution_enabled)
    voice_permit = VoicePermission(Path(config['policy_path']).with_name("worker.json"), admission)
    server = WorkerServer(executor, Path(config['receipt_directory']), config['actors'], admission,
                          config['gateway_uid'], config['gateway_cgroup'], initialize=initialize,
                          diagnostics=diagnostics, voice_permit=voice_permit, voice_archive=PostgresTranscripts(),
                          speech_permit=speech_permission(Path(config['policy_path']).with_name('worker.json'), admission))
    if _registry_enabled():
        from . import hermes_ext_file_catalog
        from ns_e5.mvp import active
        if active():
            from ns_e5.worker_boot import start_worker
            start_worker(server, None, hermes_ext_file_catalog, admission)
        else:
            from ns_e5.transport import install_worker
            install_worker(server, executor, hermes_ext_file_catalog, admission)
    def stopped(_signal, _frame):
        server.stop_event.set()
    for signum in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signum, stopped)
    try:
        server.serve()
    finally:
        server.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('service', choices=('gateway', 'worker'))
    parser.add_argument('--config', required=True)
    parser.add_argument('--fd', type=int, choices=(3,), default=3)
    args = parser.parse_args()
    if args.service == 'gateway':
        asyncio.run(gateway_main(args.config))
    else:
        worker_main(args.config)
