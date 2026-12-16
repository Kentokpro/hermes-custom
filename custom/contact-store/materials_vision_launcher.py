"""Use the existing R2 managed-runtime adapter, without copying its bootstrap."""
from pathlib import Path
import os
import sys

sys.path.insert(0,'/opt/hermes_ext/chatgpt-bridge')
from runtime_adapter import _child_env, managed_command


def main():
    env=_child_env()
    worker=Path(__file__).resolve().with_name('materials_vision_worker.py')
    command=managed_command('/etc/hermes_ext/materials-broker.json',env=env,
                            check='--check' in sys.argv[1:],runner_path=worker)
    os.execve(command[0],command,env)


if __name__=='__main__':
    main()
