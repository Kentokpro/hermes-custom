"""Use the installed managed bootstrap; independent host OFF remains E3."""
from pathlib import Path
import os
import sys
sys.path.insert(0,'/opt/hermes_ext/chatgpt-bridge')
from runtime_adapter import _child_env,managed_command

def main():
    env=_child_env()
    command=managed_command('/etc/hermes_ext-material-throughput.json',env=env,
        check='--check' in sys.argv[1:],runner_path=Path(__file__).resolve().with_name('material_description_worker.py'))
    os.execve(command[0],command,env)

if __name__=='__main__':main()
