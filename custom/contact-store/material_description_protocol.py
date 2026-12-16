"""Separate bounded IPC for one description evidence page; never auto-retries."""
import json
import socket
from material_description_contract import ContractError

SOCKET='/run/hermes_ext-descriptions/broker.sock'
MAX_FRAME=8*1024*1024
TIMEOUT=180  # isolated reader <=90 s plus verified original read/DB work


def receive(stream):
    raw=stream.readline(MAX_FRAME+1)
    if len(raw)>MAX_FRAME or not raw.endswith(b'\n'):
        raise ContractError('invalid_frame')
    value=json.loads(raw)
    if not isinstance(value,dict):
        raise ContractError('invalid_frame')
    return value


def send(stream,value):
    raw=json.dumps(value,ensure_ascii=False,separators=(',',':')).encode()+b'\n'
    if len(raw)>MAX_FRAME:
        raise ContractError('frame_too_large')
    stream.write(raw);stream.flush()


def call(request,socket_path=SOCKET):
    with socket.socket(socket.AF_UNIX,socket.SOCK_STREAM) as sock:
        sock.settimeout(TIMEOUT);sock.connect(socket_path)
        with sock.makefile('rwb') as stream:
            send(stream,request);result=receive(stream)
    if result.get('status')=='error':
        raise ContractError(result.get('error_type','broker_error'))
    return result
