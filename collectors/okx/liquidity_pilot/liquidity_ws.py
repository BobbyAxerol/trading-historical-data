"""Small bounded RFC6455 public-text transport; no login/order operations.

TLS certificate/hostname verification, server accept validation, client masks,
control frames, fragmentation, UTF-8 and message/frame bounds are mandatory.
Transport gaps are observations, never magically repaired by a new snapshot.
"""
import base64
import hashlib
import os
import socket
import ssl
import struct
import time

from liquidity import Stop


class Idle(Exception):
    pass


class PublicWS:
    def __init__(self, charge, *, cap=1048576, sock=None):
        self.charge, self.cap = charge, cap
        self.sock, self.fragments, self.fragment_size = sock, [], 0

    def connect(self):
        key = base64.b64encode(os.urandom(16)).decode()
        raw_socket = socket.create_connection(('ws.okx.com', 443), timeout=10)
        try:
            self.sock = ssl.create_default_context().wrap_socket(raw_socket, server_hostname='ws.okx.com')
        except BaseException:
            raw_socket.close()
            raise
        self.sock.settimeout(10)
        request = ('GET /ws/v5/business HTTP/1.1\r\nHost: ws.okx.com\r\nUpgrade: websocket\r\n'
                   'Connection: Upgrade\r\nSec-WebSocket-Key: ' + key + '\r\n'
                   'Sec-WebSocket-Version: 13\r\nUser-Agent: primus-hmd-eth-liquidity-v1\r\n\r\n').encode()
        self.sock.sendall(request)
        header = bytearray()
        while not header.endswith(b'\r\n\r\n'):
            if len(header) >= 16384:
                raise Stop('WS handshake header too large')
            byte = self.sock.recv(1)
            if not byte:
                raise ConnectionError('WS handshake EOF')
            header.extend(byte)
        self.charge(len(header))
        lines = header.decode('ascii').split('\r\n')
        if lines[0].split(' ')[:2] != ['HTTP/1.1','101']:
            raise ConnectionError('public WS upgrade refused: ' + lines[0][:100])
        headers = {}
        for line in lines[1:]:
            if line:
                k, v = line.split(':', 1)
                if k.lower() in headers:
                    raise Stop('duplicate WS upgrade header')
                headers[k.lower()] = v.strip()
        expected = base64.b64encode(hashlib.sha1((key+'258EAFA5-E914-47DA-95CA-C5AB0DC85B11').encode()).digest()).decode()
        if (headers.get('sec-websocket-accept') != expected or headers.get('upgrade','').lower() != 'websocket'
                or 'upgrade' not in headers.get('connection','').lower().split(', ')
                or headers.get('sec-websocket-extensions')):
            raise Stop('invalid/unsupported WS handshake')
        self.sock.settimeout(2)

    def close(self):
        if self.sock:
            self.sock.close()
            self.sock = None

    def send(self, body, opcode=1):
        if isinstance(body, str):
            body = body.encode()
        if len(body)>self.cap or opcode in {8,9,10} and len(body)>125:
            raise Stop('outgoing WS frame bound')
        mask = os.urandom(4)
        head = bytes([128|opcode])
        if len(body) < 126:
            head += bytes([128|len(body)])
        elif len(body) < 65536:
            head += bytes([128|126]) + struct.pack('!H',len(body))
        else:
            head += bytes([128|127]) + struct.pack('!Q',len(body))
        payload = bytes(v ^ mask[i%4] for i,v in enumerate(body))
        self.sock.sendall(head+mask+payload)

    def exact(self, count, *, first=False):
        buf = bytearray()
        deadline = time.monotonic()+10
        while len(buf)<count:
            if time.monotonic()>deadline:
                raise ConnectionError('bounded WS frame read timeout')
            try:
                part = self.sock.recv(count-len(buf))
            except socket.timeout:
                if first and not buf:
                    raise Idle from None
                continue
            if not part:
                raise ConnectionError('WS connection EOF')
            buf.extend(part)
        return bytes(buf)

    def receive(self):
        while True:
            first, second = self.exact(2, first=True)
            final, opcode = bool(first & 128), first & 15
            if first & 112 or second & 128:
                raise Stop('unsupported server compression/masking')
            size = second & 127
            header_bytes = 2
            if size == 126:
                size = struct.unpack('!H',self.exact(2))[0]
                header_bytes += 2
            elif size == 127:
                size = struct.unpack('!Q',self.exact(8))[0]
                header_bytes += 8
            if size > self.cap or opcode >= 8 and (not final or size > 125):
                raise Stop('WS frame/control byte bound')
            self.charge(header_bytes+size)  # reserve before reading payload
            body = self.exact(size)
            if opcode == 8:
                raise ConnectionError('provider WS close')
            if opcode == 9:
                self.send(body, 10)
                continue
            if opcode == 10:
                return None
            if opcode == 1:
                if self.fragments:
                    raise Stop('nested WS fragmented message')
                if final:
                    return body.decode('utf-8')
                self.fragments = [body]
                self.fragment_size = len(body)
            elif opcode == 0:
                if not self.fragments:
                    raise Stop('WS continuation without start')
                self.fragment_size += len(body)
                if self.fragment_size > self.cap:
                    raise Stop('WS reassembled message byte bound')
                self.fragments.append(body)
                if final:
                    full = b''.join(self.fragments)
                    self.fragments, self.fragment_size = [], 0
                    return full.decode('utf-8')
            else:
                raise Stop('unsupported WS opcode')
