"""Skyhunter v1. One process, one host per room. Only the host runs the game."""
import asyncio
import os
import secrets
import time
from collections import deque

from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed

ALPHABET = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789'
rooms = {}
attempts = {}


def health(socket, request):
    if request.path == '/health':
        return socket.respond(200, 'Skyhunter relay v1\n')
    if request.path != '/v1' or request.headers.get('Origin'):
        return socket.respond(404, 'Not found\n')


def admitted(socket):
    now = time.monotonic()
    ip = socket.remote_address[0]
    if os.getenv('RENDER'):
        ip = socket.request.headers.get('x-forwarded-for', ip).split(',')[-1].strip()
    for key in list(attempts):
        if attempts[key][-1] < now - 60:
            del attempts[key]
    if ip not in attempts and len(attempts) >= 4096:
        return False
    hits = attempts.setdefault(ip, deque())
    while hits and hits[0] < now - 60:
        hits.popleft()
    if len(hits) >= 30:
        return False
    hits.append(now)
    return True


async def send(socket, data):
    try:
        await asyncio.wait_for(socket.send(data), 3)
    except (TimeoutError, ConnectionClosed):
        await socket.close()


class Room:
    def __init__(self, mode):
        self.mode = mode
        self.limit = 2 if mode == 'duel' else 4
        self.members = {}
        self.next_id = 1
        self.locked = False
        self.expires = asyncio.get_running_loop().time() + 7200

    async def forward(self, sender, packet):
        if sender == 1 and isinstance(packet, str):
            if packet == 'LOCK':
                self.locked = True
            elif packet.startswith('KICK ') and packet[5:].isdigit() and len(packet) < 15:
                target = int(packet[5:])
                if target != 1 and target in self.members:
                    await self.members[target].close()
            return
        if not isinstance(packet, bytes) or len(packet) < 5:
            await self.members[sender].close(1008, 'Invalid packet')
            return
        # Clients choose a destination, never a source. Guests can only reach peer 1.
        target = int.from_bytes(packet[:4], 'big', signed=True)
        data = sender.to_bytes(4, 'big') + packet[4:]
        if sender != 1:
            if target in (0, 1) and 1 in self.members:
                await send(self.members[1], data)
            return
        for peer, socket in list(self.members.items()):
            if peer != 1 and (target == peer or (target <= 0 and peer != -target)):
                await send(socket, data)


async def reject(socket, reason):
    # Godot can discard unread packets on a close frame. Give the client time
    # to read the reason and close the connection itself.
    try:
        await socket.send(reason)
        await asyncio.wait_for(socket.wait_closed(), 3)
    except (TimeoutError, ConnectionClosed):
        pass


async def handle(socket):
    if not admitted(socket):
        return await reject(socket, 'BUSY')
    try:
        hello = await asyncio.wait_for(socket.recv(), 10)
    except (TimeoutError, ConnectionClosed):
        return
    fields = hello.split(' ') if isinstance(hello, str) else []
    if len(fields) not in (2, 3) or fields[1] not in ('duel', 'coop'):
        return await reject(socket, 'INVALID')
    action, mode = fields[:2]
    if action == 'HOST' and len(fields) == 2:
        if len(rooms) >= 128:
            return await reject(socket, 'BUSY')
        code = ''.join(secrets.choice(ALPHABET) for _ in range(6))
        while code in rooms:
            code = ''.join(secrets.choice(ALPHABET) for _ in range(6))
        room = rooms[code] = Room(mode)
    elif action == 'JOIN' and len(fields) == 3:
        code = fields[2]
        room = rooms.get(code)
        if not room:
            return await reject(socket, 'MISSING')
        if room.mode != mode:
            return await reject(socket, 'MODE')
        if room.locked:
            return await reject(socket, 'STARTED')
        if len(room.members) >= room.limit:
            return await reject(socket, 'FULL')
    else:
        return await reject(socket, 'INVALID')

    peer = room.next_id
    room.next_id += 1
    room.members[peer] = socket
    try:
        await socket.send(f'OK {code} {peer}')
        if peer != 1:
            if 1 not in room.members:
                return
            await send(room.members[1], f'ADD {peer}')
        async with asyncio.timeout_at(room.expires):
            window = time.monotonic()
            count = size = 0
            while True:
                packet = await asyncio.wait_for(socket.recv(), 9)
                if packet == 'LEAVE':
                    break
                if time.monotonic() - window >= 1:
                    window = time.monotonic()
                    count = size = 0
                count += 1
                size += len(packet)
                if count > 300 or size > 1048576:
                    return
                if packet == 'PING':
                    await send(socket, 'PONG')
                    continue
                await room.forward(peer, packet)
    except (TimeoutError, ConnectionClosed):
        pass
    finally:
        room.members.pop(peer, None)
        if peer == 1:
            rooms.pop(code, None)
            guests = list(room.members.values())
            await asyncio.gather(*(send(guest, 'END') for guest in guests))
            await asyncio.gather(*(guest.close(1001, 'Host left') for guest in guests))
        elif 1 in room.members:
            await send(room.members[1], f'DEL {peer}')


async def main():
    async with serve(handle, '0.0.0.0', int(os.getenv('PORT', '8080')),
                     process_request=health, compression=None, max_size=65536,
                     max_queue=32, close_timeout=2) as server:
        await server.serve_forever()


if __name__ == '__main__':
    asyncio.run(main())
