"""Run with python test_rooms.py [wss://.../v1]. Default uses an ephemeral loopback server."""
import asyncio
import sys
from contextlib import AsyncExitStack

from websockets.asyncio.client import connect
from websockets.asyncio.server import serve
from server import handle, health, rooms


async def test():
    async with AsyncExitStack() as stack:
        if len(sys.argv) > 1:
            url = sys.argv[1]
        else:
            server = await stack.enter_async_context(serve(handle, '127.0.0.1', 0, process_request=health))
            url = f'ws://127.0.0.1:{server.sockets[0].getsockname()[1]}/v1'

        async def open_peer(command):
            peer = await stack.enter_async_context(connect(url, open_timeout=75))
            await peer.send(command)
            return peer, await peer.recv()

        async def expect(command, response):
            socket, reply = await open_peer(command)
            await socket.close()
            assert reply == response, reply

        await expect('JOIN coop 000000', 'MISSING')
        for mode, limit in [('duel', 2), ('coop', 4)]:
            host, hello = await open_peer(f'HOST {mode}')
            ok, code, owner = hello.split()
            assert ok == 'OK' and len(code) == 6 and owner == '1'
            join = f'JOIN {mode} {code}'
            other = 'coop' if mode == 'duel' else 'duel'
            await expect(f'JOIN {other} {code}', 'MODE')
            clients = []
            for i in range(2, limit + 1):
                guest, reply = await open_peer(join)
                assert reply == f'OK {code} {i}'
                assert await host.recv() == f'ADD {i}'
                clients.append(guest)
            await expect(join, 'FULL')
            await guest.send((1).to_bytes(4, 'big') + b'input')
            assert await host.recv() == limit.to_bytes(4, 'big') + b'input'
            await host.send(bytes(4) + b'state')
            for client in clients:
                assert await client.recv() == (1).to_bytes(4, 'big') + b'state'
            await host.send('LOCK')
            await guest.send('LEAVE')
            await guest.close()
            assert await host.recv() == f'DEL {limit}'
            await expect(join, 'STARTED')
            await host.send('LEAVE')
            await host.close()
            for client in clients:
                await client.wait_closed()
            # A public proxy may finish the local close handshake before
            # forwarding it upstream. A locked room must never admit a guest.
            for delay in (0, 0.5, 1, 2, 3):
                await asyncio.sleep(delay)
                probe, reply = await open_peer(join)
                await probe.close()
                if reply == 'MISSING':
                    break
                assert reply == 'STARTED', reply
            assert reply == 'MISSING', reply
            print('PASS', mode, 'mode, capacity, packets, lock, cleanup')
        assert not rooms


if __name__ == '__main__':
    asyncio.run(asyncio.wait_for(test(), 140))
