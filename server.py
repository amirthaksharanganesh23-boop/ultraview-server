import asyncio, json, random, string, time
import websockets

rooms = {}
ws_to_room = {}

def gen():
    while True:
        c = ''.join(random.choices(string.ascii_uppercase+string.digits, k=6))
        if c not in rooms: return c

async def send(ws, msg):
    try: await ws.send(json.dumps(msg))
    except: pass

async def broadcast(rid, msg, ex=None):
    r = rooms.get(rid, {})
    t = set()
    if r.get('host') and r['host'] != ex: t.add(r['host'])
    for c in r.get('clients', set()):
        if c != ex: t.add(c)
    await asyncio.gather(*[send(w, msg) for w in t], return_exceptions=True)

async def handler(ws):
    try:
        async for raw in ws:
            msg = json.loads(raw)
            t = msg.get('type')
            if t == 'create':
                code = gen()
                rooms[code] = {'host': ws, 'clients': set(), 'created': time.time()}
                ws_to_room[ws] = code
                await send(ws, {'type': 'created', 'room': code})
            elif t == 'join':
                code = msg.get('room','').upper().strip()
                if code not in rooms:
                    await send(ws, {'type': 'error', 'msg': 'Room not found'})
                    continue
                rooms[code]['clients'].add(ws)
                ws_to_room[ws] = code
                await send(ws, {'type': 'joined', 'room': code})
                if rooms[code].get('host'):
                    await send(rooms[code]['host'], {'type': 'viewer_joined', 'viewer_id': id(ws)})
            elif t in ('frame','control'):
                rid = ws_to_room.get(ws)
                if rid:
                    msg['from_id'] = id(ws)
                    await broadcast(rid, msg, ex=ws)
    except: pass
    finally:
        rid = ws_to_room.pop(ws, None)
        if rid and rid in rooms:
            r = rooms[rid]
            if r.get('host') == ws:
                await broadcast(rid, {'type': 'host_left'}, ex=ws)
                r['host'] = None
            r['clients'].discard(ws)
            if not r.get('host') and not r.get('clients'):
                del rooms[rid]

async def main():
    port = int(__import__('os').environ.get('PORT', 8765))
    print(f'Server running on port {port}')
    async with websockets.serve(handler, '0.0.0.0', port):
        await asyncio.Future()

asyncio.run(main())
