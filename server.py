from aiohttp import web
from pathlib import Path
import json,time,re,os
rooms={}
async def home(r): return web.FileResponse(Path(__file__).with_name('bubble.html'))
async def socket(r):
    ws=web.WebSocketResponse(heartbeat=15,max_msg_size=65536); await ws.prepare(r)
    room=role=None
    async def send(peer,d):
        if peer and not peer.closed:
            try: await peer.send_json(d)
            except ConnectionError: pass
    try:
        async for msg in ws:
            if msg.type!=web.WSMsgType.TEXT: continue
            try: d=json.loads(msg.data)
            except ValueError: continue
            if not isinstance(d,dict): continue
            t=d.get('type')
            if role is None and t in ('host','join'):
                code=str(d.get('room','')); token=str(d.get('token',''))
                if not re.fullmatch(r'[A-Z0-9]{8,32}',code) or len(token)<16: continue
                for k,v in list(rooms.items()):
                    if time.monotonic()-v['seen']>3600 and not any(not p.closed for p in v['peers'].values()): rooms.pop(k)
                if t=='host' and code not in rooms: rooms[code]={'tokens':{},'peers':{},'state':None,'seen':time.monotonic()}
                a=rooms.get(code)
                if not a or (t in a['tokens'] and a['tokens'][t]!=token):
                    await send(ws,{'type':'error','message':'방이 없거나 이미 참가자가 있습니다.'}); continue
                room=code;role=t;a['tokens'][t]=token;old=a['peers'].get(t);a['peers'][t]=ws
                if old and old is not ws: await old.close()
                if a['state']: await send(ws,a['state'])
                ready=all(k in a['peers'] and not a['peers'][k].closed for k in ('host','join'))
                for p in a['peers'].values(): await send(p,{'type':'ready' if ready else 'waiting'})
            elif room in rooms:
                a=rooms[room];a['seen']=time.monotonic()
                if a['peers'].get(role) is not ws: continue
                if role=='host' and t=='state': a['state']=d;await send(a['peers'].get('join'),d)
                elif role=='join' and t=='keys': await send(a['peers'].get('host'),d)
    finally:
        if room in rooms and rooms[room]['peers'].get(role) is ws:
            a=rooms[room];a['peers'].pop(role);a['seen']=time.monotonic()
            for p in a['peers'].values(): await send(p,{'type':'waiting'})
    return ws
app=web.Application();app.router.add_get('/',home);app.router.add_get('/ws',socket)
if __name__=='__main__': web.run_app(app,host='0.0.0.0',port=int(os.environ.get('PORT',8080)))
