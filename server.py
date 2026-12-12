"""One process per deployment. Room state is ephemeral."""
import asyncio, json, math, os, secrets, time
from pathlib import Path
from aiohttp import web, WSMsgType
from urllib.parse import urlparse

ROOT = Path(__file__).parent
rooms = {}
players = set()
now = lambda: int(time.time()*1000)
alphabet = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"

def deliver(p, **message):
    try:
        p['out'].put_nowait(message)
    except asyncio.QueueFull:
        asyncio.create_task(p['ws'].close())

async def sender(p):
    while True:
        await p['ws'].send_json(await p['out'].get())

def broadcast(r, **payload):
    for p in r['roster']:
        if p['live']:
            deliver(p, **payload)

def update(r):
    broadcast(r, kind="room", code=r['code'], phase=r['phase'], cfg=r['cfg'],
              host=r['host'], people=[{k:p[k] for k in ('name','slot','ready','live','time')} for p in r['roster']])

def advance(r):
    live=[p for p in r['roster'] if p['live']]
    if not live:
        rooms.pop(r['code'], None)
        return
    r['host']=live[0]['slot']
    if r['phase']=='loading' and all(p['loaded'] for p in live):
        r.update(phase='race', start=now()+4000)
        broadcast(r,kind='go',start=r['start'],server=now())
    if r['phase']=='race' and all(p['time'] is not None for p in live):
        r['phase']='done'
    update(r)

def handle(p,m):
    r=p.get('room')
    action=m.get('kind')
    if action=='ping':
        deliver(p,kind='pong',sent=m.get('sent'),server=now())
        return
    if not r:
        if action not in ('create','join'):return
        if action=='create':
            c=m.get('cfg')
            if not isinstance(c,list) or len(c)!=4 or not all(type(v)==int and a<=v<=b for v,a,b in zip(c,[0,0,0,1],[9,3,2,32])):
                return deliver(p,kind='error',msg='Neplatné nastavení závodu.')
            code=''.join(secrets.choice(alphabet) for _ in range(6))
            if code in rooms or len(rooms)>=128:return deliver(p,kind='error',msg='Zkus to znovu později.')
            r=rooms[code]=dict(code=code,phase='lobby',cfg=c,roster=[],host=0)
        else:
            r=rooms.get(str(m.get('code','')).strip().upper())
            if not r or r['phase']!='lobby' or len(r['roster'])>=8:
                return deliver(p,kind='error',msg='Místnost neexistuje, je plná nebo už závodí.')
        slot=next(i for i in range(8) if all(q['slot']!=i for q in r['roster']))
        name=''.join(x for x in str(m.get('name','')) if x.isalnum() or x in ' -_').strip()[:16]
        p.update(room=r,slot=slot,name=name or f'Jezdec {slot+1}',live=True,ready=False,loaded=False,time=None)
        r['roster'].append(p)
        deliver(p,kind='slot',slot=slot)
        update(r)
        return
    if r['phase']=='lobby':
        if action=='ready':
            p['ready']=not p['ready']
            update(r)
        if action=='launch' and p['slot']==r['host'] and len(r['roster'])>=2 and all(q['ready'] for q in r['roster']):
            r.update(phase='loading',deadline=now()+90000)
            update(r)
    elif action=='loaded' and r['phase']=='loading':
        p['loaded']=True
        advance(r)
    elif r['phase']=='race' and now()>=r['start'] and p['time'] is None:
        if action=='state':
            v=m.get('v')
            if not isinstance(v,list) or len(v)!=5 or not all(type(x) in (float,int) and math.isfinite(x) and abs(x)<1000000 for x in v):return
            if abs(v[0])>5000 or abs(v[1])>5000 or abs(v[3])>150:return
            if now()-p.get('tick',0)<30:return
            p['tick']=now()
            for q in r['roster']:
                if q is not p and q['live']:deliver(q,kind='state',slot=p['slot'],v=v)
        elif action=='finish':
            p['time']=(now()-r['start'])/1000
            advance(r)
    elif r['phase']=='done' and action=='again' and p['slot']==r['host']:
        r['roster']=[q for q in r['roster'] if q['live']]
        for q in r['roster']:q.update(ready=False,loaded=False,time=None)
        r['phase']='lobby'
        update(r)

async def socket(request):
    if len(players)>=512:raise web.HTTPServiceUnavailable()
    origin=request.headers.get('Origin','')
    if urlparse(origin).netloc!=request.host and origin!=os.getenv('GAME_ORIGIN','https://rudolf88-apexracing.hf.space'):raise web.HTTPForbidden()
    ws=web.WebSocketResponse(heartbeat=15,max_msg_size=1024,compress=False)
    await ws.prepare(request)
    players.add(ws)
    p=dict(ws=ws,out=asyncio.Queue(128))
    task=asyncio.create_task(sender(p))
    window=now();count=0
    try:
        async for message in ws:
            if message.type!=WSMsgType.TEXT:break
            if now()-window>=1000:window=now();count=0
            count+=1
            if count>80:break
            try:
                m=json.loads(message.data)
                if isinstance(m,dict):handle(p,m)
            except (ValueError,TypeError,OverflowError,RecursionError):break
    finally:
        task.cancel()
        players.discard(ws)
        r=p.get('room')
        if r:
            p['live']=False
            if r['phase']=='lobby':r['roster'].remove(p)
            advance(r)
        await ws.close()
    return ws

async def sweep(app):
    async def loop():
        while True:
            await asyncio.sleep(5)
            for r in list(rooms.values()):
                if r['phase']=='loading' and now()>r['deadline']:
                    for p in r['roster']:
                        if p['live'] and not p['loaded']:asyncio.create_task(p['ws'].close())
    task=asyncio.create_task(loop())
    yield
    task.cancel()
    await asyncio.gather(*(w.close() for w in list(players)))

async def index(req):return web.Response(text='APEX Racing online • OK')
async def health(req):return web.Response(text='ok')
app=web.Application()
app.cleanup_ctx.append(sweep)
app.router.add_get('/',index)
app.router.add_get('/index.html',index)
app.router.add_get('/ws',socket)
app.router.add_get('/health',health)
if __name__=='__main__':web.run_app(app,host='0.0.0.0',port=int(os.getenv('PORT','3100')))
