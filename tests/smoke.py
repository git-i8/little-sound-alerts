import asyncio, tempfile, wave, os, json
from pathlib import Path
from amqtt.broker import Broker
from aiohttp import web
import app
async def run():
 tmp=tempfile.TemporaryDirectory()
 app.DATA=Path(tmp.name).resolve()
 app.MEDIA=app.DATA/'media'
 app.MEDIA.mkdir()
 wav=app.MEDIA/'Chime.wav'
 with wave.open(str(wav),'wb') as w:
  w.setparams((1,2,44100,0,'NONE',''))
  w.writeframes(bytes(8820))
 broker=Broker({'listeners':{'default':{'type':'tcp','bind':'127.0.0.1:18883'}}})
 await broker.start()
 os.environ['SUPERVISOR_TOKEN']='test'
 async def mqttinfo(r):
  return web.json_response({'data':dict(username='a',password='b',host='127.0.0.1',port=18883)})
 app.SERVICE_URL="http://127.0.0.1:18099/info"
 a=app.create()
 a.cleanup_ctx.clear()
 a.middlewares.clear()
 a.router.add_get('/info',mqttinfo)
 logs=[]
 async def play(s): logs.append(s['name'])
 app.play=play
 runner=web.AppRunner(a)
 await runner.setup()
 await web.TCPSite(runner,'127.0.0.1',18099).start()
 ctx=app.lifecycle(a); await anext(ctx)
 async with app.ClientSession('http://127.0.0.1:18099/') as session:
  await asyncio.sleep(.4)
  async def post(url,**body):
   r=await session.post(url,json=body)
   assert r.status==200,await r.text()
  await post('add',name='Chime',media='Chime.wav',volume=20)
  await asyncio.sleep(.2)
  k=next(iter(app.state['sounds']))
  assert app.topic(k) in broker.retained_messages
  payload=json.loads(broker.retained_messages[app.topic(k)].data)
  app.client.publish(payload['command_topic'],'PRESS')
  await asyncio.sleep(.3)
  assert logs==['Chime'],logs
  await post('edit',key=k,name='New name',volume=10)
  assert k in app.state['sounds']
  await post('remove',key=k)
  await asyncio.sleep(.2)
  assert wav.exists() and app.topic(k) not in broker.retained_messages
  r=await session.post('upload?name=Test&volume=50',data=wav.read_bytes())
  assert r.status==200 and list(app.DATA.glob('*.wav'))
  await post('remove',key=next(iter(app.state['sounds'])))
  assert not list(app.DATA.glob('*.wav'))
  print('PASS')
 await anext(ctx,None)
 await runner.cleanup()
 await broker.shutdown()
asyncio.run(run())
