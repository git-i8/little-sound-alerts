import asyncio, tempfile, wave, os, json
from pathlib import Path
from unittest.mock import patch
from amqtt.broker import Broker
from aiohttp import web
from dbus_fast import Message, MessageType, Variant
import app
import bluetooth


class PlaybackStub:
 def __init__(self):
  self.returncode=None
  self.stopped=asyncio.Event()

 async def wait(self):
  await self.stopped.wait()
  return self.returncode

 def kill(self):
  self.returncode=-9
  self.stopped.set()


class BlueZStub:
 owner = ':1.5'
 device = '/org/bluez/hci0/dev_00_11_22_33_44_55'
 transport = device + '/fd0'
 other_device = '/org/bluez/hci0/dev_00_11_22_33_44_66'
 sink = 'bluez_output.00_11_22_33_44_55.1'
 unique_name = ':1.6'

 def __init__(self):
  self.watching = asyncio.Event()
  self.disconnected = asyncio.Event()

 async def connect(self):
  return self

 async def call(self, message):
  if message.member == 'AddMatch':
   assert message.destination == bluetooth.DBUS and "sender='org.bluez'" in message.body[0]
   return Message(message_type=MessageType.METHOD_RETURN, reply_serial=1)
  assert message.member == 'GetManagedObjects' and message.destination == bluetooth.BLUEZ
  objects = {
   self.device: {bluetooth.DEVICE: {'Address': Variant('s', '00:11:22:33:44:55')}},
   self.transport: self.transport_interfaces(self.device),
   self.other_device: {bluetooth.DEVICE: {'Address': Variant('s', '00:11:22:33:44:66')}},
   self.other_device + '/fd0': self.transport_interfaces(self.other_device),
  }
  return Message(message_type=MessageType.METHOD_RETURN, reply_serial=1,
                 sender=self.owner, signature='a{oa{sa{sv}}}', body=[objects])

 def transport_interfaces(self, device):
  return {bluetooth.TRANSPORT: {
   'Device': Variant('o', device),
   'UUID': bluetooth.A2DP_SOURCE,
   'Volume': Variant('q', 20),
  }}

 def add_message_handler(self, handler):
  self.handler = handler
  self.watching.set()

 def volume(self, level, path=None, sender=None):
  self.handler(Message(message_type=MessageType.SIGNAL, path=path or self.transport,
                       interface=bluetooth.PROPERTIES, member='PropertiesChanged',
                       signature='sa{sv}as', sender=sender or self.owner,
                       body=[bluetooth.TRANSPORT, {'Volume': Variant('q', level)}, []]))

 def disconnect(self):
  self.disconnected.set()

 async def wait_for_disconnect(self):
  await self.disconnected.wait()


async def run():
 tmp=tempfile.TemporaryDirectory()
 app.DATA=Path(tmp.name).resolve()
 app.MEDIA=app.DATA/'media'
 app.MEDIA.mkdir()
 wav=app.MEDIA/'Chime.wav'
 with wave.open(str(wav),'wb') as w:
  w.setparams((1,2,16000,0,'NONE',''))
  for _ in range(600):
   w.writeframesraw(bytes(32000))
 assert app.check(wav)==600 and wav.stat().st_size>16*1024*1024
 broker=Broker({'listeners':{'default':{'type':'tcp','bind':'127.0.0.1:18883'}}})
 await broker.start()
 os.environ['SUPERVISOR_TOKEN']='test'
 broker_available=False
 async def mqttinfo(r):
  if not broker_available:
   return web.json_response({'result':'error','message':'Service not enabled'},status=400)
  return web.json_response({'data':dict(username='a',password='b',host='127.0.0.1',port=18883)})
 app.SERVICE_URL="http://127.0.0.1:18099/info"
 app.MQTT_SETUP_RETRY_SECONDS=.1
 a=app.create()
 a.cleanup_ctx.clear()
 a.middlewares.clear()
 a.router.add_get('/info',mqttinfo)
 runner=web.AppRunner(a)
 await runner.setup()
 await web.TCPSite(runner,'127.0.0.1',18099).start()
 ctx=app.lifecycle(a); await anext(ctx)
 async with app.ClientSession('http://127.0.0.1:18099/') as session:
  async def post(url,**body):
   async with session.post(url,json=body) as response:
    assert response.status==200,await response.text()

  started=asyncio.Queue()
  async def start_player(*cmd):
   proc=PlaybackStub()
   started.put_nowait((cmd,proc))
   return proc

  async def wait_for_status(expected):
   async with asyncio.timeout(3):
    while True:
     async with session.get('api?status') as response:
      status=await response.json()
     if expected in status['status']:
      return status
     await asyncio.sleep(.05)

  offline=await wait_for_status('HTTP 400')
  assert not offline['online'] and 'Mosquitto' in offline['status']
  await post('add',name='Offline preview',media='Chime.wav',volume=20)
  k=next(iter(app.state['sounds']))
  with patch.object(app.asyncio,'create_subprocess_exec',start_player):
   preview=asyncio.create_task(post('play',key=k))
   _,current=await asyncio.wait_for(started.get(),3)
   await post('stop')
   await asyncio.wait_for(preview,3)
   assert current.stopped.is_set()

   # Test the Bluetooth stop path while MQTT is offline and a preview is running.
   bluez=BlueZStub()
   with (patch.object(bluetooth, 'default_sink', return_value=bluez.sink),
         patch.object(bluetooth, 'MessageBus', return_value=bluez)):
    preview=asyncio.create_task(post('play',key=k))
    _,current=await asyncio.wait_for(started.get(),3)
    await asyncio.wait_for(bluez.watching.wait(),3)
    stopped=app.playback_stopped
    queued=asyncio.create_task(app.trigger(k, stopped))
    await asyncio.sleep(0)
    for command in ('Play', 'Pause', 'PlayPause'):
     bluez.handler(Message(path='/org/mpris/MediaPlayer2', interface='org.mpris.MediaPlayer2.Player',
                           member=command, sender=bluez.owner, serial=1))
    bluez.volume(25, sender=':1.7')
    bluez.volume(25, path=bluez.other_device + '/fd0')
    bluez.volume(20)
    bluez.volume(15)
    assert not stopped.is_set()
    bluez.handler(Message(message_type=MessageType.SIGNAL, path='/',
                          interface=bluetooth.OBJECT_MANAGER, member='InterfacesRemoved',
                          sender=bluez.owner, signature='oas',
                          body=[bluez.transport, [bluetooth.TRANSPORT]]))
    bluez.volume(25)
    assert not stopped.is_set()
    replacement=bluez.device + '/fd1'
    bluez.handler(Message(message_type=MessageType.SIGNAL, path='/',
                          interface=bluetooth.OBJECT_MANAGER, member='InterfacesAdded',
                          sender=bluez.owner, signature='oa{sa{sv}}',
                          body=[replacement, bluez.transport_interfaces(bluez.device)]))
    bluez.volume(21, path=replacement)
    await asyncio.wait_for(asyncio.gather(preview,queued),3)
    assert current.stopped.is_set() and started.empty() and bluez.disconnected.is_set()
  await post('remove',key=k)

  broker_available=True
  online=await wait_for_status('MQTT connected')
  assert online['online']
  async with asyncio.timeout(3):
   while app.topic('stop_all') not in broker.retained_messages:
    await asyncio.sleep(.05)
  stop=json.loads(broker.retained_messages[app.topic('stop_all')].data)
  assert stop['name']=='Stop All Sounds'
  switch=json.loads(broker.retained_messages[app.switch_topic()].data)
  assert switch['device']==stop['device'] and switch['unique_id']!=stop['unique_id']
  assert broker.retained_messages[switch['state_topic']].data==b'OFF'
  await post('add',name='Chime',media='Chime.wav',volume=20)
  await asyncio.sleep(.2)
  k=next(iter(app.state['sounds']))
  assert app.topic(k) in broker.retained_messages
  payload=json.loads(broker.retained_messages[app.topic(k)].data)
  assert payload['device']==stop['device'] and payload['unique_id']!=stop['unique_id']

  with patch.object(app.asyncio,'create_subprocess_exec',start_player):
   app.client.publish(payload['command_topic'],'PRESS')
   cmd,current=await asyncio.wait_for(started.get(),3)
   assert Path(cmd[-1])==wav
   app.client.publish(payload['command_topic'],'PRESS')
   app.client.publish(stop['command_topic'],'PRESS')
   await asyncio.wait_for(current.stopped.wait(),3)

   with patch.object(app.client,'publish',wraps=app.client.publish) as publish:
    app.client.publish(payload['command_topic'],'PRESS')
    _,current=await asyncio.wait_for(started.get(),3)
    app.client.publish(payload['command_topic'],'PRESS')
    app.client.publish(switch['command_topic'],'ON')
    await asyncio.wait_for(current.stopped.wait(),3)
    await asyncio.sleep(.7)
    assert started.empty()
    assert [c.args[1] for c in publish.call_args_list
            if c.args[0]==switch['state_topic']]==['ON','OFF']

   await post('edit',key=k,name='New name',volume=10)
   preview=asyncio.create_task(post('play',key=k))
   cmd,current=await asyncio.wait_for(started.get(),3)
   assert '--volume=6554' in cmd
   app.client.publish(stop['command_topic'],'PRESS')
   await asyncio.wait_for(preview,3)
   assert current.stopped.is_set() and started.empty()

  assert k in app.state['sounds']
  await post('remove',key=k)
  await asyncio.sleep(.2)
  assert wav.exists() and app.topic(k) not in broker.retained_messages
  with wav.open('rb') as audio:
   r=await session.post('upload?name=Test&volume=50',data=audio,chunked=True)
  assert r.status==200 and next(app.DATA.glob('*.wav')).stat().st_size==wav.stat().st_size
  await post('remove',key=next(iter(app.state['sounds'])))
  assert not list(app.DATA.glob('*.wav'))
  print('PASS')
 await anext(ctx,None)
 await runner.cleanup()
 await broker.shutdown()
with patch.object(bluetooth, 'default_sink', return_value='alsa_output.usb'):
 asyncio.run(run())
