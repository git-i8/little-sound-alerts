import asyncio, json, os, uuid, wave
from contextlib import suppress
from pathlib import Path
from aiohttp import web, ClientResponseError, ClientSession
import paho.mqtt.client as mqtt
from bluetooth import watch_playback

DATA = Path("/data")
MEDIA = Path("/media")
MAX_AUDIO_SECONDS = 10 * 60
MAX_UPLOAD_BYTES = 256 * 1024 * 1024
FILE_CHUNK_BYTES = 256 * 1024
state = {"id": uuid.uuid4().hex[:12], "sink": "", "sounds": {}, "removed": []}
client = None
status = "Connecting to MQTT…"
lock = asyncio.Lock()
playback_stopped = asyncio.Event()


def save():
    tmp = DATA / "state.tmp"
    tmp.write_text(json.dumps(state))
    tmp.replace(DATA / "state.json")


def base():
    return "little_sound_alerts/" + state["id"]


def topic(key):
    return f"homeassistant/button/lsa_{state['id']}/{key}/config"


def advertise_button(key, name, icon, command_topic):
    payload = dict(name=name, unique_id="lsa_" + state["id"] + "_" + key,
                   icon=icon, command_topic=command_topic,
                   availability_topic=base()+"/status",
                   device=dict(identifiers=[base()], name="Little Sound Alerts"))
    client.publish(topic(key), json.dumps(payload), qos=1, retain=True)


def switch_topic():
    return f"homeassistant/switch/lsa_{state['id']}/stop_all/config"


def reset_switch():
    if client and client.is_connected():
        client.publish(base()+"/stop_switch/state", "OFF", qos=1, retain=True)


def press_switch():
    stop_all_sounds()
    if client and client.is_connected():
        client.publish(base()+"/stop_switch/state", "ON", qos=1)
        asyncio.get_running_loop().call_later(0.5, reset_switch)


def advertise():
    if not client or not client.is_connected():
        return
    for key in state["removed"]:
        client.publish(topic(key), "", qos=1, retain=True)
    for key, sound in state["sounds"].items():
        advertise_button(key, sound["name"], "mdi:volume-high", base()+"/play/"+key)
    advertise_button("stop_all", "Stop All Sounds", "mdi:stop-circle-outline", base()+"/stop")
    # HA Pass supports switches. Keep the native button and its ID intact.
    switch = dict(name="Stop All Sounds", unique_id="lsa_"+state["id"]+"_stop_switch",
                  icon="mdi:stop-circle-outline", command_topic=base()+"/stop_switch/set",
                  state_topic=base()+"/stop_switch/state", availability_topic=base()+"/status",
                  device=dict(identifiers=[base()], name="Little Sound Alerts"))
    client.publish(switch_topic(), json.dumps(switch), qos=1, retain=True)
    reset_switch()
    client.publish(base()+"/status", "online", retain=True)


def stop_all_sounds():
    global playback_stopped
    # Active and queued sounds keep this event. New requests get a fresh one.
    playback_stopped.set()
    playback_stopped = asyncio.Event()


def handle_press(command_topic):
    if command_topic == base()+"/stop":
        stop_all_sounds()
    else:
        key = command_topic.rsplit("/", 1)[-1]
        asyncio.create_task(trigger(key, playback_stopped))


SERVICE_URL = "http://supervisor/services/mqtt"
MQTT_SETUP_RETRY_SECONDS = 15


async def broker():
    global client, status
    loop = asyncio.get_running_loop()

    def connected(c, userdata, flags, reason, props):
        if not reason.is_failure:
            c.subscribe([(base()+"/play/+", 0), (base()+"/stop", 0),
                         (base()+"/stop_switch/set", 0), ("homeassistant/status", 0)])
            loop.call_soon_threadsafe(advertise)

    def received(c, userdata, msg):
        if msg.topic == "homeassistant/status":
            if msg.payload == b"online":
                loop.call_soon_threadsafe(advertise)
        elif not msg.retain and msg.topic == base()+"/stop_switch/set":
            if msg.payload == b"ON":
                loop.call_soon_threadsafe(press_switch)
            elif msg.payload == b"OFF":
                loop.call_soon_threadsafe(reset_switch)
        elif not msg.retain and msg.payload == b"PRESS":
            loop.call_soon_threadsafe(handle_press, msg.topic)

    while True:
        try:
            async with ClientSession() as session:
                async with session.get(SERVICE_URL,
                        headers={"Authorization": "Bearer "+os.environ["SUPERVISOR_TOKEN"]},
                        timeout=8) as response:
                    response.raise_for_status()
                    info = (await response.json())["data"]
            c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="lsa_"+state["id"])
            c.username_pw_set(info["username"], info["password"])
            if info.get("ssl"):
                c.tls_set()
            c.will_set(base()+"/status", "offline", retain=True)
            c.on_connect, c.on_message = connected, received
            client = c
            c.connect_async(info["host"], int(info["port"]), 30)
            c.loop_start()
            status = "Broker disconnected · check Mosquitto"
            while True:
                await asyncio.sleep(15)
                if not c.is_connected():
                    break
            await asyncio.to_thread(c.loop_stop)
        except Exception as exc:
            if isinstance(exc, ClientResponseError):
                advice = {
                    400: "Check that the Mosquitto broker app is installed and running.",
                    401: "Restart Little Sound Alerts and check the Supervisor logs.",
                    403: "Check the Supervisor logs for MQTT service access errors.",
                }.get(exc.status, "Check the Supervisor logs.")
                message = f"Supervisor MQTT lookup failed (HTTP {exc.status}). {advice}"
            else:
                message = f"MQTT setup failed ({type(exc).__name__}). Check the broker and Supervisor logs."
            if message != status:
                print(message, flush=True)
            status = message
            await asyncio.sleep(MQTT_SETUP_RETRY_SECONDS)


def local(name):
    path = (MEDIA / name).resolve()
    if not path.is_relative_to(MEDIA) or path.suffix.lower() != ".wav" or not path.is_file():
        raise ValueError("Choose an existing WAV in My media")
    return path


def check(path):
    try:
        with wave.open(str(path)) as w:
            frames = w.getnframes()
            rate = w.getframerate()
            channels = w.getnchannels()
            if not 0 < frames <= MAX_AUDIO_SECONDS * rate or channels not in (1, 2):
                raise ValueError("Choose mono or stereo audio up to 10 minutes")
            frame_bytes = channels * w.getsampwidth()
            frames_per_chunk = FILE_CHUNK_BYTES // frame_bytes
            for offset in range(0, frames, frames_per_chunk):
                count = min(frames_per_chunk, frames - offset)
                if len(w.readframes(count)) != count * frame_bytes:
                    raise ValueError("Incomplete WAV")
            return frames / rate
    except (EOFError, wave.Error, ZeroDivisionError):
        raise ValueError("Use an uncompressed PCM WAV")


async def play(sound, stopped):
    sink = state["sink"]
    cmd = ["paplay", "--volume="+str(round(sound["volume"]*65536/100))]
    if sink:
        cmd.append("--device="+sink)
    async with lock:
        if stopped.is_set():
            return
        path = DATA / sound["upload"] if "upload" in sound else local(sound["media"])
        duration = await asyncio.to_thread(check, path)
        if stopped.is_set():
            return
        proc = await asyncio.create_subprocess_exec(*cmd, str(path))
        finished = asyncio.create_task(proc.wait())
        stop_requested = asyncio.create_task(stopped.wait())

        def bluetooth_stop():
            if not stopped.is_set() and proc.returncode is None:
                stop_all_sounds()

        bluetooth = asyncio.create_task(watch_playback(sink, bluetooth_stop))
        try:
            await asyncio.wait((finished, stop_requested), timeout=max(70, duration + 10),
                               return_when=asyncio.FIRST_COMPLETED)
            if stopped.is_set():
                return
            if not finished.done():
                raise ValueError("Playback timed out")
            if finished.result():
                raise ValueError("Playback failed. Check the audio output.")
        finally:
            bluetooth.cancel()
            stop_requested.cancel()
            if proc.returncode is None:
                with suppress(ProcessLookupError):
                    proc.kill()
            await asyncio.gather(finished, stop_requested, bluetooth, return_exceptions=True)


async def trigger(key, stopped):
    try:
        await play(state["sounds"][key], stopped)
    except Exception as exc:
        print("Playback failed:", exc)


async def outputs():
    p = await asyncio.create_subprocess_exec("pactl","list","short","sinks",stdout=-1)
    data, _ = await p.communicate()
    return [line.split()[1] for line in data.decode().splitlines() if len(line.split())>1]


def library():
    return sorted(str(p.relative_to(MEDIA)) for p in MEDIA.rglob("*")
                  if p.suffix.lower()==".wav" and p.is_file() and p.resolve().is_relative_to(MEDIA))


@web.middleware
async def ingress(request, handler):
    if request.remote != "172.30.32.2":
        raise web.HTTPForbidden()
    if request.method == "POST" and request.headers.get("X-LSA") != "1":
        raise web.HTTPForbidden()
    try:
        return await handler(request)
    except (ValueError, KeyError, TypeError, OSError) as exc:
        return web.json_response({"error": str(exc)}, status=400)


async def index(request):
    return web.FileResponse("index.html")


async def snapshot(request):
    online = bool(client and client.is_connected())
    if "status" in request.query:
        return web.json_response(dict(status="MQTT connected" if online else status, online=online))
    return web.json_response(dict(sounds=state["sounds"], sink=state["sink"],
        outputs=await outputs(), files=await asyncio.to_thread(library)))


async def store_upload(request, path):
    size = 0
    try:
        with path.open("wb") as output:
            async for chunk in request.content.iter_chunked(FILE_CHUNK_BYTES):
                size += len(chunk)
                if size > MAX_UPLOAD_BYTES:
                    raise web.HTTPRequestEntityTooLarge(MAX_UPLOAD_BYTES, size)
                output.write(chunk)
        await asyncio.to_thread(check, path)
    except (Exception, asyncio.CancelledError):
        path.unlink(missing_ok=True)
        raise


async def change(request):
    action = request.match_info["action"]
    if action == "stop":
        stop_all_sounds()
        return web.json_response({})
    if action == "output":
        sink = (await request.json())["sink"]
        if sink and sink not in await outputs():
            raise ValueError("Output unavailable")
        state["sink"] = sink
    elif action in ("add", "upload", "edit"):
        upload = action == "upload"
        data = request.query if upload else await request.json()
        key = data["key"] if action == "edit" else uuid.uuid4().hex[:16]
        name, volume = data["name"].strip(), int(data["volume"])
        if not 1 <= len(name) <= 64 or not 0 <= volume <= 100:
            raise ValueError("Enter a name and volume from 0 to 100")
        if upload:
            path = DATA / (key+".wav")
            await store_upload(request, path)
            sound = {"upload":path.name}
        elif action == "add":
            await asyncio.to_thread(check, local(data["media"]))
            sound = {"media":data["media"]}
        else:
            sound = state["sounds"][key]
        if any(s["name"].casefold()==name.casefold() and k!=key for k,s in state["sounds"].items()):
            if upload:
                path.unlink()
            raise ValueError("Choose another name")
        state["sounds"][key] = dict(sound, name=name, volume=volume)
    else:
        key = (await request.json())["key"]
        sound = state["sounds"][key]
        if action == "play":
            await play(sound, playback_stopped)
            return web.json_response({})
        if action != "remove":
            raise web.HTTPNotFound()
        del state["sounds"][key]
        state["removed"].append(key)
        save()
        if "upload" in sound:
            (DATA / sound["upload"]).unlink(missing_ok=True)
    save()
    advertise()
    return web.json_response({})


async def lifecycle(app):
    if (DATA/"state.json").exists():
        state.update(json.loads((DATA/"state.json").read_text()))
    save()
    task = asyncio.create_task(broker())
    yield
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    if client and client.is_connected():
        await asyncio.to_thread(client.publish(base()+"/status","offline",1,True).wait_for_publish, 3)
        client.disconnect()
        client.loop_stop()


def create():
    app = web.Application(middlewares=[ingress], client_max_size=16*1024*1024)
    app.cleanup_ctx.append(lifecycle)
    app.add_routes([web.get("/",index), web.get("/api",snapshot), web.post("/{action}",change)])
    return app


if __name__ == "__main__":
    web.run_app(create(), port=8099, access_log=None)
