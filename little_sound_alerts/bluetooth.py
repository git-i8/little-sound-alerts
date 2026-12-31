"""Handle AVRCP media commands during a Little Sound Alerts playback."""
import asyncio
import logging
import os
import re
from contextlib import suppress

from dbus_fast import BusType, Message, MessageType, Variant
from dbus_fast.aio import MessageBus
from dbus_fast.errors import AuthError, DBusError, InvalidAddressError

LOG = logging.getLogger(__name__)
BLUEZ = "org.bluez"
MEDIA = "org.bluez.Media1"
DEVICE = "org.bluez.Device1"
PLAYER = "org.mpris.MediaPlayer2.Player"
PLAYER_PATH = "/org/mpris/MediaPlayer2"
BLUETOOTH_SINK = re.compile(r"bluez_(?:sink|output)\.((?:[0-9A-F]{2}_){5}[0-9A-F]{2})(?:\.|$)", re.I)


async def default_sink():
    if sink := os.environ.get("PULSE_SINK"):
        return sink
    proc = await asyncio.create_subprocess_exec(
        "pactl", "get-default-sink", stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL,
    )
    try:
        output, _ = await asyncio.wait_for(proc.communicate(), 2)
        return output.decode(errors="replace").strip() if proc.returncode == 0 else ""
    finally:
        if proc.returncode is None:
            with suppress(ProcessLookupError):
                proc.kill()
            await proc.communicate()


def connected_adapter(objects, address):
    for interfaces in objects.values():
        device = interfaces.get(DEVICE, {})
        if (device.get("Address") == Variant("s", address)
                and device.get("Connected") == Variant("b", True)):
            adapter = device["Adapter"].value
            if MEDIA in objects.get(adapter, {}):
                return adapter
    return None


async def bluez_call(bus, destination, path, interface, member, signature="", body=None):
    reply = await asyncio.wait_for(bus.call(Message(
        destination=destination, path=path, interface=interface, member=member,
        signature=signature, body=body or [],
    )), 3)
    if reply.message_type == MessageType.ERROR:
        raise DBusError(reply.error_name, reply.body[0] if reply.body else reply.error_name)
    return reply


async def watch_playback(sink, stop):
    try:
        match = BLUETOOTH_SINK.match(sink or await default_sink())
        if not match:
            return
        address = match[1].replace("_", ":").upper()
        bus = MessageBus(bus_type=BusType.SYSTEM)
        try:
            await asyncio.wait_for(bus.connect(), 3)
            reply = await bluez_call(bus, BLUEZ, "/", "org.freedesktop.DBus.ObjectManager",
                                    "GetManagedObjects")
            owner = reply.sender
            adapter = connected_adapter(reply.body[0], address)
            if not adapter:
                return

            def handle_command(message):
                if (message.message_type == MessageType.METHOD_CALL and message.path == PLAYER_PATH
                        and message.interface == PLAYER and message.sender == owner
                        and not message.signature and message.member in {"Play", "Pause", "PlayPause"}):
                    stop()
                    return Message.new_method_return(message)
                return None

            bus.add_message_handler(handle_command)
            properties = {name: Variant("b", True) for name in ("CanControl", "CanPlay", "CanPause")}
            properties["PlaybackStatus"] = Variant("s", "Playing")
            properties["Identity"] = Variant("s", "Little Sound Alerts")
            await bluez_call(bus, owner, adapter, MEDIA, "RegisterPlayer", "oa{sv}",
                             [PLAYER_PATH, properties])
            await asyncio.shield(bus.wait_for_disconnect())
        finally:
            # BlueZ removes the registration when this dedicated connection closes.
            bus.disconnect()
            if bus.unique_name is not None:
                with suppress(OSError, EOFError, TimeoutError):
                    await asyncio.wait_for(bus.wait_for_disconnect(), 1)
    except (AuthError, DBusError, InvalidAddressError, OSError, EOFError, TimeoutError) as exc:
        LOG.warning("Bluetooth playback controls unavailable: %s", exc)
