"""Watch Bluetooth output volume during a Little Sound Alerts playback."""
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
DEVICE = "org.bluez.Device1"
TRANSPORT = "org.bluez.MediaTransport1"
OBJECT_MANAGER = "org.freedesktop.DBus.ObjectManager"
PROPERTIES = "org.freedesktop.DBus.Properties"
DBUS = "org.freedesktop.DBus"
A2DP_SOURCE = Variant("s", "0000110a-0000-1000-8000-00805f9b34fb")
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


async def dbus_call(bus, destination, path, interface, member, signature="", body=None):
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
            for rule in (
                f"interface='{PROPERTIES}',member='PropertiesChanged',arg0='{TRANSPORT}'",
                f"interface='{OBJECT_MANAGER}',path='/'",
            ):
                await dbus_call(bus, DBUS, "/org/freedesktop/DBus", DBUS, "AddMatch", "s",
                                [f"type='signal',sender='{BLUEZ}',{rule}"])

            reply = await dbus_call(bus, BLUEZ, "/", OBJECT_MANAGER, "GetManagedObjects")
            owner = reply.sender
            objects, = reply.body
            devices = {
                path for path, interfaces in objects.items()
                if interfaces.get(DEVICE, {}).get("Address") == Variant("s", address)
            }
            volumes = {}

            def add_transport(path, interfaces):
                transport = interfaces.get(TRANSPORT, {})
                device = transport.get("Device")
                if device and device.value in devices and transport.get("UUID") == A2DP_SOURCE:
                    volumes[path] = transport.get("Volume")

            for path, interfaces in objects.items():
                add_transport(path, interfaces)

            def volume_changed(message):
                if message.message_type != MessageType.SIGNAL or message.sender != owner:
                    return
                if message.interface == OBJECT_MANAGER:
                    if message.member == "InterfacesAdded":
                        add_transport(*message.body)
                    elif message.member == "InterfacesRemoved":
                        path, interfaces = message.body
                        if TRANSPORT in interfaces:
                            volumes.pop(path, None)
                    return
                if (message.interface != PROPERTIES or message.member != "PropertiesChanged"
                        or message.signature != "sa{sv}as" or message.path not in volumes):
                    return
                interface, changed, invalidated = message.body
                if interface != TRANSPORT:
                    return
                current = changed.get("Volume")
                if current is None and "Volume" not in invalidated:
                    return
                previous = volumes[message.path]
                volumes[message.path] = current
                if previous is not None and current is not None and current.value > previous.value:
                    stop()

            bus.add_message_handler(volume_changed)
            await asyncio.shield(bus.wait_for_disconnect())
        finally:
            bus.disconnect()
            if bus.unique_name is not None:
                with suppress(OSError, EOFError, TimeoutError):
                    await asyncio.wait_for(bus.wait_for_disconnect(), 1)
    except (AuthError, DBusError, InvalidAddressError, OSError, EOFError, TimeoutError) as exc:
        LOG.warning("Bluetooth playback controls unavailable: %s", exc)
