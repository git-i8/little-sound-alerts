# Little Sound Alerts

Turn WAV files into Home Assistant buttons. Pick a sound, set its volume and
use **Button → Press** in any automation. All sound settings live in the app.

## Install

1. Use Home Assistant OS on amd64 or aarch64. For automatic buttons, install
   and start **Mosquitto broker** from Settings → Apps if needed. Under
   Settings → Devices & services, configure the discovered **MQTT** integration.
   Keep discovery enabled with its standard homeassistant prefix.
2. In Settings → Apps → Install app → ⋮ → Repositories, paste the Git URL
   of this repository. Install **Little Sound Alerts**, start it and open its web UI.
3. Choose an audio output or leave **System default**. Connect Bluetooth
   speakers separately and use Refresh to update the output list.
4. Select **Add sound**. Pick an existing WAV from My media or upload one.
   Set a button name and volume, save, then choose **Play** to test.
5. In an automation, set any trigger. Under **Then do → Add action**, search
   for **Button: Press** and select your new sound as the target.

For example, add Doorbell and Dog bark, then use a Choose action to press
a different button depending on whether anyone is home.

## Manage sounds

- Press **Stop All Sounds** next to **Add sound** in the app to stop the
  current sound or preview and clear queued sounds, even when MQTT is offline.
  The **Little Sound Alerts** device in Home Assistant also has a **Stop All
  Sounds** button you can add to a dashboard or press from an automation.
- While an alert is playing through a Bluetooth speaker or headset, press
  **Volume Up** to stop the alert and clear the queue. This uses the device's
  synced Bluetooth volume. Keep the speaker below maximum volume so it can
  report an increase. Raising the same synced volume from Home Assistant also
  stops alerts.
- For HA Pass, edit the guest link, add the **Stop All Sounds** **switch**
  from Little Sound Alerts and save. Turning it on stops current and queued
  alerts. It resets to off after half a second. Future alerts can play.
  Share only this switch if guests should only be able to stop sounds.
- Use mono or stereo uncompressed PCM WAV files up to 10 minutes. Uploads
  can be up to 256 MiB. Uploaded copies live in app storage.
- My media files stay in /media. Moving or renaming a source file breaks
  the link. Remove and add it again, then update any affected automations.
- Edit preserves the button identity. Remove deletes the button and any
  uploaded copy and clears that sound's retained discovery message when
  connected, leaving original My media files intact.
- Playback uses one local PulseAudio output. Network media players are not
  targets. The volume applies to each playback stream. Alerts play in sequence.
- MQTT connected means the broker connection works. If buttons are missing,
  check that Home Assistant uses the same broker and discovery is enabled.
  The app reads broker settings from Supervisor. Standalone external brokers
  without Supervisor service registration are unsupported. Preview works offline.
- Version 2 replaces the original script interface. Recreate old alerts in
  the UI and change their automation actions to Button: Press.

## Hosting and development

Publish the extracted contents with repository.yaml at the repository root.
Optionally add your repository URL to that file under url. For local testing,
copy little_sound_alerts into the /addons share and refresh the app store.
No companion integration or script is required.

Run the isolated smoke test on Python 3.12 with aiohttp, paho-mqtt 2.1,
dbus-fast and amqtt installed using `PYTHONPATH=little_sound_alerts python tests/smoke.py`.
It uses a loopback broker, a simulated Supervisor service, and playback and
BlueZ stubs. It bypasses ingress only within the test process.
