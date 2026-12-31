FROM python:3.12-alpine
RUN apk add --no-cache pulseaudio-utils && pip install --no-cache-dir aiohttp==3.14.5 paho-mqtt==2.1.0 dbus-fast==3.1.0
WORKDIR /app
COPY app.py bluetooth.py index.html ./
CMD ["python","-u","app.py"]
