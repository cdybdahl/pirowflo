"""Publish the rower's live values and each finished row over MQTT, for Home Assistant.

Turned on by a small settings file, src/mqtt.conf (not in git):

    [mqtt]
    host = 192.168.1.8
    # port = 1883
    # username = ...
    # password = ...

Without that file nothing is published. With it, Home Assistant finds a "WaterRower" device by MQTT
discovery, with the live values as sensors, a "Rowing" on/off sensor and "Last row", whose attributes
are the row's totals.

Topics (prefix "pirowflo"):
  pirowflo/status    online / offline (the broker sends offline if the Pi drops off)
  pirowflo/state     the live values as JSON: about every second while rowing, every 30 s otherwise
  pirowflo/last_row  the row just finished, as JSON, kept on the broker (retained)
  pirowflo/cmd       commands in: "end_row" finishes the row under way now, without the wait

The rower's totals (strokes, distance, calories) run on from the program's start, so a row is the
difference between its first and last stroke. A row starts at the first new stroke and is over when
no stroke has come for ROW_END_S; rows of fewer than MIN_STROKES strokes are not reported.
"""

import configparser
import json
import logging
import os
import pathlib
import socket
import threading
import time

logger = logging.getLogger(__name__)

CONF = os.environ.get("PIROWFLO_MQTT_CONF", str(pathlib.Path(__file__).parents[2] / "mqtt.conf"))
PREFIX = "pirowflo"
DISCOVERY = "homeassistant"
TICK_S = 1.0
IDLE_EVERY_S = 30
ROWING_S = 12       # a stroke within this long: rowing
ROW_END_S = 90      # no stroke for this long: the row is over
MIN_STROKES = 10

# key in the state JSON, name, unit, device_class, state_class, icon
SENSORS = [
    ("spm", "Stroke rate", "spm", None, "measurement", "mdi:rowing"),
    ("distance_m", "Distance", "m", "distance", "total_increasing", None),
    ("pace_s", "Pace", "s/500m", None, "measurement", "mdi:speedometer"),
    ("watts", "Power", "W", "power", "measurement", None),
    ("elapsed_s", "Row time", "s", "duration", "measurement", None),
    ("strokes", "Strokes", None, None, "total_increasing", "mdi:counter"),
    ("kcal", "Calories", "kcal", None, "total_increasing", "mdi:fire"),
    ("heart_rate", "Heart rate", "bpm", None, "measurement", "mdi:heart-pulse"),
]


def read_conf(path=CONF):
    """The broker settings, or None when MQTT is not set up."""
    if not os.path.exists(path):
        return None
    cp = configparser.ConfigParser()
    cp.read(path)
    if not cp.has_option("mqtt", "host"):
        logger.warning("%s has no [mqtt] host: MQTT off", path)
        return None
    s = cp["mqtt"]
    return {"host": s.get("host"), "port": s.getint("port", 1883),
            "username": s.get("username") or None, "password": s.get("password") or None}


class Row:
    """One row: from the first new stroke to the last, as differences of the rower's totals."""

    def __init__(self, v, now):
        self.start = now
        self.last_stroke = now
        self.first = v          # the totals when it began (the stroke before the first)
        self.last = v
        self.watts = []

    def add(self, v, now, stroked):
        if stroked:
            self.last_stroke = now
        self.last = v
        if v.get("watts"):
            self.watts.append(v["watts"])

    def summary(self):
        strokes = self.last.get("strokes", 0) - self.first.get("strokes", 0)
        dist = self.last.get("distance_m", 0) - self.first.get("distance_m", 0)
        secs = max(1, round(self.last_stroke - self.start))
        return {
            "start": time.strftime("%Y-%m-%dT%H:%M:%S%z", time.localtime(self.start)),
            "end": time.strftime("%Y-%m-%dT%H:%M:%S%z", time.localtime(self.last_stroke)),
            "duration_s": secs,
            "strokes": strokes,
            "distance_m": round(dist),
            "spm_avg": round(strokes / secs * 60, 1),
            "pace_s_avg": round(secs / (dist / 500), 1) if dist > 0 else 0,
            "watts_avg": round(sum(self.watts) / len(self.watts)) if self.watts else 0,
            "watts_max": max(self.watts) if self.watts else 0,
            "kcal": round(self.last.get("kcal", 0) - self.first.get("kcal", 0)),
        }


class MqttPublisher(threading.Thread):

    def __init__(self, sources, interface, conf):
        super().__init__(name="MqttPublisher", daemon=True)
        self.sources = sources      # LatestDeques; the first one with a value is used
        self.interface = interface
        self.conf = conf
        self.stop_event = threading.Event()
        self.node = "pirowflo_" + socket.gethostname().replace("-", "_")
        self.client = None
        self.connected = False
        self.end_now = threading.Event()   # "end_row" came in: finish the row at the next tick

    # ── the connection ──
    def connect(self):
        import paho.mqtt.client as mqtt
        c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=self.node)
        if self.conf["username"]:
            c.username_pw_set(self.conf["username"], self.conf["password"])
        c.will_set(PREFIX + "/status", "offline", qos=1, retain=True)
        c.on_connect = self.on_connect
        c.on_message = self.on_message
        c.on_disconnect = lambda *a: setattr(self, "connected", False)
        c.reconnect_delay_set(2, 60)
        c.connect_async(self.conf["host"], self.conf["port"], keepalive=60)
        c.loop_start()
        self.client = c

    def on_connect(self, client, userdata, flags, reason, properties=None):
        if getattr(reason, "is_failure", False):
            logger.warning("MQTT broker refused: %s", reason)
            return
        self.connected = True
        logger.info("MQTT connected to %s", self.conf["host"])
        self.discovery()
        client.publish(PREFIX + "/status", "online", qos=1, retain=True)
        client.subscribe(PREFIX + "/cmd", qos=1)

    def on_message(self, client, userdata, msg):
        if msg.payload.decode(errors="ignore").strip() == "end_row":
            logger.info("end_row asked for")
            self.end_now.set()

    def pub(self, topic, payload, retain=False):
        if self.client and self.connected:
            self.client.publish(topic, json.dumps(payload) if not isinstance(payload, str) else payload,
                                qos=0, retain=retain)

    def discovery(self):
        """Tell Home Assistant about the WaterRower device and its entities (retained)."""
        device = {"identifiers": [self.node], "name": "WaterRower", "manufacturer": "WaterRower",
                  "model": "S4 monitor via PiRowFlo", "sw_version": "pirowflo (cdybdahl fork)"}
        avail = {"availability_topic": PREFIX + "/status"}
        for key, name, unit, dclass, sclass, icon in SENSORS:
            cfg = {"name": name, "unique_id": f"{self.node}_{key}", "object_id": f"waterrower_{key}",
                   "state_topic": PREFIX + "/state", "value_template": "{{ value_json.%s }}" % key,
                   "device": device, **avail}
            if unit: cfg["unit_of_measurement"] = unit
            if dclass: cfg["device_class"] = dclass
            if sclass: cfg["state_class"] = sclass
            if icon: cfg["icon"] = icon
            self.pub(f"{DISCOVERY}/sensor/{self.node}/{key}/config", cfg, retain=True)
        self.pub(f"{DISCOVERY}/binary_sensor/{self.node}/rowing/config", {
            "name": "Rowing", "unique_id": f"{self.node}_rowing", "object_id": "waterrower_rowing",
            "state_topic": PREFIX + "/state", "value_template": "{{ 'ON' if value_json.rowing else 'OFF' }}",
            "device_class": "running", "device": device, **avail}, retain=True)
        self.pub(f"{DISCOVERY}/sensor/{self.node}/last_row/config", {
            "name": "Last row", "unique_id": f"{self.node}_last_row", "object_id": "waterrower_last_row",
            "state_topic": PREFIX + "/last_row", "value_template": "{{ value_json.end }}",
            "device_class": "timestamp", "json_attributes_topic": PREFIX + "/last_row",
            "icon": "mdi:rowing", "device": device}, retain=True)

    # ── the loop ──
    def run(self):
        try:
            self.connect()
        except Exception as e:
            logger.warning("MQTT off, could not start: %s", e)
            return
        from adapters.livestatus import snapshot
        row, prev, last_pub, last_sent = None, None, 0, None
        while not self.stop_event.wait(TICK_S):
            try:
                raw = next((s.latest for s in self.sources if s.latest is not None), None)
                v = snapshot(raw)
                if not v:
                    continue
                now = time.time()
                strokes = v.get("strokes", 0)
                last_strokes = prev.get("strokes", 0) if prev else None
                stroked = last_strokes is not None and strokes > last_strokes
                if last_strokes is not None and strokes < last_strokes:   # the rower was reset
                    row = None
                if stroked:
                    if row is None:
                        row = Row(prev, now)      # the totals just before the first stroke
                    row.add(v, now, True)
                elif row is not None:
                    row.add(v, now, False)
                ending = self.end_now.is_set()
                self.end_now.clear()
                if row is not None and (ending or now - row.last_stroke > ROW_END_S):
                    s = row.summary()
                    if s["strokes"] >= MIN_STROKES:
                        logger.info("Row finished%s: %s", " (asked)" if ending else "", s)
                        self.pub(PREFIX + "/last_row", s, retain=True)
                    row = None
                prev = v
                rowing = row is not None and now - row.last_stroke <= ROWING_S
                state = dict(v, rowing=rowing, in_row=row is not None,
                             row_s=round(now - row.start) if row else 0,
                             row_strokes=(strokes - row.first.get("strokes", 0)) if row else 0,
                             row_distance_m=round(v.get("distance_m", 0) - row.first.get("distance_m", 0)) if row else 0)
                # every second during a row (when something changed), else every IDLE_EVERY_S
                if (row is not None and state != last_sent) or now - last_pub >= IDLE_EVERY_S \
                        or (last_sent or {}).get("in_row") != state["in_row"]:
                    self.pub(PREFIX + "/state", state)
                    last_pub, last_sent = now, state
            except Exception as e:   # MQTT is extra: never stop the rower for it
                logger.warning("MQTT publish failed: %s", e)

    def stop(self):
        self.stop_event.set()
        if self.client:
            try:
                self.client.publish(PREFIX + "/status", "offline", qos=1, retain=True).wait_for_publish(2)
                self.client.loop_stop()
                self.client.disconnect()
            except Exception:
                pass


def start(sources, interface):
    """Start publishing when src/mqtt.conf is there; returns the thread or None."""
    conf = read_conf()
    if not conf:
        logger.info("No %s: MQTT not used", CONF)
        return None
    t = MqttPublisher(sources, interface, conf)
    t.start()
    return t
