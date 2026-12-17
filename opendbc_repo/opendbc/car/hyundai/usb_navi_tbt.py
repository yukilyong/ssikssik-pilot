"""USB TBT receiver: phone Gen5W navi -> comma over USB tethering UDP JSON.

Spec: 2026-12-15 phone navi spec (UDP 7001, types pe02/trap/adas/scc/guide).
Delay budget: phone sends IMMEDIATELY on callback (event-driven) plus 20Hz
latest-value resend (not 5Hz); UDP latest-only, no retransmit/queueing.
Packets carry "ts" (phone monotonic ms) and "seq"; comma extrapolates
distance by vEgo * packet age so 20Hz quantization does not step the TBT.
Field meanings are UNCONFIRMED, so raw values are logged and conversion maps
stay empty (fail-closed) until real-device logs confirm them. Until then
carstate only mirrors availability and shadow-logs raw packets; once
FIELD_MAP is filled from confirmed logs, carstate feeds decoded turns into
vehicleNaviTurnInfo, the same ATC input stock CAN TBT uses.
"""
import json
import socket
import threading
import time

from openpilot.common.swaglog import cloudlog

USB_NAVI_PORT = 7001
USB_NAVI_TIMEOUT_S = 2.0
USB_NAVI_MAX_PACKET = 4096
USB_NAVI_TYPES = ("pe02", "trap", "adas", "scc", "guide")

# Unconfirmed mappings: fill only after real-device log comparison.
# FIELD_MAP: pe02 arr/v index -> _decode_vehicle_navi_tbt dict key
#   (TBT_DISPLAY_TYPE, TBT_SIDE_STREET, TBT_DIRECTION, TBT_DISTANCE_TURN_POINT,
#    TBT_SCALE, TBT_DIST_DECIMAL, TBT_NEXT_DISTANCE, TBT_NEXT_SCALE, ...)
FIELD_MAP = {}
# WARN_TYPE_MAP: trap/scc warning code -> ("camera"|"bump"|"school", kind)
WARN_TYPE_MAP = {}


def _int_list(value, max_len=64):
  if not isinstance(value, list) or len(value) > max_len:
    return None
  out = []
  for item in value:
    if isinstance(item, bool) or not isinstance(item, int):
      return None
    out.append(item)
  return out


def parse_packet(data):
  """Validate one UDP JSON packet. Returns normalized dict or None (fail-closed)."""
  if not data or len(data) > USB_NAVI_MAX_PACKET:
    return None
  try:
    msg = json.loads(data.decode("utf-8"))
  except (UnicodeDecodeError, json.JSONDecodeError):
    return None
  if not isinstance(msg, dict):
    return None
  kind = msg.get("type")
  if kind not in USB_NAVI_TYPES:
    return None
  meta = {}
  for key in ("ts", "seq"):
    if key in msg:
      if isinstance(msg[key], bool) or not isinstance(msg[key], (int, float)):
        return None
      meta[key] = msg[key]
  if kind == "pe02":
    arr, v = _int_list(msg.get("arr")), _int_list(msg.get("v"), 8)
    if arr is None or v is None or len(v) != 8:
      return None
    return {"type": kind, "arr": arr, "v": v, **meta}
  if kind in ("trap", "adas"):
    t, b = msg.get("t"), _int_list(msg.get("b"), 256)
    if isinstance(t, bool) or not isinstance(t, int) or b is None:
      return None
    if any(not 0 <= x <= 255 for x in b):
      return None
    return {"type": kind, "t": t, "b": b, **meta}
  if kind == "scc":
    v = _int_list(msg.get("v"), 40)
    if v is None or len(v) != 40:
      return None
    return {"type": kind, "v": v, **meta}
  # guide
  if not isinstance(msg.get("on"), bool):
    return None
  return {"type": kind, "on": msg["on"], **meta}


def pe02_to_tbt_values(msg):
  """Map raw pe02 to _decode_vehicle_navi_tbt input dict. Empty FIELD_MAP -> {}."""
  values = {}
  for (source, index), key in FIELD_MAP.items():
    seq = msg.get(source) or []
    if 0 <= index < len(seq):
      values[key] = seq[index]
  return values


class UsbNaviTbtReceiver:
  """Background UDP receiver thread; snapshot() is safe from the 100Hz loop."""

  def __init__(self, port=USB_NAVI_PORT, timeout_s=USB_NAVI_TIMEOUT_S):
    self.port = port
    self.timeout_s = timeout_s
    self._lock = threading.Lock()
    self._latest = {}          # type -> (monotonic_ts, msg)
    self._guide_on = False
    self._last_rx = 0.0
    self._thread = None
    self._stop = threading.Event()
    self.rx_count = 0
    self.bad_count = 0

  def start(self):
    if self._thread is not None:
      return
    self._stop.clear()
    self._thread = threading.Thread(target=self._run, name="usb-navi-tbt", daemon=True)
    self._thread.start()

  def stop(self):
    self._stop.set()
    if self._thread is not None:
      self._thread.join(timeout=1.0)
      self._thread = None

  def _run(self):
    try:
      sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
      sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
      sock.bind(("", self.port))
      sock.settimeout(0.5)
    except OSError as e:
      cloudlog.warning(f"usb_navi_tbt bind failed port={self.port}: {e}")
      return
    cloudlog.info(f"usb_navi_tbt listening udp/{self.port}")
    with sock:
      while not self._stop.is_set():
        try:
          data, _addr = sock.recvfrom(USB_NAVI_MAX_PACKET)
        except socket.timeout:
          continue
        except OSError:
          break
        msg = parse_packet(data)
        now = time.monotonic()
        with self._lock:
          if msg is None:
            self.bad_count += 1
            continue
          seq = msg.get("seq")
          prev = self._latest.get(msg["type"], (0.0, {}))[1].get("seq")
          if seq is not None and prev is not None and seq <= prev:
            continue  # latest-value-only: drop stale/reordered packet
          self.rx_count += 1
          self._last_rx = now
          self._latest[msg["type"]] = (now, msg)
          if msg["type"] == "guide":
            self._guide_on = msg["on"]
            if not msg["on"]:
              self._latest = {"guide": (now, msg)}
        cloudlog.debug(f"usb_navi_tbt rx {msg}")

  def snapshot(self, now=None):
    """Return fresh state or None when timed out / guide off."""
    now = time.monotonic() if now is None else now
    with self._lock:
      if not self._guide_on or self._last_rx == 0.0 or now - self._last_rx > self.timeout_s:
        return None
      return {kind: {**msg, "_age_s": now - ts} for kind, (ts, msg) in self._latest.items()
              if now - ts <= self.timeout_s}


def extrapolate_distance(dist_m, age_s, v_ego_ms):
  """Distance now = distance at packet time minus travel since (floor 0)."""
  return max(0.0, float(dist_m) - max(0.0, float(age_s)) * max(0.0, float(v_ego_ms)))
