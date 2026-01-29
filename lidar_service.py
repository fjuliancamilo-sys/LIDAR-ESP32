# lidar_service.py
from __future__ import annotations

import asyncio
import csv
import io
import json
import logging
import os
import struct
import time
import zipfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, Optional, Tuple, List, Set, Literal

from fastapi import FastAPI, WebSocket, WebSocketDisconnect, UploadFile, File, Query, HTTPException
from fastapi.responses import JSONResponse
from fastapi.middleware.cors import CORSMiddleware

try:
    import numpy as np
except Exception:
    np = None  # type: ignore

# ---------------- Config ----------------

def _env_int(k: str, d: int) -> int:
    try:
        return int(os.getenv(k, str(d)))
    except Exception:
        return d

def _env_str(k: str, d: str) -> str:
    v = os.getenv(k)
    return v if v else d

def _now_ms() -> int:
    return int(time.time() * 1000)

@dataclass
class Cfg:
    udp_bind: str = field(default_factory=lambda: _env_str("LIDAR_UDP_BIND", "0.0.0.0"))
    udp_port: int = field(default_factory=lambda: _env_int("LIDAR_UDP_PORT", 5005))
    record_dir: Path = field(default_factory=lambda: Path(_env_str("LIDAR_RECORD_DIR", "recordings")))
    min_pts_publish: int = field(default_factory=lambda: _env_int("LIDAR_MIN_PTS_PUBLISH", 10))
    reasm_timeout_ms: int = field(default_factory=lambda: _env_int("LIDAR_REASM_TIMEOUT_MS", 600))
    ws_queue_max: int = field(default_factory=lambda: _env_int("LIDAR_WS_QUEUE_MAX", 2))
    record_queue_max: int = field(default_factory=lambda: _env_int("LIDAR_RECORD_QUEUE_MAX", 256))
    record_chunk_frames: int = field(default_factory=lambda: _env_int("LIDAR_RECORD_CHUNK_FRAMES", 300))

CFG = Cfg()

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
LOG = logging.getLogger("lidar_service")

# ---------------- UDP parse/reasm (LS header real) ----------------

@dataclass(frozen=True)
class UdpFrag:
    node_id: int
    seq: int
    frag_idx: int
    frag_cnt: int
    payload: bytes      # bytes de puntos (múltiplos de 5)
    t_ms_u32: int       # timestamp FW (u32)
    npts_total: int     # puntos de la revolución (u16)

def _u16le(b: bytes, off: int) -> int:
    return b[off] | (b[off + 1] << 8)

def _u32le(b: bytes, off: int) -> int:
    return b[off] | (b[off + 1] << 8) | (b[off + 2] << 16) | (b[off + 3] << 24)

def _parse_LS(pkt: bytes) -> Optional[UdpFrag]:
    """
    Layout validado por sniff:
      0..1  : 'L''S'
      2     : ver (1)
      3     : node_id
      4..5  : seq u16le
      6..7  : reserved
      8..11 : t_ms u32le
      12..13: npts_total u16le
      14    : frag_idx u8
      15    : frag_cnt u8
      16..17: payload_len u16le
      18..  : payload (puntos) => múltiplo de 5
    """
    if len(pkt) < 18:
        return None
    if pkt[0:2] != b"LS":
        return None
    ver = pkt[2]
    if ver != 1:
        return None

    node_id = pkt[3]
    seq = _u16le(pkt, 4)
    t_ms = _u32le(pkt, 8)
    npts_total = _u16le(pkt, 12)
    frag_idx = pkt[14]
    frag_cnt = pkt[15]
    payload_len = _u16le(pkt, 16)

    if frag_cnt < 1 or frag_idx >= frag_cnt:
        return None
    if payload_len <= 0 or (payload_len % 5) != 0:
        return None
    if 18 + payload_len > len(pkt):
        return None

    payload = pkt[18:18 + payload_len]
    return UdpFrag(
        node_id=node_id,
        seq=seq,
        frag_idx=frag_idx,
        frag_cnt=frag_cnt,
        payload=payload,
        t_ms_u32=t_ms,
        npts_total=npts_total
    )

def parse_udp_fragment(pkt: bytes) -> Optional[UdpFrag]:
    # Parser principal: SOLO acepta LS. Si no coincide, no inventa scans.
    return _parse_LS(pkt)

@dataclass
class _Asm:
    frag_cnt: int
    created_ms: int
    updated_ms: int
    t_ms_u32: int
    npts_total: int
    frags: Dict[int, bytes] = field(default_factory=dict)

class UdpReassembler:
    def __init__(self, timeout_ms: int):
        self.timeout_ms = timeout_ms
        self.frames: Dict[Tuple[int, int], _Asm] = {}
        self.drops_timeout = 0
        self.drops_parse = 0
        self.dupes = 0

    def prune(self, now_ms: int) -> None:
        stale = [k for k, a in self.frames.items() if (now_ms - a.updated_ms) > self.timeout_ms]
        for k in stale:
            self.frames.pop(k, None)
        self.drops_timeout += len(stale)

    def add(self, frag: UdpFrag, now_ms: int) -> Optional[bytes]:
        key = (frag.node_id, frag.seq)
        a = self.frames.get(key)

        if a is None or a.frag_cnt != frag.frag_cnt:
            a = _Asm(
                frag_cnt=frag.frag_cnt,
                created_ms=now_ms,
                updated_ms=now_ms,
                t_ms_u32=frag.t_ms_u32,
                npts_total=frag.npts_total
            )
            self.frames[key] = a

        a.updated_ms = now_ms

        if frag.frag_idx in a.frags:
            self.dupes += 1
            return None

        a.frags[frag.frag_idx] = frag.payload

        if len(a.frags) == a.frag_cnt:
            points = b"".join(a.frags[i] for i in range(a.frag_cnt))
            self.frames.pop(key, None)

            # Frame canónico para WS/record/replay:
            # 8 bytes header: t_ms(u32) + npts_total(u16) + reserved(u16)
            npts = a.npts_total if a.npts_total > 0 else (len(points) // 5)
            hdr = struct.pack("<IHH", a.t_ms_u32 & 0xFFFFFFFF, npts & 0xFFFF, 0)
            return hdr + points

        return None

def estimate_npts(scan_bytes: bytes) -> Optional[int]:
    """
    Frame canónico:
      - header 8 bytes (t_ms u32, npts u16, reserved u16)
      - puntos 5 bytes c/u
    """
    if not scan_bytes or len(scan_bytes) < 8:
        return None
    npts_hdr = _u16le(scan_bytes, 4)
    rem = len(scan_bytes) - 8
    if rem >= 0 and rem % 5 == 0:
        n_calc = rem // 5
        return int(npts_hdr) if npts_hdr > 0 else int(n_calc)
    return None

def scan_t_ms(scan_bytes: bytes) -> int:
    if not scan_bytes or len(scan_bytes) < 4:
        return _now_ms()
    return _u32le(scan_bytes, 0)

# ---------------- Hub ----------------

Source = Literal["live", "replay"]

@dataclass
class NodeState:
    last_seen_ms: int = 0
    last_live_npts: Optional[int] = None
    last_replay_npts: Optional[int] = None
    live_seq: int = 0
    replay_idx: int = 0

class ScanHub:
    def __init__(self, qmax: int):
        self.qmax = qmax
        self.nodes: Dict[int, NodeState] = {}
        self.clients: Dict[Tuple[int, Source], Set[asyncio.Queue[bytes]]] = {}
        self.last: Dict[Tuple[int, Source], bytes] = {}

    def publish(self, node_id: int, src: Source, payload: bytes, npts: Optional[int], seq: int) -> None:
        st = self.nodes.setdefault(node_id, NodeState())
        st.last_seen_ms = _now_ms()
        if src == "live":
            st.last_live_npts = npts
            st.live_seq = seq
        else:
            st.last_replay_npts = npts
            st.replay_idx = seq

        self.last[(node_id, src)] = payload

        for q in list(self.clients.get((node_id, src), set())):
            try:
                if q.full():
                    _ = q.get_nowait()  # drop oldest
                q.put_nowait(payload)
            except Exception:
                pass

    def register(self, node_id: int, src: Source) -> asyncio.Queue[bytes]:
        q: asyncio.Queue[bytes] = asyncio.Queue(maxsize=self.qmax)
        self.clients.setdefault((node_id, src), set()).add(q)
        return q

    def unregister(self, node_id: int, src: Source, q: asyncio.Queue[bytes]) -> None:
        s = self.clients.get((node_id, src))
        if s:
            s.discard(q)
            if not s:
                self.clients.pop((node_id, src), None)

HUB = ScanHub(CFG.ws_queue_max)

# ---------------- Recording ----------------

@dataclass
class RecState:
    active: bool = False
    session_id: Optional[str] = None
    session_dir: Optional[Path] = None
    frames: int = 0
    dropped: int = 0
    bytes_total: int = 0

class Recorder:
    def __init__(self):
        self.state = RecState()
        self.q: asyncio.Queue[Tuple[int, int, bytes]] = asyncio.Queue(maxsize=CFG.record_queue_max)
        self.task: Optional[asyncio.Task] = None
        self.meta_fp = None
        self.meta_wr = None
        self.part = 0
        self.t: List[int] = []
        self.offs: List[int] = [0]
        self.buf = bytearray()

    def list_sessions(self) -> List[str]:
        if not CFG.record_dir.exists():
            return []
        return sorted([p.name for p in CFG.record_dir.iterdir() if p.is_dir()])

    async def start(self, session_id: str) -> None:
        if np is None:
            raise HTTPException(status_code=500, detail="numpy required for recording (.npz).")
        if self.state.active:
            raise HTTPException(status_code=409, detail="recording already active")
        CFG.record_dir.mkdir(parents=True, exist_ok=True)
        sd = CFG.record_dir / session_id
        sd.mkdir(parents=True, exist_ok=False)
        self.meta_fp = open(sd / "meta.csv", "w", newline="", encoding="utf-8")
        self.meta_wr = csv.writer(self.meta_fp)
        self.meta_wr.writerow(["t_ms", "node_id", "nbytes", "npts_est"])
        self.state = RecState(True, session_id, sd, 0, 0, 0)
        self._reset_chunk()
        self.task = asyncio.create_task(self._worker(), name="record_worker")

    async def stop(self) -> None:
        if not self.state.active:
            return
        self.state.active = False
        if self.task:
            self.task.cancel()
            try:
                await self.task
            except asyncio.CancelledError:
                pass
            self.task = None
        await self._flush(force=True)
        if self.meta_fp:
            self.meta_fp.flush(); self.meta_fp.close()
            self.meta_fp = None; self.meta_wr = None
        if self.state.session_dir:
            (self.state.session_dir / "stats.json").write_text(json.dumps({
                "session_id": self.state.session_id,
                "ended_ms": _now_ms(),
                "frames": self.state.frames,
                "dropped": self.state.dropped,
                "bytes_total": self.state.bytes_total,
            }, indent=2), encoding="utf-8")

    def push(self, t_ms: int, node_id: int, payload: bytes) -> None:
        if not self.state.active:
            return
        try:
            self.q.put_nowait((t_ms, node_id, payload))
        except asyncio.QueueFull:
            self.state.dropped += 1

    def _reset_chunk(self) -> None:
        self.t = []
        self.offs = [0]
        self.buf = bytearray()

    async def _flush(self, force: bool) -> None:
        if not self.state.session_dir or not self.t:
            return
        if not force and len(self.t) < CFG.record_chunk_frames:
            return
        t_arr = np.asarray(self.t, dtype=np.int64)
        offs_arr = np.asarray(self.offs, dtype=np.int32)
        data_arr = np.frombuffer(bytes(self.buf), dtype=np.uint8)
        out = self.state.session_dir / f"scans_part{self.part:04d}.npz"
        await asyncio.to_thread(lambda: np.savez_compressed(out, t_ms=t_arr, offsets=offs_arr, data=data_arr))
        self.part += 1
        self._reset_chunk()

    async def _worker(self) -> None:
        try:
            while True:
                t_ms, node_id, payload = await self.q.get()
                if not self.state.active:
                    break
                npts = estimate_npts(payload)
                if self.meta_wr:
                    self.meta_wr.writerow([t_ms, node_id, len(payload), npts if npts is not None else ""])
                self.state.frames += 1
                self.state.bytes_total += len(payload)
                self.t.append(int(t_ms))
                self.buf.extend(payload)
                self.offs.append(len(self.buf))
                await self._flush(force=False)
        except asyncio.CancelledError:
            pass
        except Exception:
            LOG.exception("Recorder crashed")

REC = Recorder()

# ---------------- Replay ----------------

@dataclass
class RepState:
    loaded: bool = False
    active: bool = False
    ended: bool = False
    session_id: Optional[str] = None
    frames_total: int = 0
    idx: int = 0
    speed: float = 1.0
    cur_t_ms: int = 0

class Replayer:
    def __init__(self):
        self.state = RepState()
        self.frames: List[Tuple[int, bytes, int]] = []  # (t_ms, payload, node_id)
        self.task: Optional[asyncio.Task] = None
        self.pause_evt = asyncio.Event(); self.pause_evt.set()

    async def load(self, session_id: str) -> None:
        if np is None:
            raise HTTPException(status_code=500, detail="numpy required for replay.")
        sd = CFG.record_dir / session_id
        if not sd.exists():
            raise HTTPException(status_code=404, detail="session not found")
        parts = sorted(sd.glob("scans_part*.npz"))
        if not parts:
            raise HTTPException(status_code=422, detail="no scans_part*.npz found")

        def _load_parts() -> List[Tuple[int, bytes, int]]:
            out: List[Tuple[int, bytes, int]] = []
            for p in parts:
                z = np.load(p, allow_pickle=False)
                t = z["t_ms"].astype(np.int64)
                offs = z["offsets"].astype(np.int32)
                data = z["data"].astype(np.uint8).tobytes()

                node_id = 1  # nodo único (por ahora)
                for i in range(len(t)):
                    a, b = int(offs[i]), int(offs[i + 1])
                    out.append((int(t[i]), data[a:b], node_id))
            out.sort(key=lambda x: x[0])
            return out

        self.frames = await asyncio.to_thread(_load_parts)
        if not self.frames:
            raise HTTPException(status_code=422, detail="no frames in session")
        self.state = RepState(True, False, False, session_id, len(self.frames), 0, 1.0, self.frames[0][0])

    async def play(self) -> None:
        if not self.state.loaded:
            raise HTTPException(status_code=409, detail="replay not loaded")
        if self.state.active:
            return
        self.state.active = True
        self.state.ended = False
        self.pause_evt.set()
        self.task = asyncio.create_task(self._run(), name="replay_runner")

    async def pause(self) -> None:
        self.pause_evt.clear()

    async def resume(self) -> None:
        self.pause_evt.set()

    async def stop(self) -> None:
        self.state.active = False
        self.state.ended = False
        self.pause_evt.set()
        if self.task:
            self.task.cancel()
            try:
                await self.task
            except asyncio.CancelledError:
                pass
            self.task = None
        self.state.idx = 0
        if self.frames:
            self.state.cur_t_ms = self.frames[0][0]

    async def seek(self, idx: int) -> None:
        if not self.state.loaded:
            raise HTTPException(status_code=409, detail="replay not loaded")
        self.state.idx = max(0, min(idx, self.state.frames_total - 1))
        self.state.cur_t_ms = self.frames[self.state.idx][0]

    async def set_speed(self, speed: float) -> None:
        speed = float(speed)
        if speed <= 0 or speed > 8:
            raise HTTPException(status_code=422, detail="speed must be in (0, 8]")
        self.state.speed = speed

    async def _run(self) -> None:
        try:
            while self.state.active and self.state.idx < self.state.frames_total:
                await self.pause_evt.wait()
                i = self.state.idx
                t_ms, payload, node_id = self.frames[i]
                self.state.cur_t_ms = t_ms
                HUB.publish(node_id, "replay", payload, estimate_npts(payload), i)

                if i + 1 < self.state.frames_total:
                    dt = self.frames[i + 1][0] - t_ms
                    if dt < 0:
                        dt = 0  # wrap/jitter: no dormir negativo
                    await asyncio.sleep((dt / 1000.0) / max(1e-6, self.state.speed))

                self.state.idx += 1

            if self.state.active:
                self.state.ended = True
            self.state.active = False
        except asyncio.CancelledError:
            pass
        except Exception:
            LOG.exception("Replay crashed")
            self.state.active = False

REP = Replayer()

# ---------------- UDP protocol ----------------

class UdpProto(asyncio.DatagramProtocol):
    def __init__(self, reasm: UdpReassembler):
        self.reasm = reasm
        self.packets = 0
        self.scans = 0
        self.last_packet_ms = 0

    def connection_made(self, transport):
        LOG.info("UDP bound on %s:%d", CFG.udp_bind, CFG.udp_port)

    def datagram_received(self, data: bytes, addr):
        now = _now_ms()
        self.last_packet_ms = now
        self.packets += 1

        frag = parse_udp_fragment(data)
        if frag is None:
            self.reasm.drops_parse += 1
            return

        self.reasm.prune(now)
        scan = self.reasm.add(frag, now)
        if scan is None:
            return

        npts = estimate_npts(scan)
        if npts is not None and npts < CFG.min_pts_publish:
            return

        self.scans += 1

        HUB.publish(frag.node_id, "live", scan, npts, frag.seq)

        # Grabar con t_ms del frame (FW), no con now_ms
        REC.push(scan_t_ms(scan), frag.node_id, scan)

UDP_REASM = UdpReassembler(CFG.reasm_timeout_ms)
UDP_PROTO = UdpProto(UDP_REASM)

# ---------------- FastAPI ----------------

async def lifespan(app: FastAPI):
    loop = asyncio.get_running_loop()
    transport = None
    try:
        transport, _ = await loop.create_datagram_endpoint(
            lambda: UDP_PROTO,
            local_addr=(CFG.udp_bind, CFG.udp_port),
        )
        yield
    finally:
        try:
            await REP.stop()
        except Exception:
            pass
        try:
            await REC.stop()
        except Exception:
            pass
        if transport:
            transport.close()
        LOG.info("Shutdown complete")

app = FastAPI(title="Mini RoboStudio LiDAR Service", lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"], allow_credentials=True,
    allow_methods=["*"], allow_headers=["*"],
)

@app.get("/status")
async def status():
    return JSONResponse({
        "cfg": {
            "udp_bind": CFG.udp_bind,
            "udp_port": CFG.udp_port,
            "record_dir": str(CFG.record_dir),
            "min_pts_publish": CFG.min_pts_publish,
            "reasm_timeout_ms": CFG.reasm_timeout_ms
        },
        "udp": {
            "packets": UDP_PROTO.packets,
            "scans": UDP_PROTO.scans,
            "last_packet_ms": UDP_PROTO.last_packet_ms,
            "drops_timeout": UDP_REASM.drops_timeout,
            "drops_parse": UDP_REASM.drops_parse,
            "dupes": UDP_REASM.dupes
        },
        "recording": {
            "active": REC.state.active,
            "session_id": REC.state.session_id,
            "frames": REC.state.frames,
            "dropped": REC.state.dropped,
            "bytes_total": REC.state.bytes_total
        },
        "replay": {
            "loaded": REP.state.loaded,
            "active": REP.state.active,
            "ended": REP.state.ended,
            "session_id": REP.state.session_id,
            "frames_total": REP.state.frames_total,
            "idx": REP.state.idx,
            "speed": REP.state.speed,
            "cur_t_ms": REP.state.cur_t_ms
        },
        "nodes": {
            str(n): {
                "last_seen_ms": s.last_seen_ms,
                "last_live_npts": s.last_live_npts,
                "live_seq": s.live_seq,
                "last_replay_npts": s.last_replay_npts,
                "replay_idx": s.replay_idx
            } for n, s in HUB.nodes.items()
        },
        "server_time_ms": _now_ms()
    })

@app.get("/record/list")
async def record_list():
    if not CFG.record_dir.exists():
        return {"sessions": []}
    return {"sessions": sorted([p.name for p in CFG.record_dir.iterdir() if p.is_dir()])}

@app.post("/record/start")
async def record_start(session_id: str = Query(..., min_length=3, max_length=64)):
    safe = "".join(ch for ch in session_id if ch.isalnum() or ch in ("-", "_"))
    if safe != session_id:
        raise HTTPException(status_code=422, detail="session_id contains invalid characters")
    await REC.start(session_id)
    return {"ok": True, "session_id": session_id}

@app.post("/record/stop")
async def record_stop():
    await REC.stop()
    return {"ok": True}

@app.get("/replay/list")
async def replay_list():
    return await record_list()

@app.post("/replay/load")
async def replay_load(session_id: str = Query(..., min_length=3, max_length=64)):
    await REP.load(session_id)
    return {"ok": True, "session_id": session_id, "frames_total": REP.state.frames_total}

@app.post("/replay/play")
async def replay_play():
    await REP.play()
    return {"ok": True}

@app.post("/replay/pause")
async def replay_pause():
    await REP.pause()
    return {"ok": True}

@app.post("/replay/resume")
async def replay_resume():
    await REP.resume()
    return {"ok": True}

@app.post("/replay/stop")
async def replay_stop():
    await REP.stop()
    return {"ok": True}

@app.post("/replay/seek")
async def replay_seek(idx: int = Query(..., ge=0)):
    await REP.seek(idx)
    return {"ok": True, "idx": REP.state.idx}

@app.post("/replay/speed")
async def replay_speed(speed: float = Query(...)):
    await REP.set_speed(speed)
    return {"ok": True, "speed": REP.state.speed}

@app.post("/replay/upload_zip")
async def replay_upload_zip(file: UploadFile = File(...)):
    if not file.filename.lower().endswith(".zip"):
        raise HTTPException(status_code=422, detail="expected .zip")
    blob = await file.read()
    CFG.record_dir.mkdir(parents=True, exist_ok=True)
    import_id = f"imported_{_now_ms()}"
    out_root = CFG.record_dir / import_id
    out_root.mkdir(parents=True, exist_ok=False)

    def _extract() -> str:
        with zipfile.ZipFile(io.BytesIO(blob), "r") as z:
            for m in z.infolist():
                name = m.filename.replace("\\", "/")
                if name.startswith("/") or ".." in name.split("/"):
                    continue
                z.extract(m, out_root)

        kids = [p for p in out_root.iterdir() if p.is_dir()]
        if len(kids) == 1:
            sd = kids[0]
            final = CFG.record_dir / sd.name
            if not final.exists():
                sd.rename(final)
                try:
                    out_root.rmdir()
                except Exception:
                    pass
                return final.name
        return import_id

    sid = await asyncio.to_thread(_extract)
    return {"ok": True, "session_id": sid}

@app.websocket("/ws/scan/{node_id}")
async def ws_scan(
    websocket: WebSocket,
    node_id: int,
    src: Literal["auto", "live", "replay"] = Query("auto")
):
    await websocket.accept()

    def resolve() -> Source:
        if src == "live":
            return "live"
        if src == "replay":
            return "replay"
        return "replay" if REP.state.active else "live"

    cur = resolve()
    q = HUB.register(node_id, cur)

    last = HUB.last.get((node_id, cur))
    if last:
        await websocket.send_bytes(last)

    try:
        while True:
            if src == "auto":
                new = resolve()
                if new != cur:
                    HUB.unregister(node_id, cur, q)
                    cur = new
                    q = HUB.register(node_id, cur)
                    last = HUB.last.get((node_id, cur))
                    if last:
                        await websocket.send_bytes(last)

            data = await q.get()
            await websocket.send_bytes(data)
    except WebSocketDisconnect:
        pass
    finally:
        HUB.unregister(node_id, cur, q)
