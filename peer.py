#!/usr/bin/env python3

import os, hashlib, threading, time, argparse, uuid
from pathlib import Path
from flask import Flask, request, jsonify, send_file, abort
import requests as req

app   = Flask(__name__)
cfg   = {}          # filled at startup
lock  = threading.Lock()

CHUNK_SIZE   = 512 * 1024   # 512 KB
MAX_PARALLEL = 8             

local_videos = {}   # video_id -> metadata (seedlenenler)
downloads    = {}   # video_id -> download progress dict

# ── CORS ─────────────────────────────────────────────────────────────────────
@app.after_request
def cors(r):
    r.headers["Access-Control-Allow-Origin"]  = "*"
    r.headers["Access-Control-Allow-Methods"] = "GET,POST,OPTIONS"
    r.headers["Access-Control-Allow-Headers"] = "Content-Type"
    return r

@app.route("/api/<path:p>", methods=["OPTIONS"])
def preflight(p): return "", 200

# ── Storage helpers ───────────────────────────────────────────────────────────
def chunks_dir(video_id):
    p = Path(cfg["data"]) / "chunks" / video_id
    p.mkdir(parents=True, exist_ok=True)
    return p

def videos_dir():
    p = Path(cfg["data"]) / "videos"
    p.mkdir(parents=True, exist_ok=True)
    return p

def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()

def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while chunk := f.read(8192):
            h.update(chunk)
    return h.hexdigest()

def chunk_file(src: Path, video_id: str):
    """Split file into 512KB chunks, store & return (count, [hashes])."""
    cd = chunks_dir(video_id)
    hashes, idx = [], 0
    with open(src, "rb") as f:
        while data := f.read(CHUNK_SIZE):
            h = sha256_bytes(data)
            hashes.append(h)
            (cd / f"{idx}.chunk").write_bytes(data)
            idx += 1
    return idx, hashes

def assemble(video_id: str, total: int, out: Path):
    cd = chunks_dir(video_id)
    with open(out, "wb") as f:
        for i in range(total):
            f.write((cd / f"{i}.chunk").read_bytes())

# ── Tracker communication ─────────────────────────────────────────────────────
def tracker_register():
    try:
        r = req.post(f"{cfg['tracker']}/api/register",
                     json={"peer_id": cfg["peer_id"],
                           "host": cfg["host"], "port": cfg["port"]},
                     timeout=5)
        if r.status_code == 200:
            print(f"[PEER] Tracker'a kayıt: {cfg['peer_id']}")
    except Exception as e:
        print(f"[PEER] Tracker'a bağlanılamadı: {e}")

def heartbeat_loop():
    while True:
        time.sleep(15)
        try:
            req.post(f"{cfg['tracker']}/api/heartbeat",
                     json={"peer_id": cfg["peer_id"]}, timeout=5)
        except Exception:
            pass

def tracker_announce(video_id, meta):
    try:
        req.post(f"{cfg['tracker']}/api/announce",
                 json={"peer_id": cfg["peer_id"], "video_id": video_id, **meta},
                 timeout=5)
    except Exception as e:
        print(f"[PEER] Announce hatası: {e}")


def download_worker(video_id: str):
    with lock:
        downloads[video_id] = {"status": "starting", "done": 0, "total": 0, "failed": 0}

   
    try:
        r = req.get(f"{cfg['tracker']}/api/find/{video_id}", timeout=10)
        if r.status_code != 200:
            _dl_err(video_id, "Tracker'da video bulunamadı"); return
        info = r.json()
    except Exception as e:
        _dl_err(video_id, str(e)); return

    
    seeders = [s for s in info["seeders"] if s["peer_id"] != cfg["peer_id"]]
    if not seeders:
        _dl_err(video_id, "Seeder bulunamadı"); return

    total      = info["total_chunks"]
    c_hashes   = info["chunk_hashes"]

    with lock:
        downloads[video_id].update({
            "status": "downloading", "total": total,
            "done": 0, "failed": 0,
            "name": info["name"], "size": info["size"],
            "sha256": info["sha256"], "seeders": [s["peer_id"] for s in seeders]
        })

    cd  = chunks_dir(video_id)
    sem = threading.Semaphore(MAX_PARALLEL)
    dl_lock = threading.Lock()

    def fetch_chunk(idx, seeder):
        url = f"http://{seeder['host']}:{seeder['port']}/api/chunk/{video_id}/{idx}"
        with sem:
            try:
                resp = req.get(url, timeout=30)
                if resp.status_code != 200:
                    raise ValueError(f"HTTP {resp.status_code}")
                data = resp.content
                actual = sha256_bytes(data)
                if actual != c_hashes[idx]:
                    raise ValueError(f"Chunk {idx} hash uyuşmazlığı!")
                (cd / f"{idx}.chunk").write_bytes(data)
                with dl_lock:
                    downloads[video_id]["done"] += 1
                print(f"[PEER] Chunk {idx}/{total-1} OK  ({seeder['peer_id']})")
            except Exception as e:
                print(f"[PEER] Chunk {idx} HATA: {e}")
                with dl_lock:
                    downloads[video_id]["failed"] += 1

    # seederlar arası chunkları round robin'e göre dağıtır ve paralel indirir
    threads = [threading.Thread(target=fetch_chunk,
                                args=(i, seeders[i % len(seeders)]), daemon=True)
               for i in range(total)]
    for t in threads: t.start()
    for t in threads: t.join()

    with lock:
        failed = downloads[video_id]["failed"]

    if failed:
        _dl_err(video_id, f"{failed} chunk indirilemedi"); return

    # birleştir ve doğrula
    with lock:
        downloads[video_id]["status"] = "verifying"

    out = videos_dir() / info["name"]
    assemble(video_id, total, out)
    actual_sha = sha256_file(out)

    if actual_sha != info["sha256"]:
        out.unlink(missing_ok=True)
        _dl_err(video_id, "Dosya SHA-256 doğrulaması başarısız!"); return

    # 5. seed
    meta = {
        "name": info["name"], "size": info["size"],
        "total_chunks": total, "sha256": info["sha256"],
        "chunk_hashes": c_hashes, "path": str(out)
    }
    with lock:
        local_videos[video_id] = meta
        downloads[video_id]["status"] = "complete"

    tracker_announce(video_id, meta)
    print(f"[PEER] İndirme tamamlandı: {info['name']} — SHA-256 ✓")

def _dl_err(video_id, msg):
    with lock:
        downloads[video_id] = {"status": "error", "error": msg}
    print(f"[PEER] Hata ({video_id}): {msg}")

# ── API Endpoints ─────────────────────────────────────────────────────────────
@app.route("/api/info")
def peer_info():
    return jsonify({
        "peer_id": cfg["peer_id"], "host": cfg["host"],
        "port": cfg["port"], "tracker": cfg["tracker"]
    })

@app.route("/api/chunk/<video_id>/<int:idx>")
def serve_chunk(video_id, idx):
    p = chunks_dir(video_id) / f"{idx}.chunk"
    if not p.exists(): abort(404)
    return send_file(p, mimetype="application/octet-stream")

@app.route("/api/upload", methods=["POST"])
def upload():
    if "file" not in request.files:
        return jsonify({"error": "Dosya eksik"}), 400
    f    = request.files["file"]
    data = f.read()
    name = f.filename

    video_id  = sha256_bytes(data)[:16]
    file_sha  = sha256_bytes(data)
    out_path  = videos_dir() / name
    out_path.write_bytes(data)

    total, c_hashes = chunk_file(out_path, video_id)
    meta = {
        "name": name, "size": len(data),
        "total_chunks": total, "sha256": file_sha,
        "chunk_hashes": c_hashes, "path": str(out_path)
    }
    with lock:
        local_videos[video_id] = meta

    tracker_announce(video_id, meta)
    print(f"[PEER] Yüklendi: {name} → {total} chunk, video_id={video_id}")
    return jsonify({"status": "ok", "video_id": video_id,
                    "chunks": total, "sha256": file_sha})

@app.route("/api/download/<video_id>", methods=["POST"])
def start_download(video_id):
    with lock:
        if video_id in local_videos:
            return jsonify({"status": "already_have"})
        if video_id in downloads and downloads[video_id].get("status") == "downloading":
            return jsonify({"status": "already_downloading"})
    threading.Thread(target=download_worker, args=(video_id,), daemon=True).start()
    return jsonify({"status": "started"})

@app.route("/api/status/<video_id>")
def dl_status(video_id):
    with lock:
        if video_id in local_videos:
            return jsonify({"status": "seeding", **local_videos[video_id]})
        if video_id in downloads:
            return jsonify(downloads[video_id])
    return jsonify({"status": "not_found"}), 404

@app.route("/api/local_videos")
def get_local():
    with lock:
        return jsonify(local_videos)

@app.route("/api/tracker_videos")
def tracker_videos():
    try:
        r = req.get(f"{cfg['tracker']}/api/videos", timeout=5)
        return jsonify(r.json())
    except Exception as e:
        return jsonify({"error": str(e)}), 503

@app.route("/video/<video_id>")
def stream_video(video_id):
    with lock:
        if video_id not in local_videos:
            abort(404)
        path = local_videos[video_id]["path"]
    return send_file(path, mimetype="video/mp4", conditional=True)

# ── Peer Web UI ───────────────────────────────────────────────────────────────
PEER_UI = """<!DOCTYPE html>
<html lang="tr">
<head>
<meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>P2P Peer Node</title>
<style>
*{box-sizing:border-box;margin:0;padding:0}
body{background:#0f0f1a;color:#e2e8f0;font-family:'Segoe UI',system-ui,sans-serif;min-height:100vh}
header{background:#1a1a2e;border-bottom:2px solid #0ea5e9;padding:1rem 2rem;display:flex;align-items:center;gap:1rem}
header h1{font-size:1.3rem;color:#7dd3fc}
#pid{background:#0c4a6e;color:#7dd3fc;padding:.2rem .7rem;border-radius:999px;font-size:.72rem;font-family:monospace;margin-left:auto}
.ts{color:#64748b;font-size:.75rem;margin-top:.15rem}
.container{padding:1.5rem 2rem;max-width:1100px;margin:0 auto}
.section{margin-bottom:1.5rem}
.section h2{font-size:1rem;color:#7dd3fc;margin-bottom:.75rem;border-bottom:1px solid #1e3a5f;padding-bottom:.4rem;display:flex;align-items:center;gap:.5rem}
.tbl-wrap{background:#13131f;border:1px solid #1e293b;border-radius:.75rem;overflow:hidden}
table{width:100%;border-collapse:collapse}
th{text-align:left;padding:.6rem 1rem;color:#475569;font-size:.72rem;text-transform:uppercase;letter-spacing:.06em;border-bottom:1px solid #1e293b}
td{padding:.65rem 1rem;border-bottom:1px solid #0f172a;font-size:.82rem;vertical-align:middle}
tr:last-child td{border-bottom:none}
tr:hover td{background:#1e293b}
.mono{font-family:monospace;font-size:.76rem;color:#64748b}
.pill{padding:.15rem .5rem;border-radius:999px;font-size:.72rem;font-weight:500}
.pill-g{background:#064e3b;color:#10b981}.pill-b{background:#0c4a6e;color:#60a5fa}
.pill-r{background:#450a0a;color:#f87171}.pill-y{background:#451a03;color:#fb923c}
.empty{text-align:center;color:#1e293b;padding:2rem;font-size:.85rem}
.upload-area{border:2px dashed #1e293b;border-radius:.75rem;padding:1.5rem;text-align:center;background:#0d0d1a;transition:border-color .2s}
.upload-area:hover{border-color:#0ea5e9}
.upload-area input{display:none}
.upload-area label{cursor:pointer;color:#7dd3fc;font-size:.9rem}
.upload-area .hint{color:#475569;font-size:.75rem;margin-top:.5rem}
.btn{padding:.5rem 1.1rem;border-radius:.5rem;border:none;cursor:pointer;font-size:.82rem;font-weight:500;transition:opacity .15s}
.btn:hover{opacity:.85}.btn:disabled{opacity:.4;cursor:not-allowed}
.btn-blue{background:#0369a1;color:#fff}.btn-green{background:#065f46;color:#10b981}
.btn-sm{padding:.3rem .8rem;font-size:.75rem;border-radius:.4rem}
.prog-wrap{background:#0f172a;border-radius:999px;height:6px;overflow:hidden;margin-top:.4rem}
.prog-bar{height:100%;background:linear-gradient(90deg,#0ea5e9,#7dd3fc);border-radius:999px;transition:width .4s ease}
.prog-text{font-size:.72rem;color:#475569;margin-top:.25rem}
.hash-ok{color:#10b981;font-size:.72rem}.hash-err{color:#f87171;font-size:.72rem}
.dl-cell{min-width:160px}
#upload-status{margin-top:.75rem;font-size:.82rem;color:#7dd3fc;min-height:1.2rem}
video{width:100%;max-width:480px;border-radius:.5rem;border:1px solid #1e293b;margin-top:.5rem}
</style>
</head>
<body>
<header>
  <span style="font-size:1.8rem">🖥️</span>
  <div><h1>P2P Peer Node</h1><div class="ts" id="tracker-info">Tracker: yükleniyor...</div></div>
  <span id="pid">...</span>
</header>
<div class="container">

  <!-- Upload -->
  <div class="section">
    <h2>📤 Video Yükle &amp; Seed Et</h2>
    <div class="upload-area">
      <input type="file" id="file-input" accept="video/*,.mp4,.mkv,.avi,.mov,.webm">
      <label for="file-input">📁 Video seçmek için tıklayın</label>
      <div class="hint">MP4, MKV, AVI, MOV, WebM desteklenir</div>
      <div style="margin-top:1rem">
        <button class="btn btn-blue" id="upload-btn" onclick="uploadVideo()">⬆️ Yükle &amp; Seed Et</button>
      </div>
    </div>
    <div id="upload-status"></div>
  </div>

  <!-- My Videos -->
  <div class="section">
    <h2>✅ Seeding Ettiğim Videolar</h2>
    <div class="tbl-wrap"><table>
      <thead><tr><th>Dosya Adı</th><th>Boyut</th><th>Chunk</th><th>SHA-256</th><th>Oynat</th></tr></thead>
      <tbody id="tb-local"></tbody>
    </table></div>
  </div>

  <!-- Network Videos -->
  <div class="section">
    <h2>🌐 Ağdaki Tüm Videolar</h2>
    <div class="tbl-wrap"><table>
      <thead><tr><th>Dosya Adı</th><th>Boyut</th><th>Seeder</th><th>SHA-256</th><th>Durum / İndir</th></tr></thead>
      <tbody id="tb-net"></tbody>
    </table></div>
  </div>
</div>

<script>
const dlPollers = {};

function fmt(b){if(!b)return'—';if(b<1024)return b+' B';if(b<1048576)return(b/1024).toFixed(1)+' KB';if(b<1073741824)return(b/1048576).toFixed(1)+' MB';return(b/1073741824).toFixed(2)+' GB'}

async function loadInfo(){
  const i=await fetch('/api/info').then(r=>r.json());
  document.getElementById('pid').textContent=i.peer_id;
  document.getElementById('tracker-info').textContent='Tracker: '+i.tracker;
}

async function uploadVideo(){
  const fi=document.getElementById('file-input');
  if(!fi.files.length){alert('Önce bir video seçin!');return}
  const btn=document.getElementById('upload-btn');
  const st=document.getElementById('upload-status');
  btn.disabled=true; btn.textContent='⏳ Yükleniyor...'; st.textContent='';
  const fd=new FormData();
  fd.append('file',fi.files[0]);
  try{
    const r=await fetch('/api/upload',{method:'POST',body:fd});
    const d=await r.json();
    if(d.status==='ok'){
      st.innerHTML='✅ Yüklendi! <span class="hash-ok">SHA-256: '+d.sha256.slice(0,24)+'…</span> | '+d.chunks+' chunk';
      fi.value='';
      refreshLocal();refreshNet();
    }else{st.innerHTML='<span class="hash-err">Hata: '+(d.error||'bilinmeyen')+'</span>'}
  }catch(e){st.innerHTML='<span class="hash-err">Hata: '+e.message+'</span>'}
  btn.disabled=false; btn.textContent='⬆️ Yükle & Seed Et';
}

async function startDownload(vid, name){
  const r=await fetch('/api/download/'+vid,{method:'POST'});
  const d=await r.json();
  if(d.status==='already_have'){alert('Bu video zaten mevcut!');return}
  pollDownload(vid);
  refreshNet();
}

function pollDownload(vid){
  if(dlPollers[vid]) return;
  dlPollers[vid]=setInterval(async()=>{
    const r=await fetch('/api/status/'+vid);
    const d=await r.json();
    updateProgressRow(vid, d);
    if(d.status==='complete'||d.status==='error'||d.status==='hash_error'||d.status==='seeding'){
      clearInterval(dlPollers[vid]); delete dlPollers[vid];
      if(d.status==='complete'||d.status==='seeding'){refreshLocal();refreshNet();}
    }
  }, 500);
}

function updateProgressRow(vid, d){
  const cell=document.getElementById('dl-'+vid);
  if(!cell) return;
  if(d.status==='downloading'){
    const pct=d.total>0?Math.round(d.done/d.total*100):0;
    cell.innerHTML=`<div class="prog-wrap"><div class="prog-bar" style="width:${pct}%"></div></div>
      <div class="prog-text">${d.done}/${d.total} chunk — ${pct}%</div>`;
  }else if(d.status==='verifying'){
    cell.innerHTML='<div class="prog-text">🔐 SHA-256 doğrulanıyor...</div>';
  }else if(d.status==='complete'||d.status==='seeding'){
    cell.innerHTML='<span class="pill pill-g">✓ Tamamlandı &amp; Seeding</span>';
  }else if(d.status==='error'||d.status==='hash_error'){
    cell.innerHTML='<span class="pill pill-r">✗ Hata: '+(d.error||d.status)+'</span>';
  }else if(d.status==='starting'){
    cell.innerHTML='<span class="pill pill-y">⏳ Başlatılıyor...</span>';
  }
}

async function refreshLocal(){
  const data=await fetch('/api/local_videos').then(r=>r.json());
  const tbody=document.getElementById('tb-local');
  const entries=Object.entries(data);
  if(!entries.length){tbody.innerHTML='<tr><td colspan="5" class="empty">Henüz seeding ettiğin video yok</td></tr>';return}
  tbody.innerHTML=entries.map(([vid,v])=>`<tr>
    <td>${v.name}</td><td>${fmt(v.size)}</td><td>${v.total_chunks}</td>
    <td><span class="hash-ok mono">${v.sha256.slice(0,20)}…</span></td>
    <td><button class="btn btn-sm btn-green" onclick="playVideo('${vid}','${v.name}')">▶ Oynat</button></td>
  </tr>`).join('');
}

async function refreshNet(){
  let net={},local={};
  try{net=await fetch('/api/tracker_videos').then(r=>r.json());}catch{}
  try{local=await fetch('/api/local_videos').then(r=>r.json());}catch{}
  const tbody=document.getElementById('tb-net');
  const entries=Object.entries(net);
  if(!entries.length){tbody.innerHTML='<tr><td colspan="5" class="empty">Ağda video bulunamadı</td></tr>';return}
  tbody.innerHTML=entries.map(([vid,v])=>{
    const have=!!local[vid];
    const inDl=!!dlPollers[vid];
    let actionCell;
    if(have){
      actionCell='<span class="pill pill-g">✓ Seeding</span>';
    }else if(inDl){
      actionCell=`<div class="dl-cell" id="dl-${vid}"><div class="prog-text">⏳ Başlatılıyor...</div></div>`;
    }else{
      actionCell=`<div class="dl-cell" id="dl-${vid}"><button class="btn btn-sm btn-blue" onclick="startDownload('${vid}','${v.name}')">⬇ İndir</button></div>`;
    }
    return`<tr>
      <td>${v.name}</td><td>${fmt(v.size)}</td>
      <td><span class="pill pill-b">${v.seeder_count} seeder</span></td>
      <td><span class="mono">${v.sha256?v.sha256.slice(0,20)+'…':'—'}</span></td>
      <td>${actionCell}</td>
    </tr>`;
  }).join('');
}

let videoModal=null;
function playVideo(vid, name){
  if(videoModal){videoModal.remove();videoModal=null}
  const modal=document.createElement('div');
  modal.style.cssText='position:fixed;inset:0;background:rgba(0,0,0,.85);display:flex;flex-direction:column;align-items:center;justify-content:center;z-index:1000;gap:1rem;padding:1rem';
  modal.innerHTML=`<div style="color:#7dd3fc;font-weight:600">${name}</div>
    <video controls autoplay src="/video/${vid}" style="max-width:90vw;max-height:80vh;border-radius:.75rem;border:1px solid #0ea5e9"></video>
    <button onclick="this.closest('div').remove()" style="background:#1e293b;color:#94a3b8;border:none;padding:.5rem 1.5rem;border-radius:.5rem;cursor:pointer">✕ Kapat</button>`;
  document.body.appendChild(modal);
  videoModal=modal;
}

async function init(){
  await loadInfo();
  await Promise.all([refreshLocal(), refreshNet()]);
  setInterval(()=>Promise.all([refreshLocal(),refreshNet()]),5000);
}
init();
</script>
</body></html>"""

@app.route("/")
def index(): return PEER_UI

# ── Entry Point ───────────────────────────────────────────────────────────────
if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="P2P Video Share — Peer")
    parser.add_argument("--host",    required=True, help="Bu peer'in IP'si (diğerleri erişebilmeli)")
    parser.add_argument("--port",    type=int, default=6001)
    parser.add_argument("--tracker", required=True, help="Tracker URL, ör: http://192.168.1.10:5000")
    parser.add_argument("--data",    default="peer_data", help="Veri dizini")
    parser.add_argument("--id",      default=None, help="Özel peer ID (isteğe bağlı)")
    args = parser.parse_args()

    cfg.update({
        "peer_id": args.id or f"peer-{uuid.uuid4().hex[:6]}",
        "host":    args.host,
        "port":    args.port,
        "tracker": args.tracker.rstrip("/"),
        "data":    args.data,
    })

    Path(cfg["data"]).mkdir(exist_ok=True)
    (Path(cfg["data"]) / "videos").mkdir(exist_ok=True)
    (Path(cfg["data"]) / "chunks").mkdir(exist_ok=True)

    tracker_register()
    threading.Thread(target=heartbeat_loop, daemon=True).start()

    print(f"[PEER] {cfg['peer_id']} başlatılıyor → http://0.0.0.0:{cfg['port']}")
    print(f"[PEER] Tracker: {cfg['tracker']}")
    app.run(host="0.0.0.0", port=cfg["port"], debug=False, threaded=True)
