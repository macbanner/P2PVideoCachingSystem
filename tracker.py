#!/usr/bin/env python3

from flask import Flask, request, jsonify
import time, threading, argparse

app = Flask(__name__)

# ── State ────────────────────────────────────────────────────────────────────
peers  = {}   # peer_id -> {host, port, last_seen, videos:[]}
videos = {}   # video_id -> {name, size, total_chunks, sha256, chunk_hashes, seeders:[], created_at}
_lock  = threading.Lock()

PEER_TIMEOUT = 60   

# ── CORS ─────────────────────────────────────────────────────────────────────
@app.after_request
def cors(r):
    r.headers["Access-Control-Allow-Origin"]  = "*"
    r.headers["Access-Control-Allow-Methods"] = "GET,POST,OPTIONS"
    r.headers["Access-Control-Allow-Headers"] = "Content-Type"
    return r

@app.route("/api/<path:p>", methods=["OPTIONS"])
def preflight(p): return "", 200


def _cleanup():
    while True:
        time.sleep(15)
        now = time.time()
        with _lock:
            stale = [pid for pid, p in list(peers.items())
                     if now - p["last_seen"] > PEER_TIMEOUT]
            for pid in stale:
                for v in videos.values():
                    if pid in v["seeders"]:
                        v["seeders"].remove(pid)
                del peers[pid]
                print(f"[TRACKER] Removed stale peer: {pid}")

threading.Thread(target=_cleanup, daemon=True).start()

# ── Dashboard HTML ────────────────────────────────────────────────────────────
DASHBOARD = """<!DOCTYPE html>
<html lang="tr">
<head>
<meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>P2P Tracker Dashboard</title>
<style>
*{box-sizing:border-box;margin:0;padding:0}
body{background:#0f0f1a;color:#e2e8f0;font-family:'Segoe UI',system-ui,sans-serif;min-height:100vh}
header{background:#1a1a2e;border-bottom:2px solid #7c3aed;padding:1rem 2rem;display:flex;align-items:center;gap:1rem}
header h1{font-size:1.4rem;color:#a78bfa;letter-spacing:-.5px}
.live{background:#7c3aed;color:#fff;padding:.2rem .7rem;border-radius:999px;font-size:.72rem;font-weight:600;margin-left:auto;animation:pulse 2s infinite}
@keyframes pulse{0%,100%{opacity:1}50%{opacity:.6}}
.ts{color:#64748b;font-size:.75rem;margin-top:.15rem}
.container{padding:1.5rem 2rem;max-width:1200px;margin:0 auto}
.stats{display:grid;grid-template-columns:repeat(auto-fit,minmax(180px,1fr));gap:1rem;margin-bottom:1.5rem}
.card{background:#1e1e2e;border:1px solid #2d2d42;border-radius:.75rem;padding:1.25rem}
.card .val{font-size:2.2rem;font-weight:700;color:#a78bfa}
.card .lbl{color:#94a3b8;font-size:.8rem;margin-top:.2rem}
.section{margin-bottom:1.5rem}
.section h2{font-size:1rem;color:#a78bfa;margin-bottom:.75rem;border-bottom:1px solid #2d2d42;padding-bottom:.4rem}
.tbl-wrap{background:#13131f;border:1px solid #2d2d42;border-radius:.75rem;overflow:hidden}
table{width:100%;border-collapse:collapse}
th{text-align:left;padding:.6rem 1rem;color:#64748b;font-size:.72rem;text-transform:uppercase;letter-spacing:.06em;border-bottom:1px solid #2d2d42}
td{padding:.65rem 1rem;border-bottom:1px solid #1a1a2a;font-size:.82rem;vertical-align:middle}
tr:last-child td{border-bottom:none}
tr:hover td{background:#1e1e2e}
.dot{width:8px;height:8px;border-radius:50%;display:inline-block;margin-right:.4rem;background:#10b981;box-shadow:0 0 6px #10b981}
.mono{font-family:monospace;font-size:.78rem;color:#94a3b8}
.pill{padding:.15rem .5rem;border-radius:999px;font-size:.72rem;font-weight:500}
.pill-g{background:#064e3b;color:#10b981}
.pill-b{background:#1e3a5f;color:#60a5fa}
.empty{text-align:center;color:#374151;padding:2rem;font-size:.85rem}
#updated{color:#4b5563;font-size:.72rem;margin-top:.25rem}
</style>
</head>
<body>
<header>
  <span style="font-size:1.8rem">🎬</span>
  <div><h1>P2P Video Tracker</h1><div id="updated">Bekleniyor...</div></div>
  <span class="live">● LIVE</span>
</header>
<div class="container">
  <div class="stats">
    <div class="card"><div class="val" id="s-peers">—</div><div class="lbl">Aktif Peer</div></div>
    <div class="card"><div class="val" id="s-videos">—</div><div class="lbl">İndeksli Video</div></div>
    <div class="card"><div class="val" id="s-seed">—</div><div class="lbl">Toplam Seeder</div></div>
  </div>
  <div class="section">
    <h2>🖥️ Aktif Peerler</h2>
    <div class="tbl-wrap"><table>
      <thead><tr><th>Durum</th><th>Peer ID</th><th>Adres</th><th>Videolar</th><th>Son Görülme</th></tr></thead>
      <tbody id="tb-peers"></tbody>
    </table></div>
  </div>
  <div class="section">
    <h2>🎥 İndeksli Videolar</h2>
    <div class="tbl-wrap"><table>
      <thead><tr><th>Dosya Adı</th><th>Boyut</th><th>Chunk</th><th>Seeder</th><th>SHA-256</th></tr></thead>
      <tbody id="tb-videos"></tbody>
    </table></div>
  </div>
</div>
<script>
function fmt(b){if(b<1024)return b+' B';if(b<1048576)return(b/1024).toFixed(1)+' KB';if(b<1073741824)return(b/1048576).toFixed(1)+' MB';return(b/1073741824).toFixed(2)+' GB'}
function ago(ts){const d=Date.now()/1000-ts;if(d<5)return'şimdi';if(d<60)return Math.floor(d)+'s önce';return Math.floor(d/60)+'dk önce'}
async function refresh(){
  try{
    const [pr,vr]=await Promise.all([fetch('/api/peers').then(r=>r.json()),fetch('/api/videos').then(r=>r.json())]);
    const pids=Object.keys(pr);
    const vids=Object.entries(vr);
    document.getElementById('s-peers').textContent=pids.length;
    document.getElementById('s-videos').textContent=vids.length;
    document.getElementById('s-seed').textContent=vids.reduce((a,[,v])=>a+v.seeder_count,0);
    const pt=document.getElementById('tb-peers');
    pt.innerHTML=pids.length?pids.map(id=>{const p=pr[id];return`<tr>
      <td><span class="dot"></span>Online</td>
      <td><span class="mono">${id}</span></td>
      <td><span class="mono">${p.host}:${p.port}</span></td>
      <td><span class="pill pill-b">${(p.videos||[]).length} video</span></td>
      <td>${ago(p.last_seen)}</td></tr>`}).join(''):'<tr><td colspan="5" class="empty">Bağlı peer yok</td></tr>';
    const vt=document.getElementById('tb-videos');
    vt.innerHTML=vids.length?vids.map(([vid,v])=>`<tr>
      <td>${v.name}</td><td>${fmt(v.size)}</td><td>${v.total_chunks}</td>
      <td><span class="pill pill-g">${v.seeder_count} seeder</span></td>
      <td><span class="mono">${v.sha256.slice(0,20)}…</span></td></tr>`).join(''):'<tr><td colspan="5" class="empty">Video yok</td></tr>';
    document.getElementById('updated').textContent='Güncellendi: '+new Date().toLocaleTimeString('tr-TR');
  }catch(e){document.getElementById('updated').textContent='Bağlantı hatası: '+e.message}
}
refresh();setInterval(refresh,3000);
</script>
</body></html>"""

# ── API Routes ────────────────────────────────────────────────────────────────
@app.route("/")
def dashboard(): return DASHBOARD

@app.route("/api/register", methods=["POST"])
def register():
    d = request.json
    with _lock:
        peers[d["peer_id"]] = {
            "host": d["host"], "port": d["port"],
            "last_seen": time.time(), "videos": []
        }
    print(f"[TRACKER] Peer kayıt: {d['peer_id']} @ {d['host']}:{d['port']}")
    return jsonify({"status": "ok"})

@app.route("/api/heartbeat", methods=["POST"])
def heartbeat():
    d = request.json
    with _lock:
        if d["peer_id"] in peers:
            peers[d["peer_id"]]["last_seen"] = time.time()
    return jsonify({"status": "ok"})

@app.route("/api/announce", methods=["POST"])
def announce():
    d = request.json
    vid, pid = d["video_id"], d["peer_id"]
    with _lock:
        if vid not in videos:
            videos[vid] = {
                "name": d["name"], "size": d["size"],
                "total_chunks": d["total_chunks"],
                "sha256": d["sha256"], "chunk_hashes": d["chunk_hashes"],
                "seeders": [], "created_at": time.time()
            }
        if pid not in videos[vid]["seeders"]:
            videos[vid]["seeders"].append(pid)
        if pid in peers and vid not in peers[pid]["videos"]:
            peers[pid]["videos"].append(vid)
    print(f"[TRACKER] {pid} announce: {d['name']} ({vid})")
    return jsonify({"status": "ok", "video_id": vid})

@app.route("/api/find/<video_id>")
def find_video(video_id):
    with _lock:
        if video_id not in videos:
            return jsonify({"error": "not found"}), 404
        v = videos[video_id]
        seeders = [
            {"peer_id": pid, "host": peers[pid]["host"], "port": peers[pid]["port"]}
            for pid in v["seeders"] if pid in peers
        ]
        return jsonify({
            "video_id": video_id, "name": v["name"], "size": v["size"],
            "total_chunks": v["total_chunks"], "sha256": v["sha256"],
            "chunk_hashes": v["chunk_hashes"], "seeders": seeders
        })

@app.route("/api/videos")
def list_videos():
    with _lock:
        return jsonify({
            vid: {**{k: v[k] for k in ("name","size","total_chunks","sha256","created_at")},
                  "seeder_count": len(v["seeders"]), "seeders": v["seeders"]}
            for vid, v in videos.items()
        })

@app.route("/api/peers")
def list_peers():
    with _lock:
        return jsonify({pid: dict(p) for pid, p in peers.items()})

# ── Entry Point ───────────────────────────────────────────────────────────────
if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="P2P Video Share — Tracker")
    parser.add_argument("--port", type=int, default=5000)
    parser.add_argument("--host", default="0.0.0.0")
    args = parser.parse_args()
    print(f"[TRACKER] Başlatılıyor → http://{args.host}:{args.port}")
    app.run(host=args.host, port=args.port, debug=False, threaded=True)
