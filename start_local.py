#!/usr/bin/env python3
"""
  Tracker  → http://localhost:5000
  Peer 1   → http://localhost:6001
  Peer 2   → http://localhost:6002
"""

import subprocess, sys, time, signal, os, tempfile

BASE_DIR    = os.path.dirname(os.path.abspath(__file__))
PEER1_DATA  = os.path.join(BASE_DIR, "peer1_data")
PEER2_DATA  = os.path.join(BASE_DIR, "peer2_data")

TRACKER_CMD = [sys.executable, "tracker.py", "--port", "5000"]
PEER1_CMD   = [sys.executable, "peer.py",
               "--host", "127.0.0.1", "--port", "6001",
               "--tracker", "http://127.0.0.1:5000",
               "--data", PEER1_DATA, "--id", "peer-1"]
PEER2_CMD   = [sys.executable, "peer.py",
               "--host", "127.0.0.1", "--port", "6002",
               "--tracker", "http://127.0.0.1:5000",
               "--data", PEER2_DATA, "--id", "peer-2"]

procs = []

def start(label, cmd, delay=0):
    if delay: time.sleep(delay)
    p = subprocess.Popen(cmd, cwd=os.path.dirname(os.path.abspath(__file__)))
    procs.append(p)
    print(f"  ✓ {label} başlatıldı (pid={p.pid})")
    return p

def stop_all(sig=None, frame=None):
    print("\n\nDurduruluyor...")
    for p in procs:
        p.terminate()
    for p in procs:
        p.wait()
    print("Tüm süreçler durduruldu.")
    sys.exit(0)

signal.signal(signal.SIGINT, stop_all)
signal.signal(signal.SIGTERM, stop_all)

print("=" * 50)
print("  P2P Video Share — Lokal Test")
print("=" * 50)
print()
print("Başlatılıyor...")

start("Tracker  → http://localhost:5000", TRACKER_CMD, delay=0)
time.sleep(1.5)
start("Peer 1   → http://localhost:6001", PEER1_CMD,   delay=0)
time.sleep(0.8)
start("Peer 2   → http://localhost:6002", PEER2_CMD,   delay=0)
time.sleep(1)

print()
print("=" * 50)
print("  Hazır! Tarayıcıda aç:")
print()
print("  Tracker  →  http://localhost:5000")
print("  Peer 1   →  http://localhost:6001")
print("  Peer 2   →  http://localhost:6002")
print()
print("  Durdurmak için: Ctrl+C")
print("=" * 50)


while True:
    for p in procs:
        if p.poll() is not None:
            print(f"[UYARI] Süreç {p.pid} kapandı.")
    time.sleep(5)
