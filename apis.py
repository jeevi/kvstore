from fastapi import FastAPI, HTTPException
import uvicorn
from in_memory_store import InMemoryStore
from models import KeyValue
from wal import WAL
from threading import Lock
import os, time, threading
import requests

app = FastAPI()
ROLE = os.getenv("ROLE", "leader")
WAL_PATH = os.environ.get("WAL_PATH", "wal.log")
LEADER_URL = os.getenv("LEADER_URL")

store = InMemoryStore()
wal = WAL(WAL_PATH)
wal_lock = Lock()

def apply(entry):
    if entry["op"] == "put":
        store.set(entry["key"], entry["value"])
    elif entry["op"] == "delete":
        store.pop(entry["key"], None)

def recover():
    for entry in wal.replay():
        apply(entry)

recover()

def follow():
    while True:
        try:
            req = requests.get(
                f'{LEADER_URL}/log', params = {'after': wal.seq, 'limit': 100}, timeout=2)
            entries = req.json()
        except requests.RequestException:
            time.sleep(1)                     # leader down: keep trying
            continue
        for entry in entries:
            with wal_lock:
                if wal.append_replicated(entry):
                    apply(entry)
        if not entries:
            time.sleep(0.1)


if ROLE == 'follower':
    threading.Thread(target=follow, daemon=True).start()

@app.get("/")
def read_root():
    return {"message": "Hello, World!"}

@app.put("/kv/{key}")
def put_kv(key: str, body: KeyValue):
    if ROLE != "leader":
        raise HTTPException(status_code=403, detail="Not allowed to write on non-leader")
    with wal_lock:
        wal.append("put", key, body.value)
        store.set(key, body.value)
        return {"message": "Key-value pair stored successfully"}

@app.get("/kv/{key}")
def get_kv(key: str):
    value = store.get(key)
    if value is None:
        raise HTTPException(status_code=404, detail="Key not found")
    return value

@app.delete("/kv/{key}")
def delete_kv(key: str):
    if ROLE != "leader":
        raise HTTPException(status_code=403, detail="Not allowed to write on non-leader")
    with wal_lock:
        value = store.get(key)
        if value is None:
            raise HTTPException(status_code=404, detail="Key not found")
        wal.append("delete", key)
        store.pop(key, None)
        return {"message": "Key-value pair deleted successfully"}

@app.get("/log")
def get_log(after: int = 0, limit: int = 100):
    return wal.read_after(after, limit)
