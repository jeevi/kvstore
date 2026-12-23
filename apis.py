from fastapi import FastAPI, HTTPException
import uvicorn
from in_memory_store import InMemoryStore
from models import KeyValue
from wal import WAL
from threading import Lock
import os

app = FastAPI()
ROLE = os.getenv("ROLE", "leader")
WAL_PATH = os.environ.get("WAL_PATH", "wal.log")

store = InMemoryStore()
wal = WAL(WAL_PATH)
wal_lock = Lock()

def recover():
    for entry in wal.replay():
        if entry["op"] == "put":
            store.set(entry["key"], entry["value"])
        elif entry["op"] == "delete":
            store.pop(entry["key"], None)

recover()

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
        value = store.pop(key, None)
        if value is None:
            raise HTTPException(status_code=404, detail="Key not found")
        wal.append("delete", key)
        return {"message": "Key-value pair deleted successfully"}

@app.get("/log")
def get_log(after: int = 0, limit: int = 100):
    return wal.read_after(after, limit)
