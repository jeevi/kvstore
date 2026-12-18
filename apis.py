from fastapi import FastAPI, HTTPException
import uvicorn
from in_memory_store import InMemoryStore
from models import KeyValue
from wal import WAL
app = FastAPI()

store = InMemoryStore()
wal = WAL("wal.log")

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
    store.set(key, body.value)
    wal.append("put", key, body.value)
    return {"message": "Key-value pair stored successfully"}

@app.get("/kv/{key}")
def get_kv(key: str):
    value = store.get(key)
    if value is None:
        raise HTTPException(status_code=404, detail="Key not found")
    return value

@app.delete("/kv/{key}")
def delete_kv(key: str):
    value = store.pop(key, None)
    if value is None:
        raise HTTPException(status_code=404, detail="Key not found")
    wal.append("delete", key)
    return {"message": "Key-value pair deleted successfully"}

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8000)