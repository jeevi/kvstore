from fastapi import FastAPI, HTTPException
import uvicorn
from in_memory_store import InMemoryStore
from models import KeyValue
app = FastAPI()

store = InMemoryStore()

@app.get("/")
def read_root():
    return {"message": "Hello, World!"}

@app.put("/kv/{key}")
def put_kv(key: str, body: KeyValue):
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
    value = store.pop(key, None)
    if value is None:
        raise HTTPException(status_code=404, detail="Key not found")
    return {"message": "Key-value pair deleted successfully"}

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8000)