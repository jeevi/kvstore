import json, os, threading, zlib

class WAL:
    def __init__(self, path):
        self.path = path
        self.lock = threading.Lock()
        self.seq = 0
        open(self.path, "ab").close()

    def append(self, op, key, value=None):
        with self.lock:
            self.seq += 1
            entry = {"seq": self.seq, "op": op, "key": key, "value": value}
            payload = json.dumps(entry)
            crc = zlib.crc32(payload.encode())
            with open(self.path, "a") as f:
                f.write(f"{crc}\t{payload}\n")
                f.flush()
                os.fsync(f.fileno())
            return self.seq

    def replay(self):
        with open(self.path, "r") as f:
            for line in f:
                crc, payload = line.rstrip("\n").split("\t", 1)
                crc = int(crc)
                if zlib.crc32(payload.encode()) != crc:
                    raise ValueError("CRC mismatch")
                try:
                    payload = json.loads(payload.strip())
                except json.JSONDecodeError:
                    raise ValueError("Invalid JSON")
                yield payload
            self.seq = max(self.seq, payload["seq"])