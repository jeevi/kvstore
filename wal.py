import json, os, threading, zlib

class WAL:
    def __init__(self, path):
        self.path = path
        self.read_lock = threading.Lock()
        self.write_lock = threading.Lock()
        self.seq = 0
        open(self.path, "ab").close()

    def _write(self, entry):
        payload = json.dumps(entry)
        crc = zlib.crc32(payload.encode())
        with open(self.path, "a") as f:
            f.write(f"{crc}\t{payload}\n")
            f.flush()
            os.fsync(f.fileno())

    def append(self, op, key, value=None):
        with self.write_lock:
            self.seq += 1
            entry = {"seq": self.seq, "op": op, "key": key, "value": value}
            self._write(entry)
            return self.seq

    def append_replicated(self, entry):
        with self.write_lock:
            if entry['seq'] <= self.seq:
                return # already have it.
            if entry['seq'] != self.seq + 1:
                raise ValueError(f"got {entry['seq']}, but needed {self.seq}")
            self._write(entry)
            self.seq = entry['seq']
            return True

    def _parse(self, line: bytes):
        if not line.endswith(b"\n"):
            return None
        try:
            crc, payload = line[:-1].decode().split("\t", 1)
            if zlib.crc32(payload.encode()) != int(crc):
                return None
            return json.loads(payload)
        except ValueError:
            return None

    def replay(self):
        with self.read_lock:
            entries, good_end = [], 0
            with open(self.path, "rb") as f:
                while line := f.readline():
                    entry = self._parse(line)
                    if entry is None:
                        if f.read().strip():
                            raise ValueError(f"WAL corrupted at byte {good_end}")
                        break
                    entries.append(entry)
                    good_end += len(line)
                    self.seq = entry["seq"]
            if good_end < os.path.getsize(self.path):
                with open(self.path, "r+b") as f:
                    f.truncate(good_end)
                    f.flush()
                    os.fsync(f.fileno())
            return entries

    def read_after(self, seq, limit=100):
        out = []
        with open(self.path, "rb") as f:
            for line in f:
                entry = self._parse(line)
                if entry is None:
                    break
                if entry["seq"] > seq:
                    out.append(entry)
                    if len(out) >= limit:
                        break
        return out
