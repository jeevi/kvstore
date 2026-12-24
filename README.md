# kvstore

A small key-value store in Python with a write-ahead log and leader/follower replication. I built it to understand replication by breaking it myself, after reading the replication and partitioning chapters of *Designing Data-Intensive Applications*. It's not meant for real use.

## What it does

PUT, GET and DELETE on `/kv/{key}` over HTTP (FastAPI). The leader takes writes. Every write is appended to a log file and fsynced before it's applied to an in-memory dict and acknowledged. A follower copies the leader's log by polling it and answers reads from its own copy. A write sent to a follower gets a 403.

## Running it

```
pip install fastapi uvicorn requests pytest

# terminal 1
ROLE=leader WAL_PATH=leader.log uvicorn apis:app --port 8000

# terminal 2
ROLE=follower WAL_PATH=follower.log LEADER_URL=http://localhost:8000 uvicorn apis:app --port 8001
```

```
curl -X PUT localhost:8000/kv/a -H 'content-type: application/json' -d '{"value":"1"}'
curl localhost:8001/kv/a
```

Settings are environment variables:

- `ROLE`: `leader` or `follower` (default `leader`)
- `WAL_PATH`: where the log lives (default `wal.log`)
- `LEADER_URL`: the leader's address, for followers
- `SYNC`: set to `1` for synchronous replication (default `0`)
- `SYNC_TIMEOUT`: seconds the leader waits for the follower in sync mode (default `2`)

## How it works

**The log.** Each line is a CRC32, a tab, then JSON with a sequence number, the operation, the key and the value. On startup the log is replayed into the dict. If the last line is damaged (a write cut off by a crash), it gets chopped off and startup carries on, since that write was never acknowledged. A bad line with good lines after it raises an error instead, because a crash can't cause that.

**Replication.** The follower asks the leader for `GET /log?after=N`, where N is the last sequence number it has. It appends what comes back to its own log, keeping the leader's sequence numbers, and applies it. It skips entries it already has and raises if it sees a gap. The two log files end up byte for byte identical, which is how the tests check it.

**Sync mode.** The follower's next `/log?after=N` request tells the leader it has applied everything up to N, so I treat that as the ack. With `SYNC=1` the leader holds the response to a write until the follower has acked it. If that takes longer than `SYNC_TIMEOUT` the client gets a 503, but the write is already in the leader's log and applied. A client that retries could end up writing it twice, and I haven't done anything about that. In async mode the write returns right away, so a read from the follower just afterwards can be stale, and writes the follower hadn't copied yet are lost if the leader dies.

## Tests

`pytest test_replication.py` starts real leader and follower processes and checks catch-up from an empty log, live writes, deletes, the 403 on follower writes, a follower restart, and a leader restart. It takes about 10 seconds.

I haven't written tests for the log on its own yet (torn tail, corrupt line, kill -9 mid-write), or for sync mode. Those are next.

## Bugs I hit

- I took the log's lock in the endpoint and then called `append`, which takes the same lock. A plain `threading.Lock` isn't reentrant, so the first write hung forever.
- I computed the CRC over the line including its trailing newline, so every valid line failed the check on replay.
- I wrote `ROLE == 'FOLLOWER'` but started the process with `ROLE=follower`. The follower never started polling and nothing complained.
- I typed `while` where I meant `with` on the lock around the ack counter, which made `/log` spin forever. The replication tests caught it within a few seconds.

## What's missing

- No leader election. If the leader dies I'd restart the follower with `ROLE=leader` by hand.
- Only one follower. The leader tracks a single acked sequence number, and anyone who calls `/log?after=N` counts as an ack.
- The follower polls once a second when it's idle, so a sync write can take about that long. I haven't measured it yet.
- `/log` reads the log file from the top on every request, and the log is never compacted.
- On macOS `os.fsync` doesn't flush the drive's cache, so "durable" is weaker there than it sounds.
