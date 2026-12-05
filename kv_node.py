#!/usr/bin/env python3
import argparse
import bisect
import hashlib
import json
import os
import platform
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from collections import defaultdict
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

# метадані збірки (/version)
BUILD_VERSION = os.environ.get("BUILD_VERSION", "4.0.0")
BUILD_COMMIT = os.environ.get("BUILD_COMMIT", "local-dev")
BUILD_TIME = os.environ.get("BUILD_TIME", time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()))
START_TIME = time.time()


# consistent hash ring
class ConsistentHashRing:
    def __init__(self, virtual_nodes=100):
        self.virtual_nodes = virtual_nodes
        self.ring = {}
        self.sorted_keys = []
        self.shards = set()

    def _hash(self, key: str) -> int:
        return int(hashlib.md5(key.encode("utf-8")).hexdigest(), 16)

    def add_shard(self, shard_id: str):
        if shard_id in self.shards:
            return
        self.shards.add(shard_id)
        for i in range(self.virtual_nodes):
            vnode_key = f"{shard_id}#vnode{i}"
            h = self._hash(vnode_key)
            self.ring[h] = shard_id
            bisect.insort(self.sorted_keys, h)

    def get_shard_id(self, partition_key: str):
        if not self.sorted_keys:
            return None, None
        key_hash = self._hash(partition_key)
        idx = bisect.bisect_right(self.sorted_keys, key_hash)
        if idx == len(self.sorted_keys):
            idx = 0
        vnode_hash = self.sorted_keys[idx]
        shard_id = self.ring[vnode_hash]
        return shard_id, key_hash


# глобальний стан вузла
ROLE = "coordinator"
REPLICA_ROLE = "leader"
SHARD_ID = "shard-1"
NODE_ID = "coordinator-1"
DATA_DIR = os.path.expanduser("~")
LEADER_URL = None
RING = ConsistentHashRing(virtual_nodes=100)
STATE_LOCK = threading.RLock()

REPLICA_SETS = {}
QUORUM = {"N": 3, "W": 2, "R": 2}
TABLES = {}
# STORAGE: {table: {pk: {sk: {"value": any, "version": int, "lww_ts": float, "writer_id": str}}}}
STORAGE = {}

LAST_APPLIED_OFFSET = 0
SYNC_PAUSED = False # для контрольованої демонстрації лагу реплікації та алерту
RECOVERY_STATS = {
    "recovered_from_disk": False,
    "saved_offset_on_start": 0,
    "skipped_log_entries": 0,
    "caught_up_log_entries": 0,
    "current_offset": 0,
}

# стан фонового ребалансування на координаторі
REBALANCE_STATE = {
    "status": "idle",
    "target_shard": None,
    "scanned_keys": 0,
    "moved_keys": 0,
    "failed_keys": 0,
    "started_at": None,
    "finished_at": None,
    "history": [],
}

# здоров'я кластера та лаг реплікації, зібрані координатором у фоні
CLUSTER_MONITOR = {
    "replicas_up": {}, # (shard_id, node_id, replica_role) -> 0|1
    "lag_offsets": {}, # (shard_id, node_id) -> int
    "lag_seconds": {}, # (shard_id, node_id) -> float
    "shard_keys": {}, # shard_id -> int
}

# prometeus метрики
METRICS_LOCK = threading.Lock()
LATENCY_BUCKETS = [0.002, 0.005, 0.01, 0.02, 0.05, 0.1, 0.25, 0.5, 1.0]

REQ_COUNT = defaultdict(int) # (method, operation, status_code) -> int
ERR_COUNT = defaultdict(int) # (operation, status_code) -> int
HIST_BUCKETS = defaultdict(lambda: [0] * len(LATENCY_BUCKETS)) # operation -> list[int]
HIST_INF = defaultdict(int) # operation -> int
HIST_SUM = defaultdict(float) # operation -> float
HIST_COUNT = defaultdict(int) # operation -> int

LOCAL_LAG_OFFSETS = 0
LOCAL_LAG_SECONDS = 0.0


def record_metric(method: str, operation: str, status_code: int, duration_sec: float):
    with METRICS_LOCK:
        REQ_COUNT[(method, operation, str(status_code))] += 1
        if status_code >= 400:
            ERR_COUNT[(operation, str(status_code))] += 1
        b_list = HIST_BUCKETS[operation]
        for idx, bound in enumerate(LATENCY_BUCKETS):
            if duration_sec <= bound:
                b_list[idx] += 1
        HIST_INF[operation] += 1
        HIST_SUM[operation] += duration_sec
        HIST_COUNT[operation] += 1


def count_local_keys() -> int:
    with STATE_LOCK:
        total = 0
        for pk_map in STORAGE.values():
            for sk_map in pk_map.values():
                total += len(sk_map)
        return total


def format_prometheus_metrics() -> str:
    lines = []
    base_lbl = f'node_id="{NODE_ID}",role="{ROLE}",shard_id="{SHARD_ID if ROLE == "shard" else "coordinator"}"'

    lines.append("# HELP kv_http_requests_total Total HTTP requests processed")
    lines.append("# TYPE kv_http_requests_total counter")
    with METRICS_LOCK:
        for (method, op, code), cnt in REQ_COUNT.items():
            lines.append(
                f'kv_http_requests_total{{{base_lbl},method="{method}",operation="{op}",status="{code}"}} {cnt}'
            )

        lines.append("# HELP kv_http_errors_total Total HTTP 4xx/5xx errors")
        lines.append("# TYPE kv_http_errors_total counter")
        for (op, code), cnt in ERR_COUNT.items():
            lines.append(
                f'kv_http_errors_total{{{base_lbl},operation="{op}",status="{code}"}} {cnt}'
            )

        lines.append("# HELP kv_http_request_duration_seconds Request latency histogram")
        lines.append("# TYPE kv_http_request_duration_seconds histogram")
        for op, b_list in HIST_BUCKETS.items():
            for idx, bound in enumerate(LATENCY_BUCKETS):
                lines.append(
                    f'kv_http_request_duration_seconds_bucket{{{base_lbl},operation="{op}",le="{bound}"}} {b_list[idx]}'
                )
            lines.append(
                f'kv_http_request_duration_seconds_bucket{{{base_lbl},operation="{op}",le="+Inf"}} {HIST_INF[op]}'
            )
            lines.append(
                f'kv_http_request_duration_seconds_sum{{{base_lbl},operation="{op}"}} {HIST_SUM[op]:.6f}'
            )
            lines.append(
                f'kv_http_request_duration_seconds_count{{{base_lbl},operation="{op}"}} {HIST_COUNT[op]}'
            )

    lines.append("# HELP kv_node_uptime_seconds Node uptime in seconds")
    lines.append("# TYPE kv_node_uptime_seconds gauge")
    lines.append(f'kv_node_uptime_seconds{{{base_lbl}}} {time.time() - START_TIME:.2f}')

    lines.append("# HELP kv_keys_stored Number of keys stored on this node")
    lines.append("# TYPE kv_keys_stored gauge")
    lines.append(f'kv_keys_stored{{{base_lbl},replica_role="{REPLICA_ROLE}"}} {count_local_keys()}')

    if ROLE == "shard":
        lines.append("# HELP kv_wal_offset Last applied WAL offset")
        lines.append("# TYPE kv_wal_offset gauge")
        lines.append(f'kv_wal_offset{{{base_lbl},replica_role="{REPLICA_ROLE}"}} {LAST_APPLIED_OFFSET}')

        lines.append("# HELP kv_replication_lag_offsets Follower lag behind leader in WAL offsets")
        lines.append("# TYPE kv_replication_lag_offsets gauge")
        lines.append(f'kv_replication_lag_offsets{{{base_lbl},replica_role="{REPLICA_ROLE}"}} {LOCAL_LAG_OFFSETS}')

        lines.append("# HELP kv_replication_lag_seconds Follower replication lag in seconds")
        lines.append("# TYPE kv_replication_lag_seconds gauge")
        lines.append(f'kv_replication_lag_seconds{{{base_lbl},replica_role="{REPLICA_ROLE}"}} {LOCAL_LAG_SECONDS:.3f}')

    if ROLE == "coordinator":
        lines.append("# HELP kv_cluster_active_shards Number of logical shards on hash ring")
        lines.append("# TYPE kv_cluster_active_shards gauge")
        lines.append(f'kv_cluster_active_shards{{{base_lbl}}} {len(RING.shards)}')

        lines.append("# HELP kv_cluster_replica_up Health status of replica seen by coordinator (1=UP, 0=DOWN)")
        lines.append("# TYPE kv_cluster_replica_up gauge")
        for (sid, nid, rrole), val in list(CLUSTER_MONITOR["replicas_up"].items()):
            lines.append(f'kv_cluster_replica_up{{shard_id="{sid}",replica_id="{nid}",replica_role="{rrole}"}} {val}')

        lines.append("# HELP kv_cluster_replication_lag_offsets Replication lag in offsets seen by coordinator")
        lines.append("# TYPE kv_cluster_replication_lag_offsets gauge")
        for (sid, nid), val in list(CLUSTER_MONITOR["lag_offsets"].items()):
            lines.append(f'kv_cluster_replication_lag_offsets{{shard_id="{sid}",replica_id="{nid}"}} {val}')

        lines.append("# HELP kv_cluster_replication_lag_seconds Replication lag in seconds seen by coordinator")
        lines.append("# TYPE kv_cluster_replication_lag_seconds gauge")
        for (sid, nid), val in list(CLUSTER_MONITOR["lag_seconds"].items()):
            lines.append(f'kv_cluster_replication_lag_seconds{{shard_id="{sid}",replica_id="{nid}"}} {val:.3f}')

        lines.append("# HELP kv_cluster_shard_keys Number of keys stored on shard leader")
        lines.append("# TYPE kv_cluster_shard_keys gauge")
        for sid, val in list(CLUSTER_MONITOR["shard_keys"].items()):
            lines.append(f'kv_cluster_shard_keys{{shard_id="{sid}"}} {val}')

        lines.append("# HELP kv_rebalance_moved_keys Total keys moved in last/current rebalance")
        lines.append("# TYPE kv_rebalance_moved_keys gauge")
        lines.append(f'kv_rebalance_moved_keys{{{base_lbl}}} {REBALANCE_STATE["moved_keys"]}')

    return "\n".join(lines) + "\n"


# структуроване логування з trace id
def log_json(level: str, event: str, trace_id: str = None, **fields):
    record = {
        "ts": time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime()) + f".{int((time.time() % 1) * 1000):03d}Z",
        "level": level,
        "trace_id": trace_id or "-",
        "node_id": NODE_ID,
        "role": ROLE,
        "shard_id": SHARD_ID if ROLE == "shard" else "coordinator",
        "event": event,
    }
    record.update(fields)
    print(json.dumps(record, ensure_ascii=False), flush=True)


# допіміжні функції
def get_wal_path(shard_id: str) -> str:
    return os.path.join(DATA_DIR, f"wal_{shard_id}.jsonl")


def get_offset_path(node_id: str) -> str:
    return os.path.join(DATA_DIR, f"offset_{node_id}.json")


def get_state_path(node_id: str) -> str:
    return os.path.join(DATA_DIR, f"state_{node_id}.json")


def http_json_request(method: str, url: str, payload=None, timeout=2.5, trace_id: str = None):
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Content-Type": "application/json"}
    if trace_id:
        headers["X-Trace-Id"] = trace_id
    req = urllib.request.Request(url, data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        body = e.read().decode("utf-8")
        try:
            return e.code, json.loads(body)
        except Exception:
            return e.code, {"error": body}
    except Exception as e:
        return 503, {"error": f"Node unreachable: {str(e)}"}


# wal, checkpoint та lww
def save_replica_checkpoint():
    if ROLE != "shard":
        return
    with open(get_offset_path(NODE_ID), "w", encoding="utf-8") as f:
        json.dump({
            "node_id": NODE_ID,
            "shard_id": SHARD_ID,
            "replica_role": REPLICA_ROLE,
            "last_applied_offset": LAST_APPLIED_OFFSET,
            "timestamp": time.time(),
        }, f, ensure_ascii=False, indent=2)
    with open(get_state_path(NODE_ID), "w", encoding="utf-8") as f:
        json.dump({"tables": TABLES, "storage": STORAGE}, f, ensure_ascii=False)


def apply_wal_event_to_memory(event: dict) -> tuple:
    """
    Застосовує подію WAL з урахуванням Last-Write-Wins (LWW).
    Повертає (applied: bool, lww_info: dict).
    """
    global LAST_APPLIED_OFFSET
    with STATE_LOCK:
        offset = int(event["offset"])
        if offset <= LAST_APPLIED_OFFSET:
            return False, {"reason": "already_applied"}

        op = event.get("op")
        table = event.get("table")
        pk = event.get("pk")
        sk = event.get("sk") or "__default__"
        version = int(event.get("version", offset))
        lww_ts = float(event.get("lww_ts", event.get("timestamp", time.time())))
        writer_id = str(event.get("writer_id", event.get("leader_id", NODE_ID)))
        lww_info = {"conflict": False, "winner": "incoming", "incoming_ts": lww_ts}

        if op == "REGISTER_TABLE":
            TABLES[table] = event.get("schema", {})
            STORAGE.setdefault(table, {})
        elif op == "CREATE":
            val = event.get("value")
            STORAGE.setdefault(table, {}).setdefault(pk, {})
            existing = STORAGE[table][pk].get(sk)
            if existing is not None:
                cur_ts = float(existing.get("lww_ts", 0.0))
                cur_writer = str(existing.get("writer_id", ""))
                # порівняння кортежів (lww_ts, writer_id) для детермінованого LWW
                if (lww_ts, writer_id) < (cur_ts, cur_writer):
                    lww_info = {
                        "conflict": True,
                        "winner": "existing",
                        "existing_ts": cur_ts,
                        "incoming_ts": lww_ts,
                        "strategy": "Last-Write-Wins",
                    }
                else:
                    lww_info = {
                        "conflict": True,
                        "winner": "incoming",
                        "previous_ts": cur_ts,
                        "winning_ts": lww_ts,
                        "strategy": "Last-Write-Wins",
                    }
                    STORAGE[table][pk][sk] = {
                        "value": val,
                        "version": version,
                        "lww_ts": lww_ts,
                        "writer_id": writer_id,
                    }
            else:
                STORAGE[table][pk][sk] = {
                    "value": val,
                    "version": version,
                    "lww_ts": lww_ts,
                    "writer_id": writer_id,
                }
        elif op == "DELETE":
            if table in STORAGE and pk in STORAGE[table]:
                if event.get("sk"):
                    STORAGE[table][pk].pop(sk, None)
                    if not STORAGE[table][pk]:
                        del STORAGE[table][pk]
                else:
                    del STORAGE[table][pk]

        LAST_APPLIED_OFFSET = offset
        save_replica_checkpoint()
        return True, lww_info


def append_to_wal(op: str, table: str, pk: str = None, sk: str = None,
                  value=None, schema=None, lww_ts: float = None,
                  writer_id: str = None, trace_id: str = None) -> tuple:
    global LAST_APPLIED_OFFSET
    with STATE_LOCK:
        new_offset = LAST_APPLIED_OFFSET + 1
        now_ts = round(time.time(), 6)
        effective_ts = round(float(lww_ts), 6) if lww_ts is not None else now_ts
        event = {
            "offset": new_offset,
            "version": new_offset,
            "timestamp": now_ts,
            "lww_ts": effective_ts,
            "writer_id": writer_id or NODE_ID,
            "leader_id": NODE_ID,
            "shard_id": SHARD_ID,
            "trace_id": trace_id or "-",
            "op": op,
            "table": table,
            "pk": pk,
            "sk": sk,
            "value": value,
            "schema": schema,
        }
        with open(get_wal_path(SHARD_ID), "a", encoding="utf-8") as f:
            f.write(json.dumps(event, ensure_ascii=False) + "\n")
            f.flush()
        _, lww_info = apply_wal_event_to_memory(event)
        return event, lww_info


def read_wal_entries(from_offset: int = 0) -> tuple:
    wal_path = get_wal_path(SHARD_ID)
    if not os.path.exists(wal_path):
        return [], 0
    entries, skipped = [], 0
    with open(wal_path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            ev = json.loads(line)
            if int(ev["offset"]) <= from_offset:
                skipped += 1
            else:
                entries.append(ev)
    return entries, skipped


def sync_follower_from_log(trace_id: str = None) -> dict:
    global LOCAL_LAG_OFFSETS, LOCAL_LAG_SECONDS
    if SYNC_PAUSED:
        # оновлюємо реальний лаг навіть під час паузи, щоб метрика росла
        if LEADER_URL:
            st, resp = http_json_request("GET", f"{LEADER_URL}/wal?from_offset={LAST_APPLIED_OFFSET}", timeout=1.5)
            if st == 200:
                pending = resp.get("entries", [])
                LOCAL_LAG_OFFSETS = len(pending)
                if pending:
                    oldest_ts = float(pending[0].get("timestamp", time.time()))
                    LOCAL_LAG_SECONDS = max(0.0, time.time() - oldest_ts)
        return {
            "node_id": NODE_ID,
            "paused": True,
            "current_offset": LAST_APPLIED_OFFSET,
            "lag_offsets": LOCAL_LAG_OFFSETS,
            "lag_seconds": round(LOCAL_LAG_SECONDS, 3),
        }

    with STATE_LOCK:
        start_offset = LAST_APPLIED_OFFSET
        entries, skipped = read_wal_entries(from_offset=start_offset)
        if not entries and LEADER_URL and not os.path.exists(get_wal_path(SHARD_ID)):
            st, resp = http_json_request("GET", f"{LEADER_URL}/wal?from_offset={start_offset}", trace_id=trace_id)
            if st == 200:
                entries = resp.get("entries", [])
                skipped = resp.get("skipped_entries", 0)

        applied_count = 0
        for ev in entries:
            applied, _ = apply_wal_event_to_memory(ev)
            if applied:
                applied_count += 1
        LOCAL_LAG_OFFSETS = 0
        LOCAL_LAG_SECONDS = 0.0
        if applied_count > 0:
            log_json("INFO", "wal_sync_applied", trace_id=trace_id,
                     applied_entries=applied_count, current_offset=LAST_APPLIED_OFFSET)
        return {
            "node_id": NODE_ID,
            "previous_offset": start_offset,
            "skipped_entries": skipped,
            "applied_entries": applied_count,
            "current_offset": LAST_APPLIED_OFFSET,
        }


def initialize_node_state_on_startup():
    global LAST_APPLIED_OFFSET, TABLES, STORAGE, RECOVERY_STATS
    if ROLE != "shard":
        return
    offset_file = get_offset_path(NODE_ID)
    state_file = get_state_path(NODE_ID)
    saved_offset = 0
    if os.path.exists(offset_file) and os.path.exists(state_file):
        try:
            with open(offset_file, "r", encoding="utf-8") as f:
                saved_offset = int(json.load(f).get("last_applied_offset", 0))
            with open(state_file, "r", encoding="utf-8") as f:
                st = json.load(f)
                TABLES = st.get("tables", {})
                STORAGE = st.get("storage", {})
            LAST_APPLIED_OFFSET = saved_offset
            RECOVERY_STATS["recovered_from_disk"] = True
        except Exception as e:
            log_json("ERROR", "recovery_read_failed", error=str(e))
    RECOVERY_STATS["saved_offset_on_start"] = saved_offset
    sync_res = sync_follower_from_log()
    RECOVERY_STATS["skipped_log_entries"] = sync_res.get("skipped_entries", 0)
    RECOVERY_STATS["caught_up_log_entries"] = sync_res.get("applied_entries", 0)
    RECOVERY_STATS["current_offset"] = LAST_APPLIED_OFFSET
    log_json("INFO", "node_recovered", **RECOVERY_STATS)


def follower_background_worker():
    while True:
        try:
            if ROLE == "shard" and REPLICA_ROLE == "follower":
                sync_follower_from_log()
        except Exception:
            pass
        time.sleep(0.5)


def coordinator_monitor_worker():
    """Фоновий моніторинг здоров'я реплік, лагу реплікації та кількості ключів по шардах."""
    while True:
        try:
            if ROLE == "coordinator":
                for sid, rset in list(REPLICA_SETS.items()):
                    leader_offset = 0
                    leader_url = rset.get("leader")
                    if leader_url:
                        st, h = http_json_request("GET", f"{leader_url}/health", timeout=1.2)
                        if st == 200:
                            leader_offset = int(h.get("last_applied_offset", 0))
                            CLUSTER_MONITOR["shard_keys"][sid] = int(h.get("keys_stored", 0))

                    for nid, info in list(rset.get("replicas", {}).items()):
                        st, h = http_json_request("GET", f"{info['url']}/health", timeout=1.2)
                        is_up = 1 if st == 200 else 0
                        CLUSTER_MONITOR["replicas_up"][(sid, nid, info["role"])] = is_up
                        if info["role"] == "follower":
                            if is_up:
                                f_off = int(h.get("last_applied_offset", 0))
                                lag_off = max(0, leader_offset - f_off)
                                lag_sec = float(h.get("replication_lag_seconds", 0.0))
                                CLUSTER_MONITOR["lag_offsets"][(sid, nid)] = lag_off
                                CLUSTER_MONITOR["lag_seconds"][(sid, nid)] = lag_sec
                            else:
                                CLUSTER_MONITOR["lag_offsets"][(sid, nid)] = max(1, leader_offset)
        except Exception:
            pass
        time.sleep(2.0)


# фонове ребалансування (extended #3)
def background_rebalance_cluster(old_shard_leaders: dict, new_shard_id: str, new_leader_url: str, trace_id: str):
    """Асинхронна міграція ключів у фоні при додаванні нового шарда без блокування API."""
    REBALANCE_STATE.update({
        "status": "running",
        "target_shard": new_shard_id,
        "scanned_keys": 0,
        "moved_keys": 0,
        "failed_keys": 0,
        "started_at": round(time.time(), 3),
        "finished_at": None,
    })
    log_json("INFO", "rebalance_started", trace_id=trace_id,
             target_shard=new_shard_id, source_shards=list(old_shard_leaders.keys()))

    for s_id, s_url in old_shard_leaders.items():
        if s_id == new_shard_id or not s_url:
            continue
        st, dump = http_json_request("GET", f"{s_url}/internal/dump", timeout=5.0, trace_id=trace_id)
        if st != 200:
            continue
        shard_storage = dump.get("storage", {})
        for t_name, pk_map in shard_storage.items():
            for pk, sk_map in pk_map.items():
                target_id, _ = RING.get_shard_id(pk)
                for sk_key, entry in sk_map.items():
                    REBALANCE_STATE["scanned_keys"] += 1
                    if target_id == new_shard_id:
                        payload = {
                            "pk": pk,
                            "value": entry["value"],
                            "timestamp": entry.get("lww_ts", time.time()),
                            "writer_id": entry.get("writer_id", "rebalancer"),
                        }
                        if sk_key != "__default__":
                            payload["sk"] = sk_key
                        w_req = 1  # швидке перенесення на новий шард, фолловери досинхронізуються з WAL
                        c_st, _ = http_json_request(
                            "POST", f"{new_leader_url}/tables/{t_name}/items?w={w_req}",
                            payload, timeout=3.0, trace_id=trace_id
                        )
                        if c_st in (200, 201):
                            q_sk = f"&sk={urllib.parse.quote(sk_key)}" if sk_key != "__default__" else ""
                            http_json_request(
                                "DELETE", f"{s_url}/tables/{t_name}/items/{urllib.parse.quote(pk)}?w=1{q_sk}",
                                timeout=3.0, trace_id=trace_id
                            )
                            REBALANCE_STATE["moved_keys"] += 1
                        else:
                            REBALANCE_STATE["failed_keys"] += 1
                        time.sleep(0.03) # м'який throttling фонової міграції

    REBALANCE_STATE["status"] = "completed"
    REBALANCE_STATE["finished_at"] = round(time.time(), 3)
    REBALANCE_STATE["history"].append({
        "target_shard": new_shard_id,
        "scanned_keys": REBALANCE_STATE["scanned_keys"],
        "moved_keys": REBALANCE_STATE["moved_keys"],
        "duration_sec": round(REBALANCE_STATE["finished_at"] - REBALANCE_STATE["started_at"], 3),
    })
    log_json("INFO", "rebalance_completed", trace_id=trace_id,
             target_shard=new_shard_id, moved_keys=REBALANCE_STATE["moved_keys"],
             scanned_keys=REBALANCE_STATE["scanned_keys"])


# http обробник
class KVRequestHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        pass # використовуємо власний структурований JSON-логер

    def _begin_request(self):
        self._t0 = time.perf_counter()
        self._trace_id = self.headers.get("X-Trace-Id") or uuid.uuid4().hex[:16]
        self._op_name = "other"

    def _send_text(self, status: int, text: str, content_type="text/plain; version=0.0.4; charset=utf-8"):
        data = text.encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def _send(self, status: int, body: dict, log_event: bool = True):
        duration = time.perf_counter() - getattr(self, "_t0", time.perf_counter())
        trace_id = getattr(self, "_trace_id", "-")
        if isinstance(body, dict) and "trace_id" not in body:
            body["trace_id"] = trace_id
        data = json.dumps(body, ensure_ascii=False, indent=2).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("X-Trace-Id", trace_id)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

        op = getattr(self, "_op_name", "other")
        if op not in ("metrics", "health", "version"):
            record_metric(self.command, op, status, duration)
            if log_event:
                log_json(
                    "ERROR" if status >= 500 else ("WARN" if status >= 400 else "INFO"),
                    "http_request",
                    trace_id=trace_id,
                    method=self.command,
                    path=self.path,
                    operation=op,
                    status=status,
                    latency_ms=round(duration * 1000.0, 2),
                )

    def _read_body(self) -> dict:
        length = int(self.headers.get("Content-Length", 0))
        if length == 0:
            return {}
        return json.loads(self.rfile.read(length).decode("utf-8"))

    # GET 
    def do_GET(self):
        self._begin_request()
        parsed = urllib.parse.urlparse(self.path)
        path_parts = [p for p in parsed.path.strip("/").split("/") if p]
        query = urllib.parse.parse_qs(parsed.query)
        sk = query.get("sk", [None])[0]

        # prometheus metrics
        if path_parts == ["metrics"]:
            self._op_name = "metrics"
            return self._send_text(200, format_prometheus_metrics())

        # версія збірки (extended #2)
        if path_parts == ["version"]:
            self._op_name = "version"
            return self._send(200, {
                "node_id": NODE_ID,
                "role": ROLE,
                "service": "capstone-kv-store",
                "version": BUILD_VERSION,
                "git_commit": BUILD_COMMIT,
                "build_time": BUILD_TIME,
                "python_version": platform.python_version(),
                "uptime_seconds": round(time.time() - START_TIME, 2),
            }, log_event=False)

        # health-check (extended #2)
        if not path_parts or path_parts == ["health"]:
            self._op_name = "health"
            if ROLE == "coordinator":
                total_rep = sum(len(rs["replicas"]) for rs in REPLICA_SETS.values())
                up_rep = sum(CLUSTER_MONITOR["replicas_up"].values())
                cluster_status = "healthy" if (total_rep == 0 or up_rep == total_rep) else "degraded"
                return self._send(200, {
                    "status": cluster_status,
                    "node_id": NODE_ID,
                    "role": ROLE,
                    "version": BUILD_VERSION,
                    "uptime_seconds": round(time.time() - START_TIME, 2),
                    "mode": "replicated-sharded" if RING.shards else "single-node",
                    "active_shards": len(RING.shards),
                    "replicas_up": up_rep,
                    "replicas_total": total_rep,
                    "quorum": QUORUM,
                    "strict_consistency": (QUORUM["R"] + QUORUM["W"]) > QUORUM["N"],
                    "tables": TABLES,
                }, log_event=False)
            return self._send(200, {
                "status": "degraded" if SYNC_PAUSED else "healthy",
                "node_id": NODE_ID,
                "role": ROLE,
                "version": BUILD_VERSION,
                "uptime_seconds": round(time.time() - START_TIME, 2),
                "shard_id": SHARD_ID,
                "replica_role": REPLICA_ROLE,
                "sync_paused": SYNC_PAUSED,
                "keys_stored": count_local_keys(),
                "last_applied_offset": LAST_APPLIED_OFFSET,
                "replication_lag_offsets": LOCAL_LAG_OFFSETS,
                "replication_lag_seconds": round(LOCAL_LAG_SECONDS, 3),
                "recovery_stats": RECOVERY_STATS,
                "tables": list(TABLES.keys()),
            }, log_event=False)

        if path_parts == ["tables"]:
            self._op_name = "list_tables"
            return self._send(200, {"tables": TABLES})

        if path_parts == ["shards"]:
            self._op_name = "list_shards"
            return self._send(200, {
                "mode": "replicated-sharded" if RING.shards else "single-node",
                "virtual_nodes_per_shard": RING.virtual_nodes,
                "total_vnodes_on_ring": len(RING.sorted_keys),
                "quorum": QUORUM,
                "strict_quorum_rule": f"R({QUORUM['R']}) + W({QUORUM['W']}) > N({QUORUM['N']}) is {(QUORUM['R'] + QUORUM['W']) > QUORUM['N']}",
                "replica_sets": REPLICA_SETS,
            })

        if path_parts == ["cluster", "quorum"]:
            self._op_name = "get_quorum"
            return self._send(200, {
                "quorum": QUORUM,
                "strict_consistency_guaranteed": (QUORUM["R"] + QUORUM["W"]) > QUORUM["N"],
            })

        if path_parts == ["cluster", "rebalance"]:
            self._op_name = "rebalance_status"
            return self._send(200, REBALANCE_STATE)

        if path_parts == ["wal"]:
            self._op_name = "wal_read"
            from_offset = int(query.get("from_offset", ["0"])[0])
            entries, skipped = read_wal_entries(from_offset=from_offset)
            return self._send(200, {
                "node_id": NODE_ID,
                "shard_id": SHARD_ID,
                "from_offset": from_offset,
                "skipped_entries": skipped,
                "returned_entries_count": len(entries),
                "last_applied_offset": LAST_APPLIED_OFFSET,
                "entries": entries,
            }, log_event=False)

        if path_parts == ["internal", "dump"]:
            self._op_name = "internal_dump"
            return self._send(200, {
                "node_id": NODE_ID,
                "shard_id": SHARD_ID,
                "replica_role": REPLICA_ROLE,
                "keys_stored": count_local_keys(),
                "last_applied_offset": LAST_APPLIED_OFFSET,
                "storage": STORAGE,
            }, log_event=False)

        if len(path_parts) >= 4 and path_parts[0] == "tables" and path_parts[2] == "items":
            table = path_parts[1]
            pk = urllib.parse.unquote(path_parts[3])
            is_exists_op = (len(path_parts) == 5 and path_parts[4] == "exists")
            self._op_name = "exists" if is_exists_op else "read"
            if ROLE == "coordinator" and RING.shards:
                return self._coordinator_handle_read(table, pk, sk, is_exists_op)
            return self._handle_local_read_or_exists(table, pk, sk, is_exists_op)

        self._op_name = "not_found"
        return self._send(404, {"error": "Endpoint not found"})

    # POST
    def do_POST(self):
        self._begin_request()
        parsed = urllib.parse.urlparse(self.path)
        path_parts = [p for p in parsed.path.strip("/").split("/") if p]
        query = urllib.parse.parse_qs(parsed.query)
        body = self._read_body()

        if path_parts == ["cluster", "quorum"] and ROLE == "coordinator":
            self._op_name = "set_quorum"
            n = int(body.get("n", QUORUM["N"]))
            w = int(body.get("w", QUORUM["W"]))
            r = int(body.get("r", QUORUM["R"]))
            if w < 1 or r < 1 or w > n or r > n:
                return self._send(400, {"error": "Invalid quorum parameters: must satisfy 1 <= W, R <= N"})
            QUORUM.update({"N": n, "W": w, "R": r})
            return self._send(200, {
                "message": "Quorum configuration updated",
                "quorum": QUORUM,
                "strict_quorum_enabled": (r + w) > n,
            })

        if path_parts == ["tables"]:
            self._op_name = "register_table"
            t_name = body.get("table_name")
            pk_name = body.get("partition_key")
            sk_name = body.get("sort_key")
            if not t_name or not pk_name:
                return self._send(400, {"error": "table_name and partition_key are required"})
            schema = {"partition_key": pk_name, "sort_key": sk_name}
            TABLES[t_name] = schema
            STORAGE.setdefault(t_name, {})
            if ROLE == "coordinator":
                for rset in REPLICA_SETS.values():
                    if rset.get("leader"):
                        http_json_request("POST", f"{rset['leader']}/tables", body, trace_id=self._trace_id)
            elif ROLE == "shard" and REPLICA_ROLE == "leader":
                append_to_wal("REGISTER_TABLE", table=t_name, schema=schema, trace_id=self._trace_id)
                self._replicate_to_followers(w_req=3)
            return self._send(201, {"message": f"Table '{t_name}' registered", "schema": schema, "node_id": NODE_ID})

        if path_parts == ["shards", "register"] and ROLE == "coordinator":
            self._op_name = "register_shard"
            shard_id = body.get("shard_id")
            node_id = body.get("node_id", shard_id)
            replica_role = body.get("replica_role", "leader")
            url = body.get("url")
            if not shard_id or not url:
                return self._send(400, {"error": "shard_id and url required"})

            trigger_rebalance = False
            old_leaders = {}
            with STATE_LOCK:
                is_new_shard = shard_id not in RING.shards
                if is_new_shard and RING.shards and replica_role == "leader":
                    old_leaders = {sid: rs.get("leader") for sid, rs in REPLICA_SETS.items() if rs.get("leader")}
                    trigger_rebalance = True
                RING.add_shard(shard_id)
                rset = REPLICA_SETS.setdefault(shard_id, {
                    "leader": None, "leader_id": None, "replicas": {}, "rr_index": 0
                })
                rset["replicas"][node_id] = {"node_id": node_id, "role": replica_role, "url": url}
                if replica_role == "leader":
                    rset["leader"] = url
                    rset["leader_id"] = node_id

            for t_name, schema in TABLES.items():
                http_json_request("POST", f"{url}/tables", {
                    "table_name": t_name,
                    "partition_key": schema["partition_key"],
                    "sort_key": schema["sort_key"],
                }, trace_id=self._trace_id)

            self._push_followers_to_leader(shard_id)

            if trigger_rebalance:
                threading.Thread(
                    target=background_rebalance_cluster,
                    args=(old_leaders, shard_id, url, self._trace_id),
                    daemon=True,
                ).start()

            return self._send(200, {
                "message": f"Replica '{node_id}' ({replica_role}) registered in '{shard_id}'",
                "shard_id": shard_id,
                "rebalance_triggered": trigger_rebalance,
                "replicas_count": len(REPLICA_SETS[shard_id]["replicas"]),
            })

        if path_parts == ["internal", "followers"] and ROLE == "shard":
            self._op_name = "internal_followers"
            self.server.followers = body.get("followers", [])
            return self._send(200, {"status": "followers_updated", "followers": self.server.followers}, log_event=False)

        if path_parts == ["internal", "sync"] and ROLE == "shard":
            self._op_name = "internal_sync"
            return self._send(200, sync_follower_from_log(trace_id=self._trace_id), log_event=False)

        if path_parts == ["internal", "pause_sync"] and ROLE == "shard":
            global SYNC_PAUSED
            self._op_name = "internal_pause"
            SYNC_PAUSED = bool(body.get("paused", True))
            log_json("WARN", "follower_sync_pause_toggled", trace_id=self._trace_id, paused=SYNC_PAUSED)
            return self._send(200, {"node_id": NODE_ID, "sync_paused": SYNC_PAUSED})

        if len(path_parts) == 3 and path_parts[0] == "tables" and path_parts[2] == "items":
            self._op_name = "create"
            table = path_parts[1]
            pk = str(body.get("pk", ""))
            sk = body.get("sk")
            val = body.get("value")
            lww_ts = body.get("timestamp")
            writer_id = body.get("writer_id")
            if not pk or val is None:
                return self._send(400, {"error": "Fields 'pk' and 'value' are required"})
            if ROLE == "coordinator" and RING.shards:
                return self._coordinator_handle_write(table, pk, sk, val, lww_ts, writer_id)
            w_req = int(query.get("w", ["1"])[0])
            return self._shard_leader_handle_create(table, pk, sk, val, w_req, lww_ts, writer_id)

        self._op_name = "not_found"
        return self._send(404, {"error": "Endpoint not found"})

    # DELETE
    def do_DELETE(self):
        self._begin_request()
        parsed = urllib.parse.urlparse(self.path)
        path_parts = [p for p in parsed.path.strip("/").split("/") if p]
        query = urllib.parse.parse_qs(parsed.query)
        sk = query.get("sk", [None])[0]

        if len(path_parts) == 4 and path_parts[0] == "tables" and path_parts[2] == "items":
            self._op_name = "delete"
            table = path_parts[1]
            pk = urllib.parse.unquote(path_parts[3])
            if ROLE == "coordinator" and RING.shards:
                shard_id, key_hash = RING.get_shard_id(pk)
                leader_url = REPLICA_SETS.get(shard_id, {}).get("leader")
                if not leader_url:
                    return self._send(503, {"error": f"No leader available for {shard_id}"})
                w_req = min(QUORUM["W"], len(REPLICA_SETS[shard_id]["replicas"]))
                q_params = f"?w={w_req}" + (f"&sk={urllib.parse.quote(sk)}" if sk else "")
                st, resp = http_json_request(
                    "DELETE", f"{leader_url}/tables/{table}/items/{urllib.parse.quote(pk)}{q_params}",
                    trace_id=self._trace_id
                )
                resp["routed_to_shard"] = shard_id
                resp["key_hash"] = str(key_hash)
                return self._send(st, resp)
            w_req = int(query.get("w", ["1"])[0])
            return self._shard_leader_handle_delete(table, pk, sk, w_req)

        self._op_name = "not_found"
        return self._send(404, {"error": "Endpoint not found"})

    # ЛОГІКА КООРДИНАТОРА
    def _push_followers_to_leader(self, shard_id: str):
        rset = REPLICA_SETS.get(shard_id, {})
        leader_url = rset.get("leader")
        if not leader_url:
            return
        followers = [info for info in rset["replicas"].values() if info["role"] == "follower"]
        http_json_request("POST", f"{leader_url}/internal/followers", {"followers": followers}, trace_id=self._trace_id)

    def _coordinator_handle_write(self, table: str, pk: str, sk, val, lww_ts, writer_id):
        if table not in TABLES:
            return self._send(404, {"error": f"Table '{table}' is not registered"})
        schema = TABLES[table]
        if schema.get("sort_key") and not sk:
            return self._send(400, {"error": f"Table '{table}' requires sort_key ('{schema['sort_key']}')"})
        shard_id, key_hash = RING.get_shard_id(pk)
        rset = REPLICA_SETS.get(shard_id, {})
        leader_url = rset.get("leader")
        if not leader_url:
            return self._send(503, {"error": f"Leader for '{shard_id}' is not registered"})

        w_req = min(QUORUM["W"], len(rset.get("replicas", {})) or 1)
        payload = {"pk": pk, "sk": sk, "value": val}
        if lww_ts is not None:
            payload["timestamp"] = lww_ts
        if writer_id:
            payload["writer_id"] = writer_id

        log_json("INFO", "coordinator_route_write", trace_id=self._trace_id,
                 table=table, pk=pk, target_shard=shard_id, leader_url=leader_url)
        st, resp = http_json_request(
            "POST", f"{leader_url}/tables/{table}/items?w={w_req}",
            payload, trace_id=self._trace_id
        )
        resp["routed_to_shard"] = shard_id
        resp["leader_url"] = leader_url
        resp["key_hash"] = str(key_hash)
        resp["quorum_config"] = QUORUM
        return self._send(st, resp)

    def _coordinator_handle_read(self, table: str, pk: str, sk, is_exists_op: bool):
        if table not in TABLES:
            return self._send(404, {"error": f"Table '{table}' not found"})
        shard_id, _ = RING.get_shard_id(pk)
        rset = REPLICA_SETS.get(shard_id, {})
        replicas_list = list(rset.get("replicas", {}).values())
        if not replicas_list:
            return self._send(503, {"error": f"No replicas registered for '{shard_id}'"})

        r_req = 1 if is_exists_op else min(QUORUM["R"], len(replicas_list))
        suffix = "/exists" if is_exists_op else ""
        q_str = f"?sk={urllib.parse.quote(sk)}" if sk else ""

        with STATE_LOCK:
            start_idx = rset.get("rr_index", 0)
            rset["rr_index"] = (start_idx + 1) % len(replicas_list)
        ordered = [replicas_list[(start_idx + i) % len(replicas_list)] for i in range(len(replicas_list))]

        successful, dead = [], []
        for rep in ordered:
            url = f"{rep['url']}/tables/{table}/items/{urllib.parse.quote(pk)}{suffix}{q_str}"
            st, resp = http_json_request("GET", url, timeout=1.5, trace_id=self._trace_id)
            if st in (200, 404):
                successful.append((st, resp, rep))
                if len(successful) >= r_req:
                    break
            else:
                dead.append(rep["node_id"])

        if len(successful) < r_req:
            return self._send(503, {
                "operation": "READ",
                "error": f"Read Quorum not met: needed R={r_req}, got {len(successful)} alive replicas",
                "dead_replicas_skipped": dead,
            })

        if r_req == 1 or is_exists_op:
            st, best_resp, chosen = successful[0]
            best_resp.update({
                "routed_by": NODE_ID,
                "routed_to_shard": shard_id,
                "read_from_node": chosen["node_id"],
                "read_from_role": chosen["role"],
            })
            return self._send(st, best_resp)

        # кворумне читання з LWW-порівнянням (lww_ts, version)
        lww_seen = {}
        best_tuple = None
        best_rank = (-1.0, -1)
        for st, resp, rep in successful:
            ts = float(resp.get("lww_ts", 0.0)) if st == 200 else 0.0
            ver = int(resp.get("version", 0)) if st == 200 else 0
            lww_seen[rep["node_id"]] = {"lww_ts": ts, "version": ver}
            if (ts, ver) > best_rank or best_tuple is None:
                best_rank = (ts, ver)
                best_tuple = (st, resp, rep)

        st, best_resp, chosen = best_tuple
        best_resp.update({
            "routed_by": NODE_ID,
            "routed_to_shard": shard_id,
            "read_from_node": chosen["node_id"],
            "read_from_role": chosen["role"],
            "lww_quorum_resolution": {
                "strategy": "Last-Write-Wins (max lww_ts)",
                "queried_replicas": [r["node_id"] for _, _, r in successful],
                "replicas_seen": lww_seen,
                "winner_node": chosen["node_id"],
                "winner_lww_ts": best_rank[0],
                "dead_replicas_skipped": dead,
            },
        })
        return self._send(st, best_resp)

    # ЛОГІКА РЕПЛІК ШАРДА
    def _replicate_to_followers(self, w_req: int = 2) -> list:
        acked = [NODE_ID]
        if len(acked) >= w_req:
            return acked
        for flw in getattr(self.server, "followers", []):
            st, resp = http_json_request(
                "POST", f"{flw['url']}/internal/sync", {}, timeout=1.5, trace_id=self._trace_id
            )
            if st == 200 and not resp.get("paused") and int(resp.get("current_offset", 0)) >= LAST_APPLIED_OFFSET:
                acked.append(flw["node_id"])
                if len(acked) >= w_req:
                    break
        return acked

    def _shard_leader_handle_create(self, table: str, pk: str, sk, val, w_req: int, lww_ts, writer_id):
        if ROLE == "shard" and REPLICA_ROLE != "leader":
            return self._send(403, {"error": f"Node '{NODE_ID}' is a follower. Writes must go to leader."})
        if ROLE == "shard":
            ev, lww_info = append_to_wal(
                "CREATE", table=table, pk=pk, sk=sk, value=val,
                lww_ts=lww_ts, writer_id=writer_id, trace_id=self._trace_id
            )
            acked = self._replicate_to_followers(w_req)
            quorum_met = len(acked) >= w_req
            if lww_info.get("conflict") and lww_info.get("winner") == "existing":
                status_str = "ignored_stale_lww"
                http_code = 200 if quorum_met else 503
            else:
                status_str = "created" if quorum_met else "quorum_failed"
                http_code = 201 if quorum_met else 503
            log_json("INFO", "leader_write_completed", trace_id=self._trace_id,
                     table=table, pk=pk, wal_offset=ev["offset"],
                     lww_ts=ev["lww_ts"], lww_conflict=lww_info.get("conflict"),
                     lww_winner=lww_info.get("winner"), acks=len(acked))
            return self._send(http_code, {
                "operation": "CREATE",
                "status": status_str,
                "shard_id": SHARD_ID,
                "leader_node": NODE_ID,
                "wal_offset": ev["offset"],
                "version": ev["version"],
                "lww_ts": ev["lww_ts"],
                "lww_resolution": lww_info,
                "table": table,
                "pk": pk,
                "sk": sk,
                "value": val,
                "replication": {
                    "required_W": w_req,
                    "acks_received": len(acked),
                    "acked_by_replicas": acked,
                    "quorum_met": quorum_met,
                },
            })
        # single-node fallback
        now_ts = float(lww_ts) if lww_ts is not None else round(time.time(), 6)
        STORAGE.setdefault(table, {}).setdefault(pk, {})
        sk_key = sk if sk else "__default__"
        STORAGE[table][pk][sk_key] = {"value": val, "version": 1, "lww_ts": now_ts, "writer_id": NODE_ID}
        return self._send(201, {"operation": "CREATE", "status": "created", "lww_ts": now_ts, "pk": pk, "value": val})

    def _shard_leader_handle_delete(self, table: str, pk: str, sk, w_req: int):
        if ROLE == "shard" and REPLICA_ROLE != "leader":
            return self._send(403, {"error": "Writes/Deletes must go to leader"})
        if pk not in STORAGE.get(table, {}):
            return self._send(404, {"operation": "DELETE", "error": "Key not found", "pk": pk, "node": NODE_ID})
        ev, _ = append_to_wal("DELETE", table=table, pk=pk, sk=sk, trace_id=self._trace_id)
        acked = self._replicate_to_followers(w_req)
        quorum_met = len(acked) >= w_req
        return self._send(200 if quorum_met else 503, {
            "operation": "DELETE",
            "deleted": quorum_met,
            "pk": pk,
            "sk": sk,
            "wal_offset": ev["offset"],
            "acked_by_replicas": acked,
        })

    def _handle_local_read_or_exists(self, table: str, pk: str, sk, is_exists_op: bool):
        pk_data = STORAGE.get(table, {}).get(pk)
        if not pk_data:
            if is_exists_op:
                return self._send(200, {"operation": "EXISTS", "exists": False, "pk": pk, "sk": sk, "checked_on_node": NODE_ID})
            return self._send(404, {"operation": "READ", "error": "Key not found", "pk": pk, "sk": sk, "checked_on_node": NODE_ID})

        if sk:
            exists = sk in pk_data
            if is_exists_op:
                return self._send(200, {"operation": "EXISTS", "exists": exists, "pk": pk, "sk": sk, "checked_on_node": NODE_ID})
            if not exists:
                return self._send(404, {"operation": "READ", "error": "Sort key not found", "pk": pk, "sk": sk})
            entry = pk_data[sk]
            return self._send(200, {
                "operation": "READ", "pk": pk, "sk": sk, "value": entry["value"],
                "version": entry["version"], "lww_ts": entry["lww_ts"],
                "writer_id": entry.get("writer_id"), "stored_on_node": NODE_ID,
                "replica_role": REPLICA_ROLE, "replica_offset": LAST_APPLIED_OFFSET,
            })

        if is_exists_op:
            return self._send(200, {"operation": "EXISTS", "exists": True, "pk": pk, "checked_on_node": NODE_ID})
        if "__default__" in pk_data and len(pk_data) == 1:
            entry = pk_data["__default__"]
            return self._send(200, {
                "operation": "READ", "pk": pk, "value": entry["value"],
                "version": entry["version"], "lww_ts": entry["lww_ts"],
                "writer_id": entry.get("writer_id"), "stored_on_node": NODE_ID,
                "replica_role": REPLICA_ROLE, "replica_offset": LAST_APPLIED_OFFSET,
            })

        sorted_items = {k: pk_data[k]["value"] for k in sorted(pk_data.keys())}
        max_ver = max((pk_data[k]["version"] for k in pk_data), default=0)
        max_ts = max((pk_data[k]["lww_ts"] for k in pk_data), default=0.0)
        return self._send(200, {
            "operation": "READ_PARTITION", "pk": pk, "items_count": len(sorted_items),
            "items_sorted_by_sk": sorted_items, "version": max_ver, "lww_ts": max_ts,
            "stored_on_node": NODE_ID, "replica_role": REPLICA_ROLE,
            "replica_offset": LAST_APPLIED_OFFSET,
        })


def register_with_coordinator(coordinator_url: str, shard_id: str, node_id: str, replica_role: str, my_url: str):
    for attempt in range(1, 6):
        st, _ = http_json_request("POST", f"{coordinator_url}/shards/register", {
            "shard_id": shard_id, "node_id": node_id, "replica_role": replica_role, "url": my_url,
        })
        if st == 200:
            log_json("INFO", "registered_with_coordinator", replica_role=replica_role, coordinator_url=coordinator_url)
            return
        time.sleep(2)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Distributed KV Store Node (Milestone 4)")
    parser.add_argument("--role", choices=["coordinator", "shard"], required=True)
    parser.add_argument("--replica-role", choices=["leader", "follower"], default="leader")
    parser.add_argument("--shard-id", default="shard-1")
    parser.add_argument("--node-id", default="node-1")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--coordinator-url")
    parser.add_argument("--advertise-url")
    parser.add_argument("--leader-url")
    parser.add_argument("--data-dir", default=os.path.expanduser("~"))
    args = parser.parse_args()

    ROLE, REPLICA_ROLE, SHARD_ID, NODE_ID = args.role, args.replica_role, args.shard_id, args.node_id
    DATA_DIR, LEADER_URL = os.path.expanduser(args.data_dir), args.leader_url

    if ROLE == "shard":
        initialize_node_state_on_startup()
        if REPLICA_ROLE == "follower":
            threading.Thread(target=follower_background_worker, daemon=True).start()
    else:
        threading.Thread(target=coordinator_monitor_worker, daemon=True).start()

    server = ThreadingHTTPServer((args.host, args.port), KVRequestHandler)
    server.followers = []
    log_json("INFO", "node_started", host=args.host, port=args.port, version=BUILD_VERSION, commit=BUILD_COMMIT)

    if ROLE == "shard" and args.coordinator_url and args.advertise_url:
        threading.Thread(
            target=lambda: (time.sleep(0.5), register_with_coordinator(
                args.coordinator_url, SHARD_ID, NODE_ID, REPLICA_ROLE, args.advertise_url
            )),
            daemon=True,
        ).start()

    server.serve_forever()