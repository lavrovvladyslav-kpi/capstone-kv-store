#!/usr/bin/env python3
import json
import os
import sys
import urllib.parse
import urllib.request
import urllib.error

COORDINATOR_URL = os.environ.get("KV_COORDINATOR_URL", "http://13.63.166.128:8000").rstrip("/")
ALLOW_DELETE = os.environ.get("KV_MCP_ALLOW_DELETE", "true").lower() == "true"


def _request(method: str, path: str, json_body: dict = None) -> dict:
    url = f"{COORDINATOR_URL}{path}"
    data_bytes = json.dumps(json_body).encode("utf-8") if json_body is not None else None
    headers = {"Content-Type": "application/json"} if json_body is not None else {}
    req = urllib.request.Request(url, data=data_bytes, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=5.0) as resp:
            raw = resp.read().decode("utf-8")
            try:
                data = json.loads(raw)
            except Exception:
                data = {"raw": raw}
            return {"http_status": resp.status, "data": data}
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8", errors="replace")
        try:
            data = json.loads(raw)
        except Exception:
            data = {"raw": raw}
        return {"http_status": e.code, "data": data}
    except Exception as e:
        return {"http_status": 503, "error": str(e)}


def kv_list_tables() -> dict:
    return _request("GET", "/tables")


def kv_exists(table: str, pk: str, sk: str = "") -> dict:
    q = f"?sk={urllib.parse.quote(sk)}" if sk else ""
    return _request("GET", f"/tables/{table}/items/{urllib.parse.quote(pk)}/exists{q}")


def kv_create(table: str, pk: str, value: dict, sk: str = "") -> dict:
    payload = {"pk": pk, "value": value}
    if sk:
        payload["sk"] = sk
    return _request("POST", f"/tables/{table}/items", json_body=payload)


def kv_read(table: str, pk: str, sk: str = "") -> dict:
    q = f"?sk={urllib.parse.quote(sk)}" if sk else ""
    return _request("GET", f"/tables/{table}/items/{urllib.parse.quote(pk)}{q}")


def kv_delete(table: str, pk: str, sk: str = "") -> dict:
    if not ALLOW_DELETE:
        return {"http_status": 403, "error": "DELETE operation is disabled by MCP policy."}
    q = f"?sk={urllib.parse.quote(sk)}" if sk else ""
    return _request("DELETE", f"/tables/{table}/items/{urllib.parse.quote(pk)}{q}")


TOOLS = [
    {
        "name": "kv_list_tables",
        "description": "Повертає список зареєстрованих таблиць та їхні схеми (partition_key, sort_key).",
        "inputSchema": {"type": "object", "properties": {}, "required": []},
    },
    {
        "name": "kv_exists",
        "description": "EXISTS: Перевіряє, чи існує запис за ключем pk (та опціонально sk) у таблиці.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "table": {"type": "string", "description": "Назва таблиці"},
                "pk": {"type": "string", "description": "Partition key"},
                "sk": {"type": "string", "description": "Опціональний sort key"},
            },
            "required": ["table", "pk"],
        },
    },
    {
        "name": "kv_create",
        "description": "CREATE: Зберігає або оновлює пару ключ-значення у розподіленому сховищі.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "table": {"type": "string", "description": "Назва таблиці"},
                "pk": {"type": "string", "description": "Partition key"},
                "value": {"type": "object", "description": "JSON-значення запису"},
                "sk": {"type": "string", "description": "Опціональний sort key"},
            },
            "required": ["table", "pk", "value"],
        },
    },
    {
        "name": "kv_read",
        "description": "READ: Читає значення за ключем pk (та опціонально sk) з урахуванням кворуму та LWW.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "table": {"type": "string", "description": "Назва таблиці"},
                "pk": {"type": "string", "description": "Partition key"},
                "sk": {"type": "string", "description": "Опціональний sort key"},
            },
            "required": ["table", "pk"],
        },
    },
    {
        "name": "kv_delete",
        "description": "DELETE: Видаляє запис за ключем pk (та опціонально sk) через лідер шарда.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "table": {"type": "string", "description": "Назва таблиці"},
                "pk": {"type": "string", "description": "Partition key"},
                "sk": {"type": "string", "description": "Опціональний sort key"},
            },
            "required": ["table", "pk"],
        },
    },
]

TOOL_HANDLERS = {
    "kv_list_tables": lambda args: kv_list_tables(),
    "kv_exists": lambda args: kv_exists(args["table"], args["pk"], args.get("sk", "")),
    "kv_create": lambda args: kv_create(args["table"], args["pk"], args["value"], args.get("sk", "")),
    "kv_read": lambda args: kv_read(args["table"], args["pk"], args.get("sk", "")),
    "kv_delete": lambda args: kv_delete(args["table"], args["pk"], args.get("sk", "")),
}


def _send(msg: dict) -> None:
    sys.stdout.write(json.dumps(msg, ensure_ascii=False) + "\n")
    sys.stdout.flush()


def main() -> None:
    if hasattr(sys.stdin, "reconfigure"):
        sys.stdin.reconfigure(encoding="utf-8")
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")

    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            req = json.loads(line)
        except Exception:
            continue

        req_id = req.get("id")
        method = req.get("method", "")
        params = req.get("params") or {}

        # Нотифікації без id не потребують відповіді
        if req_id is None:
            continue

        if method == "initialize":
            _send({
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "protocolVersion": params.get("protocolVersion", "2024-11-05"),
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "capstone-kv-store", "version": "1.0.0"},
                },
            })
        elif method == "ping":
            _send({"jsonrpc": "2.0", "id": req_id, "result": {}})
        elif method == "tools/list":
            _send({"jsonrpc": "2.0", "id": req_id, "result": {"tools": TOOLS}})
        elif method == "tools/call":
            tool_name = params.get("name", "")
            tool_args = params.get("arguments") or {}
            handler = TOOL_HANDLERS.get(tool_name)
            if not handler:
                _send({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": {"code": -32601, "message": f"Unknown tool: {tool_name}"},
                })
            else:
                try:
                    res = handler(tool_args)
                    _send({
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {
                            "content": [{"type": "text", "text": json.dumps(res, ensure_ascii=False)}]
                        },
                    })
                except Exception as e:
                    _send({
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {
                            "isError": True,
                            "content": [{"type": "text", "text": f"Error: {e}"}],
                        },
                    })
        elif method == "resources/list":
            _send({"jsonrpc": "2.0", "id": req_id, "result": {"resources": []}})
        elif method == "prompts/list":
            _send({"jsonrpc": "2.0", "id": req_id, "result": {"prompts": []}})
        else:
            _send({
                "jsonrpc": "2.0",
                "id": req_id,
                "error": {"code": -32601, "message": f"Method not found: {method}"},
            })


if __name__ == "__main__":
    main()