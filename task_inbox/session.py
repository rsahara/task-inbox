"""Worker commands. A private directory lets independent CLIs reach one runner."""

import os
import time
import uuid
from pathlib import Path

from . import Error, decode, encode


def operate(issues, request):
    verb = request["verb"]
    keys = request.get("keys", [])
    if verb in ("get", "list"):
        return issues.get(*keys, refresh=request.get("refresh", False))
    if verb == "create":
        return issues.create(**request["fields"])
    if verb == "update":
        return issues.update(request["key"], **request["fields"])
    if verb == "close":
        issues.close(request["key"])
        return {"closed_locally": request["key"]}
    if verb == "discard":
        issues.discard(*keys)
        return {"pending": sorted(issues.pending)}
    if verb == "push":
        return {"saved": issues.push()}
    raise Error("invalid_request")


def write(path, data):
    tmp = path.with_suffix(".tmp")
    tmp.write_bytes(encode(data))
    os.replace(tmp, path)


def send(directory, request):
    path = Path(directory) / (uuid.uuid4().hex + ".request")
    reply = path.with_suffix(".response")
    write(path, request)
    while not reply.exists():
        if not path.parent.exists():
            raise Error("session_closed")
        time.sleep(0.025)
    data = decode(reply.read_bytes())
    reply.unlink()
    if "error" in data:
        raise Error(data.pop("error"), **data)
    return data["result"]


def service(run, directory):
    # Worker commands and heartbeats use the same serialized owner and OID.
    for path in directory.glob("*.request"):
        run.tick()
        request = decode(path.read_bytes())
        path.unlink()
        try:
            if request["verb"] == "queue":
                result = {"queued": run.queue(request["task"], request["params"])}
            else:
                result = operate(run.issues, request)
            payload = {"result": result}
        except Error as exc:
            payload = exc.result()
        write(path.with_suffix(".response"), payload)
