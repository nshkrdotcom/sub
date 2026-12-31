"""Strict PowerShell bridge for the fixed original native-scope owner.

This adapter creates no process of its own. It imports the pinned source owner,
invokes its closed command, verifies the actual nested receipts, and publishes
one bounded ASCII commitment. The original PowerShell Process/reader owner
checks that commitment before releasing its native objects.
"""
from __future__ import annotations

import hashlib
import importlib.util
import json
import os
from pathlib import Path
import re
import stat
import sys
import time


def bounded(path, maximum):
    path = Path(path)
    if not path.is_absolute():
        raise ValueError("absolute source/evidence route required")
    before = path.lstat()
    if not stat.S_ISREG(before.st_mode) or before.st_size > maximum:
        raise ValueError("bounded regular source/evidence required")
    with path.open("rb") as stream:
        body = stream.read(maximum + 1)
    if len(body) != before.st_size:
        raise ValueError("source/evidence changed")
    return body


def sha(body):
    return hashlib.sha256(body).hexdigest()


def closed(pairs):
    value = {}
    for key, item in pairs:
        if key in value:
            raise ValueError("duplicate source/evidence key")
        value[key] = item
    return value


def exact(value, fields):
    if type(value) is not dict or set(value) != set(fields.split()):
        raise ValueError("closed source/evidence object required")


def digest(value):
    if type(value) is not str or re.fullmatch("[0-9a-f]{64}", value) is None:
        raise ValueError("exact SHA-256 required")


def integer(value, minimum=0):
    if type(value) is not int or value < minimum:
        raise ValueError("bounded integer observation required")


def read_json(path, maximum):
    raw = bounded(path, maximum)
    return json.loads(raw, object_pairs_hook=closed), sha(raw)


def verify(owner, input_path, input_sha):
    supplied, observed_sha = read_json(input_path, 65_536)
    if observed_sha != input_sha:
        raise ValueError("original command input changed")
    exact(supplied, "schema executable python args cwd environment timeout_ms original_end_monotonic_ns stdout stderr receipt")
    if supplied["schema"] != "snake.native-scope.command/1":
        raise ValueError("native command schema")
    tools = {}
    for name in ("python", "executable"):
        pin = supplied[name]
        exact(pin, "path sha256")
        digest(pin["sha256"])
        if owner.digest(pin["path"]) != pin["sha256"]:
            raise ValueError("original native executable changed")
        tools[pin["path"]] = pin["sha256"]
    result, result_sha = read_json(supplied["receipt"], 262_144)
    exact(result, "schema state failure input_sha256 owner_pid python original_timeout_ms original_end_monotonic_ns ownership stdout stderr")
    if (result["schema"] != "snake.native-scope.result/1" or result["input_sha256"] != input_sha
            or result["owner_pid"] != os.getpid() or result["python"] != supplied["python"]
            or result["original_timeout_ms"] != supplied["timeout_ms"]
            or result["original_end_monotonic_ns"] != supplied["original_end_monotonic_ns"]):
        raise ValueError("original native result identity")
    exact(result["ownership"], "path sha256")
    ownership_path = supplied["receipt"] + ".ownership.json"
    owned, owned_sha = read_json(ownership_path, 262_144)
    if result["ownership"] != dict(path=ownership_path, sha256=owned_sha):
        raise ValueError("original ownership commitment")
    exact(owned, "schema owner_pid capacity original_timeout_ms original_end_monotonic_ns logical_success state tools images bootstrap commands")
    integer(owned["capacity"], 1)
    integer(owned["original_timeout_ms"], 1)
    integer(owned["original_end_monotonic_ns"], 1)
    images = {path: owner.interpreter_image(path) for path in tools}
    bootstrap = dict(path=str(owner.Path(getattr(sys, "_base_executable", sys.executable)
        if os.name == "nt" else sys.executable).absolute()), sha256=None)
    bootstrap["sha256"] = owner.digest(bootstrap["path"])
    if (owned["schema"] != "snakebridge.observer.python-owner/1" or owned["owner_pid"] != os.getpid()
            or owned["capacity"] != 1 or owned["original_timeout_ms"] != supplied["timeout_ms"]
            or owned["original_end_monotonic_ns"] != supplied["original_end_monotonic_ns"]
            or type(owned["logical_success"]) is not bool or owned["state"] != "retired"
            or owned["tools"] != tools or owned["images"] != images or owned["bootstrap"] != bootstrap):
        raise ValueError("original scope/reader owner identity")
    commands = owned["commands"]
    if type(commands) is not list or len(commands) > 1:
        raise ValueError("one original command scope required")
    for command in commands:
        exact(command, "ordinal executable executable_sha256 argv_sha256 os_pid state root_exit_observed exit_code stdout stderr scope target retired")
        integer(command["ordinal"])
        expected_argv = sha(json.dumps([supplied["executable"]["path"], *supplied["args"]], separators=(",", ":")).encode())
        if (command["ordinal"] != 0 or command["executable"] != supplied["executable"]["path"]
                or command["executable_sha256"] != supplied["executable"]["sha256"]
                or command["argv_sha256"] != expected_argv or command["retired"] is not True):
            raise ValueError("original target route/argv identity")
        if command["state"] == "not_acquired":
            if (command["os_pid"] is not None or command["root_exit_observed"] is not False
                    or any(command[key] is not None for key in ("exit_code", "stdout", "stderr", "target"))):
                raise ValueError("unacquired original has native evidence")
        else:
            if command["state"] not in ("exited", "deadline", "acquisition_or_io_failed", "output_limit", "executable_changed"):
                raise ValueError("native disposition")
            integer(command["os_pid"], 1)
            integer(command["exit_code"], -2**31)
            if command["root_exit_observed"] is not True:
                raise ValueError("missing original bootstrap wait")
            for channel in ("stdout", "stderr"):
                detail = command[channel]
                exact(detail, "eof reader_joined limit retained_bytes observed_bytes output_limit sha256")
                if detail["eof"] is not True or detail["reader_joined"] is not True:
                    raise ValueError("missing original stream completion")
                integer(detail["limit"], 1)
                integer(detail["retained_bytes"])
                integer(detail["observed_bytes"])
                if (detail["limit"] > 8_388_608 or detail["retained_bytes"] > detail["limit"]
                        or detail["observed_bytes"] < detail["retained_bytes"]
                        or type(detail["output_limit"]) is not bool
                        or detail["output_limit"] != (detail["observed_bytes"] > detail["limit"])):
                    raise ValueError("native channel bounds")
                digest(detail["sha256"])
            if command["target"] != owner.target_observation(ownership_path + ".target-0", command["os_pid"], expected_argv):
                raise ValueError("original target wait commitment")
            if command["target"] is not None:
                target = command["target"]
                exact(target, "os_pid acquisition_sha256 wait_sha256 wait_observed exit_code")
                integer(target["os_pid"], 1)
                digest(target["acquisition_sha256"])
                if target["os_pid"] in (command["os_pid"], os.getpid()) or type(target["wait_observed"]) is not bool:
                    raise ValueError("original target identity")
                if target["wait_observed"]:
                    digest(target["wait_sha256"])
                    integer(target["exit_code"], -2**31)
                elif target["wait_sha256"] is not None or target["exit_code"] is not None:
                    raise ValueError("unobserved target wait has a result")
        scope = command["scope"]
        if scope is None:
            if command["state"] != "not_acquired":
                raise ValueError("missing original scope")
        elif os.name == "nt":
            exact(scope, "kind active_processes total_processes terminated_processes assigned original_scope_observed")
            integer(scope["active_processes"])
            if (scope["kind"] != "windows_job" or scope["active_processes"] != 0
                    or scope["original_scope_observed"] is not True or type(scope["assigned"]) is not bool):
                raise ValueError("original Windows Job remains unresolved")
            integer(scope["total_processes"])
            integer(scope["terminated_processes"])
            if scope["terminated_processes"] > scope["total_processes"]:
                raise ValueError("original Job accounting")
            if scope["assigned"]:
                if scope["total_processes"] < 1:
                    raise ValueError("original Job acquisition")
            elif scope["total_processes"] != 0 or command["state"] not in ("not_acquired", "acquisition_or_io_failed"):
                raise ValueError("original Job assignment disposition")
        else:
            exact(scope, "kind no_remaining_children adopted_waits adopted_waits_sha256 original_scope_observed")
            if (scope["kind"] != "linux_subreaper" or scope["no_remaining_children"] is not True
                    or scope["original_scope_observed"] is not True):
                raise ValueError("original Linux scope remains unresolved")
            integer(scope["adopted_waits"])
            digest(scope["adopted_waits_sha256"])
    if result["state"] == "exited":
        if len(commands) != 1 or result["failure"] is not None or commands[0]["state"] != "exited":
            raise ValueError("native completion disposition")
        target = commands[0]["target"]
        if target is None or target["wait_observed"] is not True:
            raise ValueError("original target wait required")
        if commands[0]["exit_code"] != (target["exit_code"] if target["exit_code"] >= 0 else 126):
            raise ValueError("original target/bootstrap exit mapping")
        for channel in ("stdout", "stderr"):
            pin = result[channel]
            exact(pin, "path bytes sha256")
            integer(pin["bytes"])
            data = bounded(supplied[channel], 8_388_608)
            if (pin != dict(path=supplied[channel], bytes=len(data), sha256=sha(data))
                    or commands[0][channel]["retained_bytes"] != len(data)
                    or commands[0][channel]["observed_bytes"] != len(data)
                    or commands[0][channel]["sha256"] != pin["sha256"]):
                raise ValueError("native output commitment")
        exit_code = target["exit_code"]
    elif result["state"] == "failed":
        if (type(result["failure"]) is not str or not 1 <= len(result["failure"].encode()) <= 128
                or result["stdout"] is not None or result["stderr"] is not None or owned["logical_success"]):
            raise ValueError("native failed disposition")
        exit_code = -2**31
    else:
        raise ValueError("native result state")
    return supplied, result, owned, result_sha, owned_sha, exit_code


def main():
    if len(sys.argv) != 5 or sys.version_info[:2] != (3, 13):
        raise ValueError("pinned helper/hash and original input/hash with Python3.13 required")
    helper, helper_sha, input_path, input_sha = sys.argv[1:]
    digest(helper_sha)
    digest(input_sha)
    if sha(bounded(helper, 262_144)) != helper_sha or sha(bounded(input_path, 65_536)) != input_sha:
        raise ValueError("original source/input pin")
    spec = importlib.util.spec_from_file_location("sub_original_native_scope", helper)
    owner = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(owner)
    owner.native_command(input_path)
    try:
        supplied, result, owned, result_sha, owned_sha, exit_code = verify(owner, input_path, input_sha)
        if sha(bounded(helper, 262_144)) != helper_sha:
            raise ValueError("native owner source changed")
        channels = [result[name] or dict(sha256=sha(b""), bytes=0) for name in ("stdout", "stderr")]
        values = ["SUB_NATIVE_SCOPE", "1", str(os.getpid()), str(supplied["original_end_monotonic_ns"]),
            input_sha, result_sha, owned_sha, result["state"], str(exit_code),
            "1" if owned["logical_success"] else "0", "1" if time.monotonic_ns() < supplied["original_end_monotonic_ns"] else "0",
            channels[0]["sha256"], str(channels[0]["bytes"]), channels[1]["sha256"], str(channels[1]["bytes"])]
        print(" ".join(values), flush=True)
    except BaseException:
        owner.retain(owner, input_path, helper)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
