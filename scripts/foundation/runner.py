"""Finite Sub assertion owner. Commands, test names and coverage are source owned.

The host supplies pinned tools/routes, never commands or a replacement test list.
Successful process exit is necessary but insufficient: each selected libtest or
ExUnit assertion must be observed. Missing native/remote fixtures remain failed
source obligations, with completed narrow observations preserved separately.
"""
from __future__ import annotations

import argparse
import asyncio
import ctypes
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import platform
import re
import secrets
import stat
import sys

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent
REPOSITORIES = ("sub", "snakepit", "snakebridge")
TARGETS = {"linux": {"x86_64": "x86_64-unknown-linux-gnu", "aarch64": "aarch64-unknown-linux-gnu"},
           "windows": {"x86_64": "x86_64-pc-windows-msvc", "aarch64": "aarch64-pc-windows-msvc"}}
EXCLUDED = {".git", "_build", "deps", "target", ".venv", "__pycache__", ".pytest_cache", ".mypy_cache", ".ruff_cache", ".DS_Store"}
EXCLUDED_PATHS = {"integration/contracts/qualification/results", "integration/contracts/generated",
                  "integration/contracts/guest/src", "examples/generated", "examples/rust/generated"}
WITNESSES = {
    "Q-02": ["Q02.closure", "Q02.neutral", "Q02.no_sub"],
    "Q-03": ["Q03.acquire_once", "Q03.containment", "Q03.failure_cuts"],
    "Q-04": ["Q04.identity", "Q04.receipts", "Q04.cleanup"],
    "Q-05": ["composition.invalid_placement", "composition.lean_managed_refusal", "composition.no_fallback"],
    "Q-06": ["Q06.lanes", "Q06.protected_progress", "Q06.conditional_unbind", "Q06.retirement"],
    "Q-07": ["Q07.remote_direct", "Q07.remote_independent", "Q07.two_host"],
    "Q-08": ["Q08.takeover", "Q08.cleanup_only", "Q08.uncertainty"],
    "Q-09": ["Q09.bootstrap", "Q09.inheritance", "Q09.malformed"],
    "Q-25": ["Q25.sub.full_lean", "Q25.sub.manifest", "Q25.sub.target_selection"],
    "Q-32": ["composition.invalid_placement", "composition.lean_managed_refusal", "composition.no_fallback"],
}
SOURCE_MISSING = {
    case: "ordinary source missing: full native invalid-placement and no-fallback assertion owners; narrow lean refusal cannot fill the composition family"
    for case in ("Q-05", "Q-32")
}
# Each leaf is resolved against the actual compiled test listing; exact tests
# run individually. A renamed/filtered/ignored-away test cannot become a pass.
NATIVE = {
    "Q-03": {
        "sub-native": ["controller_loss_at_launch_boundary", "post_preparation_refusal_never_enters_the_launch_permit",
            "execution_budget_expires_during_pending_preparation", "refusal_no_execution_and_post_create_failure_keep_distinct_custody",
            "fatal_managed_loss_preserves_incomplete_evidence_and_exact_custody"],
        "sub-independent": ["acquisition_evidence_seal_and_failed_start_accounting",
            "acquisition_evidence_failure_after_acquisition_settles_real_root", "acquisition_evidence_admission_and_post_seal_expiry"],
    },
    "Q-04": {"sub-native": ["disabled_custody_waits_and_stops_without_stream_debt",
        "natural_exit_and_managed_fault_preserve_the_first_execution_decision", "controller_loss_at_launch_boundary"]},
    "Q-06": {
        "sub-wire": ["partial_frames_survive_interrupted_reads", "stalled_write_retains_exact_progress",
            "queued_delivery_settles_only_after_flush"],
        "sub-native": ["protected_first_proof_and_duplicate_receipt_bypass_pending_start_and_unacked_event"],
        "sub-independent": ["attachment_retires_real_outbox_failure_paths", "attachment_fragmented_input_survives_pipe_progress_but_not_retirement"],
        "sub-agent": ["credential_role_generation_replay_and_late_eof_are_fenced"],
    },
    "Q-07": {"sub-native": ["protected_first_proof_and_duplicate_receipt_bypass_pending_start_and_unacked_event",
        "proof_parser_rejects_extra_fields_wrong_nonce_and_wrong_subject_without_authority"]},
    "Q-08": {"sub-independent": ["bootstrap_anchor_and_exclusion", "bootstrap_contested_claim",
        "bootstrap_capacity_and_debt", "bootstrap_failed_publication_retains_charge", "bootstrap_retirement_preserves_debt_and_build_boundary",
        "attachment_lookahead_and_owner_epoch_fence", "attachment_unattached_write_lifecycle_and_replay",
        "independent_claim_deadline_and_negative_retention", "independent_authenticated_adverse_peers",
        "state_request_close_lost_reply_preserves_pending_write", "state_request_cancel_lost_reply_force_is_monotonic",
        "independent_final_expiry_preserves_unsettled_debt"]},
    "Q-09": {"sub-custody": ["exact_single_record_is_written_only_after_acquisition",
        "refusal_cancellation_and_original_end_are_distinct", "closed_reader_reports_failed_delivery_without_a_second_write",
        "never_reading_peer_leaves_exact_prefix_and_cancellation_available"],
        "sub-wire": ["canonical_bootstrap_is_bounded_and_debug_is_redacted", "cumulative_json_node_budget_is_shared_by_all_siblings"]},
}
MIX = {
    "Q-03": [("apps/sub", ["test/direct/conformance/start_admission_test.exs", "test/direct/conformance/bootstrap_test.exs"])],
    "Q-04": [("apps/sub", ["test/direct/conformance/direct_test.exs"])],
    "Q-06": [("core/sub_core", ["test/correlation_test.exs", "test/data_binding_test.exs", "test/physical_delivery_test.exs",
                                  "test/command_observation_test.exs"]),
             ("apps/sub", ["test/independent_local/native_command_owner_test.exs"])],
    "Q-08": [("integration/combined", ["test/distributed_test.exs", "test/application_channel_test.exs"])],
    "Q-09": [("core/sub_core", ["test/bootstrap_test.exs", "test/protocol_test.exs"]),
             ("apps/sub", ["test/direct/conformance/bootstrap_test.exs"])],
    "Q-25": [("apps/sub", ["test/direct/development/native_install_test.exs", "test/direct/development/prerequisites_test.exs",
                           "test/independent_local/development/native_install_test.exs"])],
}
# These are additional actual physical assertions, not permission to substitute
# the narrow tests above. The source owner must implement the named files and
# their tagged assertions before the family can return executed_passed.
CAUSAL = {
    "Q-06": ("integration/combined", "test/foundation_control_test.exs",
        {"protected_control_while_data_held", "late_old_eof_preserves_current_pair", "physical_retirement_retains_capacity"}),
    "Q-07": ("integration/combined", "test/foundation_remote_test.exs",
        {"remote_direct_public_parity", "original_proof_loss_stops_exact_scope", "remote_independent_agent_restart"}),
    "Q-08": ("integration/combined", "test/foundation_takeover_test.exs",
        {"live_application_old_authority_and_cleanup_only_successor"}),
}
HISTORY_SCHEMAS = {"Q-06": "sub.foundation.control-history/1",
                   "Q-07": "sub.foundation.remote-history/1",
                   "Q-08": "sub.foundation.takeover-history/1"}
REMOTE_BARRIERS = {
    "remote_direct_public_parity": ["native fixture ready", "first exact echoed payload", "second exact echoed payload",
        "same original running PID", "explicit EOF", "native scope cleanup confirmed", "common Run collector cleanup confirmed"],
    "original_proof_loss_stops_exact_scope": ["observer pinned original live root", "original client suspended",
        "remote root exit independently observed", "original client resumed", "original scope cleanup confirmed", "observer cleanup confirmed"],
}


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def unique(pairs):
    result = {}
    for key, value in pairs:
        require(key not in result, "duplicate JSON key")
        result[key] = value
    return result


def canonical(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode()


def digest(value):
    return hashlib.sha256(value).hexdigest()


def read(path, limit=4_194_304):
    path = Path(path)
    info = path.lstat()
    require(stat.S_ISREG(info.st_mode) and info.st_size <= limit, "bounded regular file required: " + str(path))
    with path.open("rb") as stream:
        data = stream.read(limit + 1)
    require(len(data) == info.st_size, "file size changed during read")
    return data


def load(path):
    return json.loads(read(path), object_pairs_hook=unique)


def seed_valid(value):
    return type(value) is int and 0 <= value <= 0xFFFFFFFF


def validate_histories(records, case, required, host):
    """Validate actual retained causal records, not just a passed test name."""
    require(type(records) is list and len(records) == len(required), "exact required causal history count")
    names = []
    for item in records:
        require(set(item) == {"artifact", "history"}, "parsed causal history and original file pin required")
        record = item["history"]
        require(type(record) is dict and set(record) == {"schema", "name", "facts", "barriers", "cleanup"}, "exact causal history schema")
        require(record["schema"] == HISTORY_SCHEMAS[case] and record["name"] in required, "required causal history identity")
        name = record["name"]
        require(Path(item["artifact"]["path"]).name == name + ".json", "causal history filename must name its original assertion")
        require(pin(item["artifact"]["path"]) == item["artifact"], "causal history file changed")
        facts = record["facts"]
        require(type(facts) is dict and 3 <= len(facts) <= 64 and len(canonical(facts)) <= 65536, "bounded causal original facts")
        require(type(facts.get("root_pid")) is int and facts["root_pid"] > 0, "original native process identity required")
        require(type(facts.get("session")) is str and re.fullmatch(r"[0-9a-f]{32}", facts["session"]) and
                facts["session"] != "0" * 32, "original native session identity required")
        require(type(facts.get("host")) is str and 1 <= len(facts["host"].encode()) <= 128, "original execution host required")
        if case == "Q-07":
            require(facts["host"] == host["remote"]["agent_host_id"], "history belongs to the actual approved remote host")
        barriers = record["barriers"]
        require(type(barriers) is list and 2 <= len(barriers) <= 128 and
                all(type(value) is str and 1 <= len(value.encode()) <= 256 and
                    not any(ord(character) < 32 for character in value) for value in barriers), "bounded ordered actual barriers required")
        require(len(set(barriers)) == len(barriers), "duplicate causal barriers")
        if name in REMOTE_BARRIERS:
            require(barriers == REMOTE_BARRIERS[name], "exact original remote causal barrier order required")
        require(record["cleanup"] == "complete", "original physical cleanup must be complete")
        names.append(name)
    require(len(names) == len(set(names)) and set(names) == set(required), "exact required causal history set")
    return records


def write(path, value):
    raw = canonical(value)
    require(len(raw) <= 4_194_304, "bounded assertion record")
    with Path(path).open("xb") as stream:
        stream.write(raw)
        stream.flush()
        os.fsync(stream.fileno())


def pin(path):
    data = read(path, 67_108_864)
    return {"path": str(path), "bytes": len(data), "sha256": digest(data)}


def tree(root):
    root = Path(root)
    require(root.is_absolute() and root.is_dir() and not root.is_symlink(), "absolute repository directory")
    result = []
    def visit(directory, depth):
        require(depth <= 64, "source depth bound")
        names = sorted(directory.iterdir(), key=lambda path: path.name)
        require(len(names) <= 16384 and len({p.name.lower() for p in names}) == len(names), "source directory count/case collision")
        for path in names:
            relative = path.relative_to(root).as_posix()
            if path.name in EXCLUDED or relative in EXCLUDED_PATHS:
                continue
            info = path.lstat()
            if stat.S_ISDIR(info.st_mode):
                visit(path, depth + 1)
            else:
                row = pin(path)
                row["path"] = relative
                result.append(row)
                require(len(result) <= 100000, "source inventory bound")
    visit(root, 0)
    return sorted(result, key=lambda row: row["path"])


def native_identity():
    if sys.platform == "linux":
        with open("/proc/self/exe", "rb") as stream:
            header = stream.read(20)
        require(header[:6] == b"\x7fELF\x02\x01", "native 64-bit little endian executable")
        architecture = {62: "x86_64", 183: "aarch64"}[int.from_bytes(header[18:20], "little")]
        require(os.uname().machine == architecture, "native CPU/executable mismatch")
        require("microsoft" not in os.uname().release.lower(), "WSL is not a native Linux cell")
        return {"target": TARGETS["linux"][architecture], "os": "linux", "architecture": architecture,
                "evidence": {"elf_header_sha256": digest(header), "uname": list(os.uname())}}
    require(sys.platform == "win32", "unsupported native host")
    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.GetCurrentProcess.restype = ctypes.c_void_p
    kernel.IsWow64Process2.argtypes = [ctypes.c_void_p, ctypes.POINTER(ctypes.c_ushort), ctypes.POINTER(ctypes.c_ushort)]
    kernel.IsWow64Process2.restype = ctypes.c_int
    process, machine = ctypes.c_ushort(), ctypes.c_ushort()
    require(kernel.IsWow64Process2(kernel.GetCurrentProcess(), ctypes.byref(process), ctypes.byref(machine)), "native machine query failed")
    require(process.value == 0 and ctypes.sizeof(ctypes.c_void_p) == 8, "emulated process is not a native cell")
    architecture = {0x8664: "x86_64", 0xAA64: "aarch64"}[machine.value]
    return {"target": TARGETS["windows"][architecture], "os": "windows", "architecture": architecture,
            "evidence": {"pid": os.getpid(), "process_machine": process.value, "native_machine": machine.value}}


def validate_host(path):
    host = load(path)
    require(set(host) == {"schema", "target", "seed", "repositories", "tools", "watchdogs", "remote", "packages"}, "exact Sub host keys")
    require(host["schema"] == "sub.foundation.host/1", "Sub host schema")
    require(seed_valid(host["seed"]), "bounded UInt32 seed")
    require(set(host["repositories"]) == set(REPOSITORIES), "complete coordinated source identities")
    for name, source in host["repositories"].items():
        require(set(source) == {"root", "source_sha256"}, "exact source pin")
        require(digest(canonical(tree(source["root"]))) == source["source_sha256"], "actual source mismatch: " + name)
    require(Path(host["repositories"]["sub"]["root"]) == ROOT, "Sub source route differs from script owner")
    require(set(host["tools"]) == {"python", "cargo", "rustc", "mix", "elixir"}, "exact tools")
    for tool in host["tools"].values():
        require(set(tool) == {"path", "sha256"}, "exact executable pin")
        require(Path(tool["path"]).is_absolute() and digest(read(tool["path"], 536870912)) == tool["sha256"], "actual tool hash mismatch")
    require(set(host["watchdogs"]) == {"tool_ms"} and type(host["watchdogs"]["tool_ms"]) is int and
            1000 <= host["watchdogs"]["tool_ms"] <= 1800000, "finite command watchdog")
    require(sys.version_info[:2] == (3, 13), "Python 3.13 required")
    require(digest(read(Path(sys.executable).resolve(), 536870912)) == host["tools"]["python"]["sha256"], "wrong Python owner")
    return host


class Owner:
    def __init__(self, host, directory):
        self.host, self.directory, self.commands = host, directory, []
        self.partial_assertions = []
        self.partial_tools = []
        self.directory.mkdir()
        source = HERE / "capture_command.py"
        self.helper = pin(source)
        spec = importlib.util.spec_from_file_location("sub_foundation_capture", source)
        self.capture = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.capture)
        source = HERE / "native_probe.py"
        self.probe_pin = pin(source)
        spec = importlib.util.spec_from_file_location("sub_foundation_native_probe", source)
        self.probe = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.probe)

    async def command(self, tool, args, cwd, environment=None, timeout_ms=None):
        root = self.directory / ("command-%04d" % len(self.commands))
        root.mkdir()
        executable = self.host["tools"][tool]["path"]
        launcher, argv = executable, args
        if sys.platform == "win32" and Path(executable).suffix.lower() in {".bat", ".cmd"}:
            require(all(not any(c in argument for c in '"%!^&|<>\r\n') for argument in [executable, *args]), "unsafe command-script argument")
            launcher = str(Path(os.environ["SystemRoot"]) / "System32/cmd.exe")
            argv = ["/D", "/S", "/C", '"' + " ".join('"' + argument + '"' for argument in [executable, *args]) + '"']
        env = {"PYTHONDONTWRITEBYTECODE": "1", "PYTHONPATH": None, "PYTHONHOME": None,
               "MIX_ENV": "test", "SUB_DEPENDENCIES": "checkout", "CARGO_NET_OFFLINE": "true", "RUSTUP_AUTO_INSTALL": "0",
               "CARGO_TERM_COLOR": "never", "NO_COLOR": "1", "RUSTC": self.host["tools"].get("rustc", {}).get("path"),
               "CARGO_BUILD_TARGET": None, "RUSTC_WRAPPER": None, "RUSTC_WORKSPACE_WRAPPER": None}
        env.update(environment or {})
        config = {"schema": "snake.packages.command/1", "executable": launcher, "args": argv,
                  "cwd": str(cwd), "environment": env, "timeout_ms": timeout_ms or self.host["watchdogs"]["tool_ms"], "limit": 8388608,
                  "stdout": str(root / "stdout.log"), "stderr": str(root / "stderr.log"), "receipt": str(root / "result.json")}
        input_path = root / "input.json"
        write(input_path, config)
        checked, input_sha = self.capture.closed(input_path)
        result = await self.capture.run(checked, input_sha)
        record = {"tool": tool, "input": pin(input_path), "receipt": pin(root / "result.json"), "result": result}
        self.commands.append(record)
        require(result["state"] == "exited" and result["exit"] == 0 and result["root_exit_observed"] and
                result["pipe_transports_closed"], "actual command failed: " + str(root))
        require(pin(HERE / "capture_command.py") == self.helper, "command owner source changed")
        require(digest(read(executable, 536870912)) == self.host["tools"][tool]["sha256"], "tool changed")
        for name in ("stdout", "stderr"):
            require(pin(root / (name + ".log")) == result["channels"][name], "actual command channel changed")
        return read(root / "stdout.log", 8388608).decode("utf-8"), record

    async def beam_identity(self, script=None, tool="elixir"):
        # Exactly one command and one original-process probe own this phase.
        # A polling timeout cancels the command but still joins its actual
        # acquisition/retirement owner and preserves any unresolved process debt.
        script = script or HERE / "toolchain.exs"
        source_pin = pin(script)
        require(tool in ("elixir", "mix"), "fixed BEAM launcher")
        root = self.directory / ("beam-native" if tool == "elixir" else "mix-native")
        root.mkdir(mode=0o700)
        nonce = secrets.token_hex(16)
        loop = asyncio.get_running_loop()
        ending = loop.time() + min(30_000, self.host["watchdogs"]["tool_ms"]) / 1000
        record = {"schema": "sub.foundation.native-handshake/1", "state": "pending", "nonce": nonce, "tool": tool,
                  "source": source_pin, "observer_source": self.probe_pin,
                  "original_end_monotonic_ms": int(ending * 1000), "request": None,
                  "observation": None, "original_process_exit_observed": False, "observer_handle_closed": False}
        self.partial_tools.append(record)
        write(root / "intent.json", record)
        prefix = ["run", "--no-start", "--no-compile"] if tool == "mix" else []
        task = asyncio.create_task(self.command(tool, prefix + [str(script), str(root), nonce, self.host["target"]], ROOT,
            timeout_ms=max(1, int((ending - loop.time()) * 1000))))
        process = None
        try:
            ready = root / "ready.json"
            while not ready.exists():
                remaining = ending - loop.time()
                require(remaining > 0, "original BEAM observation deadline")
                if task.done():
                    await task
                    raise ValueError("tool exited without its original-process request")
                await asyncio.wait({task}, timeout=min(0.01, remaining))
            request = load(ready)
            record["request"] = {"artifact": pin(ready), "value": request}
            require(set(request) == {"schema", "process_id", "nonce", "target"} and
                    request["schema"] == "sub.foundation.native-request/1", "exact original-process request")
            require(request["nonce"] == nonce and request["target"] == self.host["target"], "original-process nonce/target mismatch")
            require(ending > loop.time() and not task.done(), "late original-process request")
            process = self.probe.Process(request["process_id"], self.host["target"])
            record["observation"] = process.observation
            write(root / "observation.json", process.observation)
            require(pin(HERE / "native_probe.py") == self.probe_pin and pin(script) == source_pin, "original process probe source changed")
            process.require_live()
            require(ending > loop.time(), "original process observation exhausted its deadline")
            acknowledgement = {"schema": "sub.foundation.native-ack/1", "process_id": request["process_id"],
                "nonce": nonce, "target": self.host["target"], "native": True,
                "observation_sha256": digest(read(root / "observation.json"))}
            write(root / "ack.json.pending", acknowledgement)
            os.rename(root / "ack.json.pending", root / "ack.json")
            completed, _ = await asyncio.wait({task}, timeout=max(0, ending - loop.time()))
            require(task in completed and ending > loop.time(), "original BEAM command deadline")
            output, command = task.result()
            beam = json.loads(output.strip(), object_pairs_hook=unique)
            require(set(beam) == {"schema", "process_id", "nonce", "acknowledgement_sha256", "otp_release", "otp_version",
                                  "elixir", "wordsize", "system_architecture"}, "exact measured BEAM toolchain record")
            require(beam["schema"] == "sub.foundation.toolchain/1" and beam["process_id"] == request["process_id"] and
                    beam["nonce"] == nonce and beam["acknowledgement_sha256"] == digest(read(root / "ack.json")),
                    "BEAM result must match the actual original-process acknowledgement")
            require(beam["otp_release"] == "29" and beam["otp_version"] == "29.1.2" and
                    beam["elixir"] == "1.20.5" and beam["wordsize"] == 8, "selected actual OTP/Elixir required")
            require(type(beam["system_architecture"]) is str and len(beam["system_architecture"]) <= 256,
                    "bounded BEAM system architecture")
            if process.observation["os"] == "linux":
                require("linux-gnu" in beam["system_architecture"], "native GNU BEAM required")
            record["original_process_exit_observed"] = await process.wait_exit(ending)
            require(record["original_process_exit_observed"] and ending > loop.time(), "actual original BEAM process exit remains unresolved or late")
            require(pin(script) == source_pin and pin(HERE / "native_probe.py") == self.probe_pin, "probe source changed before retirement")
            record.update({"state": "passed", "toolchain": beam, "command": command["receipt"]})
            return record
        except BaseException as error:
            record.update({"state": "failed", "reason": type(error).__name__ + ": " + str(error)})
            raise
        finally:
            if not task.done():
                task.cancel()
            try:
                await self.capture.retain_owner(task)
            except BaseException as error:
                record["command_failure"] = type(error).__name__
            if process is not None:
                # Cleanup has its own finite observation budget. It never
                # changes a failed returned phase into a successful probe.
                completion = asyncio.create_task(process.wait_exit(loop.time() + 5))
                record["original_process_exit_observed"] = await self.capture.retain_owner(completion)
                record["cleanup"] = "complete" if record["original_process_exit_observed"] else "unresolved_original_process"
                process.close()
                record["observer_handle_closed"] = True
            else:
                record["cleanup"] = "original_process_not_acquired; inspect command acquisition/exit receipt"
            write(root / "result.json", record)

    async def toolchains(self):
        rust, _ = await self.command("rustc", ["-vV"], ROOT)
        cargo, _ = await self.command("cargo", ["--version"], ROOT)
        require(rust.startswith("rustc 1.98.0 ") and cargo.startswith("cargo 1.98.0 "), "selected Rust/Cargo toolchain required")
        require(re.findall(r"^host: (.+)$", rust, re.M) == [self.host["target"]], "actual rustc host must be the selected native target")
        beam = await self.beam_identity()
        mix_beam = await self.beam_identity(tool="mix")
        return {"rustc": rust.strip(), "cargo": cargo.strip(), "beam": beam,
                "mix_beam": mix_beam, "python": platform.python_version()}

    async def native(self, package, names, lean=False):
        selection = ["test", "--locked", "--offline", "--target", self.host["target"], "-p", package]
        selection += ["--bin", "sub-agent"] if package == "sub-agent" else ["--lib"]
        if lean:
            selection += ["--no-default-features"]
        listed, _ = await self.command("cargo", selection + ["--", "--list", "--format", "terse"], ROOT / "native")
        available = re.findall(r"^(.+): test$", listed, re.M)
        observed = []
        for leaf in names:
            matches = [name for name in available if name == leaf or name.endswith("::" + leaf)]
            require(len(matches) == 1, "missing/ambiguous native assertion: " + package + "::" + leaf)
            name = matches[0]
            output, command = await self.command("cargo", selection + [name, "--", "--exact", "--include-ignored", "--nocapture"], ROOT / "native")
            require(re.search(r"^test " + re.escape(name) + r" \.\.\.", output, re.M), "exact native assertion did not run: " + name)
            require(re.search(r"test result: ok\. 1 passed; 0 failed; 0 ignored;", output), "exact native test execution required")
            observed.append({"name": name, "package": package, "variant": "lean" if lean else "full", "command": command["receipt"]})
        return observed

    def retain_assertions(self, record, report_path, history):
        """Keep actual files even when a command or later assertion fails."""
        if report_path.is_file():
            try:
                record["report"] = pin(report_path)
                record["parsed_report"] = load(report_path)
            except (ValueError, OSError) as error:
                record["report_parse_error"] = type(error).__name__
                record["report_path"] = str(report_path)
        entries = []
        with os.scandir(history) as listing:
            for entry in listing:
                entries.append(Path(entry.path))
                if len(entries) > 128:
                    record["history_error"] = "causal history entry count exceeds128"
                    break
        total = 0
        for path in sorted(entries):
            item = {"path": str(path)}
            record["histories"].append(item)
            try:
                require(path.suffix == ".json", "unexpected causal history entry")
                artifact = pin(path)
                total += artifact["bytes"]
                require(total <= 1_048_576, "cumulative causal history bytes")
                item.clear()
                item["artifact"] = artifact
                item["history"] = load(path)
            except (ValueError, OSError) as error:
                item["error"] = type(error).__name__ + ": " + str(error)
                record["history_error"] = "invalid or oversized causal history"
                break

    async def exunit(self, project, files, required=None, case=None):
        cwd = ROOT / project
        for file in files:
            require((cwd / file).is_file(), "source assertion file missing: " + str(cwd / file))
        path = self.directory / ("exunit-%04d.json" % len(self.commands))
        history = self.directory / ("history-%04d" % len(self.commands))
        history.mkdir()
        args = ["run", "--no-start", str(HERE / "exunit.exs"), *files, "--seed", str(self.host["seed"]),
                "--warnings-as-errors", "--include", "slow", "--include", "network", "--include", "measurement"]
        command_index = len(self.commands)
        record = {"report": None, "command": None, "histories": [],
                  "sources": [pin(cwd / file) for file in files]}
        self.partial_assertions.append(record)
        try:
            await self.command("mix", args, cwd,
                {"SUB_FOUNDATION_ASSERTIONS": str(path), "SUB_FOUNDATION_HOST": str(self.directory / "host.json"),
                 "SUB_FOUNDATION_HISTORY": str(history),
                 "SUB_TEST_PLACEMENT_POLICY": "require-independent", "SUB_TEST_PEER_BUILD": "1"})
        finally:
            if len(self.commands) > command_index:
                record["command"] = self.commands[command_index]["receipt"]
            self.retain_assertions(record, path, history)
        require("report_parse_error" not in record and "history_error" not in record, "actual assertion/history files must parse completely")
        report = record.get("parsed_report")
        require(type(report) is dict, "actual ExUnit assertion report required")
        require(set(report) == {"schema", "seed", "tests", "started_monotonic_ms", "finished_monotonic_ms"}, "exact ExUnit report")
        require(report["schema"] == "sub.foundation.exunit/1" and report["seed"] == self.host["seed"], "ExUnit source/seed")
        tests = report["tests"]
        require(tests and all(row["status"] == "passed" and row["async"] is True for row in tests), "no skipped/serial/failed assertion substitutes")
        require(len({(row["module"], row["name"]) for row in tests}) == len(tests), "duplicate assertion identity")
        require({row["file"] for row in tests} == {str(cwd / file) for file in files}, "exact assertion file coverage")
        if required:
            require({"test " + name for name in required} <= {row["name"] for row in tests}, "required causal assertion absent")
            validate_histories(record["histories"], case, required, self.host)
        else:
            require(record["histories"] == [], "unexpected history outside a source-owned causal family")
        record["assertions"] = tests
        return record

    async def products(self):
        raw, _ = await self.command("cargo", ["metadata", "--format-version=1", "--locked", "--offline"], ROOT / "native")
        metadata = json.loads(raw, object_pairs_hook=unique)
        names = {item["id"]: item["name"] for item in metadata["packages"]}
        require(sorted(item["name"] for item in metadata["packages"] if item["source"] is None) ==
                sorted(["sub-core", "sub-custody", "sub-interaction", "sub-wire", "sub-guardian", "sub-native", "sub-independent", "sub-agent"]), "exact native workspace")
        require([item["dependencies"] for item in metadata["packages"] if item["name"] == "sub-core"] == [[]], "functional core dependency closure")
        results = []
        for product, binary, sibling, watch in [("sub-native", "subd", "sub-independent", ["direct-watch"]),
                                               ("sub-independent", "subd_ind", "sub-native", [])]:
            for variant in ("full", "lean"):
                args = ["build", "--locked", "--offline", "--target", self.host["target"], "--release", "--message-format=json-render-diagnostics", "-p", product, "--bin", binary]
                if variant == "lean":
                    args += ["--no-default-features"]
                raw, command = await self.command("cargo", args, ROOT / "native")
                rows = [json.loads(line, object_pairs_hook=unique) for line in raw.splitlines() if line]
                artifacts = [(names[row["package_id"]], sorted(row["features"])) for row in rows if row["reason"] == "compiler-artifact"]
                forbidden = {sibling, "sub-agent", "tokio-rustls", "rustls", "ring"}
                if variant == "lean":
                    forbidden.add("sub-interaction")
                require(product in [name for name, _ in artifacts] and not any(name in forbidden for name, _ in artifacts), "product closure")
                require([features for name, features in artifacts if name == "sub-custody"] == [watch], "production custody feature closure")
                require(("sub-interaction" in [name for name, _ in artifacts]) == (variant == "full"), "full/lean interaction closure")
                require(not any("test-probes" in features or "qualification" in features for _, features in artifacts), "fixture feature leaked into product")
                results.append({"product": product, "variant": variant, "artifacts": artifacts, "command": command["receipt"]})
        return results


async def execute(case, host, owner, identity):
    require(case not in SOURCE_MISSING, SOURCE_MISSING.get(case, ""))
    observations = {"native_identity": identity, "toolchains": await owner.toolchains(), "native": [], "exunit": []}
    # Retain partial actual observations when a later assertion fails.
    owner.observations = observations
    if case in {"Q-02", "Q-25"}:
        observations["products"] = await owner.products()
    if case == "Q-02":
        packages = host["packages"]
        require(isinstance(packages, dict) and set(packages) == {"artifacts", "results"}, "actual complete detached package result required")
        for value in packages.values():
            require(set(value) == {"path", "sha256"} and digest(read(value["path"])) == value["sha256"], "package receipt pin")
        pit = Path(host["repositories"]["snakepit"]["root"])
        output, _ = await owner.command("mix", ["snakepit.packages", "collect", "--repositories", str(ROOT.parent),
            "--artifacts", packages["artifacts"]["path"], "--results", packages["results"]["path"]], pit / "integration/contracts")
        require('"state":"record_verified"' in output.replace(" ", ""), "actual package collection receipt")
        observations["detached_packages"] = packages
        for project in ("core/sub_core", "core/sub_host", "core/sub_agent", "core/sub_ind_core", "apps/sub"):
            await owner.command("mix", ["compile", "--warnings-as-errors"], ROOT / project)
    for package, names in NATIVE.get(case, {}).items():
        observations["native"] += await owner.native(package, names)
    if case == "Q-09" and identity["os"] == "linux":
        observations["native"] += await owner.native("sub-custody", ["closed_standard_descriptors"])
    if case in {"Q-03", "Q-04"}:
        _, command = await owner.command("cargo", ["test", "--locked", "--offline", "--target", host["target"], "-p", "sub-native", "--features", "qualification", "--test", "custody"], ROOT / "native")
        observations["actual_native_custody"] = command
    for project, files in MIX.get(case, []):
        observations["exunit"].append(await owner.exunit(project, files))
    if case == "Q-25":
        for package in ("sub-native", "sub-independent"):
            observations["native"] += await owner.native(package, ["disabled_composition_acquires_real_root_with_zero_managed_state"])
            observations["native"] += await owner.native(package, ["lean_refuses_selected_managed_resources_before_create"], lean=True)
    if case in CAUSAL:
        project, file, assertions = CAUSAL[case]
        if case == "Q-07":
            remote = host["remote"]
            require(isinstance(remote, dict) and remote.get("controller_host_id") != remote.get("agent_host_id") and
                    remote.get("controller_host_id") and remote.get("agent_host_id"), "actual two-host deployment required")
        observations["exunit"].append(await owner.exunit(project, [file], assertions, case=case))
    return observations


async def run(args):
    require(args.case in WITNESSES, "unknown finite Sub family")
    output = Path(args.output)
    require(output.is_absolute() and not output.exists() and output.parent.is_dir(), "fresh absolute assertion output")
    host = validate_host(Path(args.host))
    for source in host["repositories"].values():
        require(not output.is_relative_to(Path(source["root"])), "assertion output must be outside source domains")
    identity = native_identity()
    require(identity["target"] == host["target"], "actual native target differs from host")
    owner = Owner(host, output.parent / (output.stem + ".work"))
    write(owner.directory / "host.json", host)
    sources = {name: row["source_sha256"] for name, row in host["repositories"].items()}
    try:
        observations = await execute(args.case, host, owner, identity)
        validate_host(Path(args.host))
        observations["commands"] = owner.commands
        write(output, {"schema": "snakebridge.foundation.assertions/1", "case_id": args.case,
            "target": host["target"], "state": "executed_passed", "witnesses": WITNESSES[args.case],
            "source_identity": sources, "seed": host["seed"], "observations": observations,
            "cleanup": "complete", "barriers": []})
    except BaseException as error:
        write(output, {"schema": "sub.foundation.failure/1", "case_id": args.case, "target": host["target"],
            "state": "executed_failed", "qualified": False, "reason": type(error).__name__ + ": " + str(error),
            "source_identity": sources, "seed": host["seed"], "commands": owner.commands,
            "observations": getattr(owner, "observations", {}), "partial_assertions": owner.partial_assertions,
            "partial_tools": owner.partial_tools,
            "cleanup": "unresolved; inspect original command and native fixture obligations; process exit alone does not prove descendant cessation"})
        raise


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--case", required=True, choices=sorted(WITNESSES))
    parser.add_argument("--host", required=True)
    parser.add_argument("--output", required=True)
    asyncio.run(run(parser.parse_args()))
