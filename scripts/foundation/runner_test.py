"""Causal tool-boundary regressions; these do not qualify native Sub behavior."""
import asyncio
import importlib.util
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest

spec = importlib.util.spec_from_file_location("foundation_owner", Path(__file__).with_name("runner.py"))
owner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(owner)


class CommandBoundary(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name).resolve()
        python = Path(sys.executable).resolve()
        self.host = {"tools": {"python": {"path": str(python), "sha256": owner.digest(owner.read(python, 536870912))}},
                     "watchdogs": {"tool_ms": 5000}}

    async def test_real_channels_and_root_exit_are_committed_separately(self):
        runner = owner.Owner(self.host, self.root / "run")
        output, command = await runner.command("python", ["-I", "-B", "-c",
            "import sys; print('{\"actual\":true}'); print('diagnostic', file=sys.stderr)"], self.root)
        self.assertEqual(json.loads(output), {"actual": True})
        observed = command["result"]
        self.assertTrue(observed["root_exit_observed"])
        self.assertTrue(observed["pipe_transports_closed"])
        self.assertGreater(observed["os_pid"], 0)
        self.assertEqual(Path(observed["channels"]["stderr"]["path"]).read_text(), "diagnostic\n")
        self.assertEqual(observed["descendant_cessation"], "not_inferred")
        self.assertTrue(Path(observed["acquisition_intent"]).is_file())

    async def test_nonzero_exit_keeps_actual_receipt_and_never_becomes_a_pass(self):
        runner = owner.Owner(self.host, self.root / "run")
        with self.assertRaisesRegex(ValueError, "actual command failed"):
            await runner.command("python", ["-I", "-B", "-c", "raise SystemExit(7)"], self.root)
        result = runner.commands[0]["result"]
        self.assertEqual(result["exit"], 7)
        self.assertEqual(result["state"], "exited")
        self.assertTrue(result["root_exit_observed"])
        self.assertTrue(result["pipe_transports_closed"])
        self.assertTrue(Path(runner.commands[0]["receipt"]["path"]).is_file())

    async def test_output_limit_joins_original_child_and_retains_failed_receipt(self):
        runner = owner.Owner(self.host, self.root / "run")
        with self.assertRaisesRegex(ValueError, "actual command failed"):
            await runner.command("python", ["-I", "-B", "-c",
                "import sys; sys.stdout.buffer.write(b'x' * (9 * 1024 * 1024)); sys.stdout.flush()"], self.root)
        result = runner.commands[0]["result"]
        self.assertEqual(result["state"], "output_limit")
        self.assertTrue(result["root_exit_observed"])
        self.assertTrue(result["pipe_transports_closed"])
        self.assertIsNone(result["channels"])
        self.assertLessEqual((self.root / "run/command-0000/stdout.log").stat().st_size, 8388608)


class SourceIdentity(unittest.TestCase):
    def test_runtime_inventory_ignores_only_closed_domains_and_rejects_case_collision(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve()
            (root / "source.ex").write_bytes(b"source")
            (root / ".git").mkdir()
            (root / ".git/HEAD").write_bytes(b"original history")
            (root / "target").mkdir()
            (root / "target/cache").write_bytes(b"build")
            inventory = owner.tree(root)
            self.assertEqual([row["path"] for row in inventory], ["source.ex"])
            self.assertEqual(inventory[0]["sha256"], owner.digest(b"source"))
            (root / "SOURCE.EX").write_bytes(b"ambiguous")
            with self.assertRaisesRegex(ValueError, "case collision"):
                owner.tree(root)

    def test_duplicate_json_keys_are_not_silently_replaced(self):
        with self.assertRaisesRegex(ValueError, "duplicate"):
            json.loads('{"case":"Q-03","case":"Q-07"}', object_pairs_hook=owner.unique)

    def test_full_uint32_seed_domain_does_not_accept_boolean_or_overflow(self):
        self.assertTrue(owner.seed_valid(0x80000000))
        self.assertTrue(owner.seed_valid(0xFFFFFFFF))
        for candidate in (-1, 0x100000000, True, 1.5, "41"):
            self.assertFalse(owner.seed_valid(candidate))


class NativeProcessBoundary(unittest.IsolatedAsyncioTestCase):
    """Actual OS process observations; no Elixir/native-Sub qualification."""
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name).resolve()
        python = Path(sys.executable).resolve()
        tool = {"path": str(python), "sha256": owner.digest(owner.read(python, 536870912))}
        self.host = {"tools": {"python": tool, "elixir": tool}, "target": owner.native_identity()["target"],
                     "watchdogs": {"tool_ms": 5000}}

    async def test_original_live_process_is_measured_and_retirement_requires_its_exit(self):
        runner = owner.Owner(self.host, self.root / "run")
        child = await asyncio.create_subprocess_exec(sys.executable, "-I", "-B", "-c",
            "import os,sys; print(os.getpid(), flush=True); sys.stdin.buffer.read(1)",
            stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE)
        process = None
        try:
            self.assertEqual(int(await asyncio.wait_for(child.stdout.readline(), 5)), child.pid)
            process = runner.probe.Process(child.pid, self.host["target"])
            self.assertEqual(process.observation["process_id"], child.pid)
            self.assertFalse(process.exited())
            self.assertFalse(await process.wait_exit(asyncio.get_running_loop().time()))
            wrong = self.host["target"].replace("x86_64", "aarch64") if self.host["target"].startswith("x86_64") else self.host["target"].replace("aarch64", "x86_64")
            with self.assertRaisesRegex(ValueError, "architecture differs"):
                runner.probe.Process(child.pid, wrong)
            self.assertFalse(process.exited())
            child.stdin.write(b"x")
            await child.stdin.drain()
            self.assertEqual(await asyncio.wait_for(child.wait(), 5), 0)
            self.assertTrue(await process.wait_exit(asyncio.get_running_loop().time() + 5))
        finally:
            if child.returncode is None:
                child.kill()
                await child.wait()
            if child.stdin:
                child.stdin.close()
                await child.stdin.wait_closed()
            if process is not None:
                process.close()

    async def test_replayed_process_nonce_refuses_before_ack_and_keeps_actual_exit(self):
        script = self.root / "stale_request.py"
        script.write_text("""import json,os,pathlib,sys,threading
root=pathlib.Path(sys.argv[1]); target=sys.argv[3]
pending=root/'ready.json.pending'
pending.write_text(json.dumps({'schema':'sub.foundation.native-request/1','process_id':os.getpid(),
  'nonce':'0'*32,'target':target}))
os.rename(pending,root/'ready.json')
threading.Event().wait()
""")
        runner = owner.Owner(self.host, self.root / "run")
        with self.assertRaisesRegex(ValueError, "nonce/target"):
            await runner.beam_identity(script)
        self.assertFalse((self.root / "run/beam-native/ack.json").exists())
        self.assertEqual(runner.partial_tools[0]["state"], "failed")
        self.assertTrue(runner.commands[0]["result"]["root_exit_observed"])
        self.assertEqual(owner.load(self.root / "run/beam-native/result.json")["state"], "failed")

    async def test_zero_exit_without_original_process_request_is_not_native_evidence(self):
        script = self.root / "empty.py"
        script.write_text("pass\n")
        runner = owner.Owner(self.host, self.root / "run")
        with self.assertRaisesRegex(ValueError, "without its original-process request"):
            await runner.beam_identity(script)
        self.assertEqual(runner.commands[0]["result"]["exit"], 0)
        self.assertEqual(runner.partial_tools[0]["state"], "failed")
        self.assertIsNone(runner.partial_tools[0]["observation"])


class CausalHistoryBoundary(unittest.IsolatedAsyncioTestCase):
    """Synthetic validator inputs are never published as causal observations."""
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name).resolve()
        self.host = {"remote": {"agent_host_id": "isolated-validator-host"}}

    def record(self, directory, name, transform=None):
        directory.mkdir()
        value = {"schema": "sub.foundation.remote-history/1", "name": name,
            "facts": {"host": self.host["remote"]["agent_host_id"], "root_pid": os.getpid(), "session": "1" * 32},
            "barriers": owner.REMOTE_BARRIERS[name], "cleanup": "complete"}
        if transform:
            transform(value)
        path = directory / (name + ".json")
        owner.write(path, value)
        return {"artifact": owner.pin(path), "history": value}

    def test_missing_reordered_or_unresolved_history_cannot_fill_a_passed_name(self):
        name = "original_proof_loss_stops_exact_scope"
        required = {name}
        good = self.record(self.root / "good", name)
        self.assertEqual(owner.validate_histories([good], "Q-07", required, self.host), [good])
        with self.assertRaisesRegex(ValueError, "count"):
            owner.validate_histories([], "Q-07", required, self.host)
        changes = [
            lambda value: value.update(cleanup="unresolved"),
            lambda value: value.update(barriers=list(reversed(value["barriers"]))),
            lambda value: value["facts"].update(root_pid=True),
            lambda value: value["facts"].update(session="0" * 32),
            lambda value: value["facts"].update(host="a-new-host"),
            lambda value: value.update(schema="sub.foundation.unrelated-history/1"),
        ]
        for index, change in enumerate(changes):
            invalid = self.record(self.root / str(index), name, change)
            with self.assertRaises(ValueError):
                owner.validate_histories([invalid], "Q-07", required, self.host)
        Path(good["artifact"]["path"]).write_text("changed after assertions")
        with self.assertRaisesRegex(ValueError, "changed"):
            owner.validate_histories([good], "Q-07", required, self.host)

    async def test_nonzero_command_retains_partial_history_and_report(self):
        python = Path(sys.executable).resolve()
        host = {"tools": {"python": {"path": str(python), "sha256": owner.digest(owner.read(python, 536870912))}},
                "seed": 41, "watchdogs": {"tool_ms": 5000}}
        runner = owner.Owner(host, self.root / "run")
        real_command = runner.command
        # The child really writes its partial files then fails. Only the unit
        # command routing is isolated; process/receipt ownership remains real.
        async def fail_after_history(tool, args, cwd, environment):
            code = """import json,os,pathlib
pathlib.Path(os.environ['SUB_FOUNDATION_ASSERTIONS']).write_text(json.dumps({'schema':'partial-exunit-unit-input','tests':[]}))
pathlib.Path(os.environ['SUB_FOUNDATION_HISTORY'],'first.json').write_text(json.dumps({'schema':'partial-history-unit-input'}))
raise SystemExit(7)
"""
            return await real_command("python", ["-I", "-B", "-c", code], cwd, environment)
        runner.command = fail_after_history
        with self.assertRaisesRegex(ValueError, "actual command failed"):
            await runner.exunit("core/sub_core", ["test/protocol_test.exs"])
        [partial] = runner.partial_assertions
        self.assertIsNotNone(partial["report"])
        self.assertEqual(partial["parsed_report"]["schema"], "partial-exunit-unit-input")
        self.assertEqual(partial["histories"][0]["history"]["schema"], "partial-history-unit-input")
        self.assertTrue(runner.commands[0]["result"]["root_exit_observed"])
        self.assertEqual(runner.commands[0]["result"]["exit"], 7)


if __name__ == "__main__":
    unittest.main()
