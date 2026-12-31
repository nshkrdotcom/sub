"""Actual fixed shell adapter commitments, without a PowerShell pass claim."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest

OWNER = Path(__file__).absolute().with_name("native_scope.py")
SHELL = Path(__file__).absolute().with_name("native_scope_shell.py")


class NativeScopeShellTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory(prefix="sub-native-shell-")
        self.root = Path(self.directory.name).absolute()
        self.python = Path(getattr(sys, "_base_executable", sys.executable)
            if os.name == "nt" else sys.executable).absolute()
        self.children = []
        self.addCleanup(self.cleanup)

    def cleanup(self):
        if any(child.poll() is None for child in self.children):
            self.directory._finalizer.detach()
        else:
            self.directory.cleanup()

    def run_command(self, source, end=None, helper_hash=None):
        python = dict(path=str(self.python), sha256=hashlib.sha256(self.python.read_bytes()).hexdigest())
        value = dict(schema="snake.native-scope.command/1", executable=python, python=python,
            args=["-I", "-S", "-B", "-c", source], cwd=str(self.root), environment={}, timeout_ms=5000,
            original_end_monotonic_ns=end if end is not None else time.monotonic_ns() + 5_000_000_000,
            stdout=str(self.root / "stdout"), stderr=str(self.root / "stderr"), receipt=str(self.root / "result.json"))
        raw = json.dumps(value, separators=(",", ":")).encode()
        path = self.root / "input.json"
        path.write_bytes(raw)
        original = subprocess.Popen([str(self.python), "-I", "-S", "-B", str(SHELL), str(OWNER),
            helper_hash or hashlib.sha256(OWNER.read_bytes()).hexdigest(), str(path), hashlib.sha256(raw).hexdigest()],
            stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        self.children.append(original)
        stdout, stderr = original.communicate(timeout=10)
        markers = [line.decode("ascii").split(" ") for line in stdout.splitlines() if line.startswith(b"SUB_NATIVE_SCOPE ")]
        return original, value, markers, stderr

    def commitment(self, original, supplied, markers, stderr):
        self.assertEqual(original.returncode, 0, stderr.decode())
        self.assertEqual(stderr, b"")
        marker, = markers
        self.assertEqual(len(marker), 15)
        self.assertEqual(marker[:2], ["SUB_NATIVE_SCOPE", "1"])
        self.assertEqual(int(marker[2]), original.pid)
        self.assertEqual(int(marker[3]), supplied["original_end_monotonic_ns"])
        self.assertEqual(marker[4], hashlib.sha256((self.root / "input.json").read_bytes()).hexdigest())
        self.assertEqual(marker[5], hashlib.sha256((self.root / "result.json").read_bytes()).hexdigest())
        self.assertEqual(marker[6], hashlib.sha256((self.root / "result.json.ownership.json").read_bytes()).hexdigest())
        owned = json.loads((self.root / "result.json.ownership.json").read_text())
        self.foundation_observations = dict(commitment=marker, ownership=owned)
        return marker, owned

    def test_actual_target_pid_and_two_channels_are_committed_after_original_retirement(self):
        original, supplied, markers, stderr = self.run_command("import os,sys;print(os.getpid());sys.stderr.write('native-error')")
        marker, owned = self.commitment(original, supplied, markers, stderr)
        command, = owned["commands"]
        self.assertTrue(command["retired"] and command["root_exit_observed"])
        self.assertTrue(command["target"]["wait_observed"])
        self.assertEqual(int((self.root / "stdout").read_text().strip()), command["target"]["os_pid"])
        self.assertNotEqual(command["target"]["os_pid"], command["os_pid"])
        self.assertNotEqual(command["target"]["os_pid"], original.pid)
        self.assertEqual(marker[7:11], ["exited", "0", "1", "1"])
        for path, digest_index, count_index in (("stdout", 11, 12), ("stderr", 13, 14)):
            data = (self.root / path).read_bytes()
            self.assertEqual(marker[digest_index], hashlib.sha256(data).hexdigest())
            self.assertEqual(int(marker[count_index]), len(data))

    def test_retired_nonzero_target_stays_a_failed_logical_command(self):
        original, supplied, markers, stderr = self.run_command("import sys;print('negative');sys.stderr.write('refused');sys.exit(17)")
        marker, owned = self.commitment(original, supplied, markers, stderr)
        self.assertEqual(marker[7:11], ["exited", "17", "0", "1"])
        self.assertFalse(owned["logical_success"])
        self.assertEqual(owned["commands"][0]["target"]["exit_code"], 17)

    def test_original_expiry_never_becomes_an_effect_or_a_positive_commitment(self):
        application = self.root / "application-effect"
        original, supplied, markers, stderr = self.run_command(
            "from pathlib import Path;Path(" + repr(str(application)) + ").write_text('late')", time.monotonic_ns() - 1)
        marker, owned = self.commitment(original, supplied, markers, stderr)
        self.assertFalse(application.exists())
        self.assertEqual(marker[7:11], ["failed", str(-2**31), "0", "0"])
        self.assertEqual(owned["commands"], [])

    def test_wrong_owner_source_pin_refuses_before_native_target_acquisition(self):
        application = self.root / "application-effect"
        original, _, markers, _ = self.run_command(
            "from pathlib import Path;Path(" + repr(str(application)) + ").write_text('bad')", helper_hash="0" * 64)
        self.assertNotEqual(original.returncode, 0)
        self.assertEqual(markers, [])
        self.assertFalse(application.exists())
        self.assertFalse((self.root / "result.json").exists())


if __name__ == "__main__":
    unittest.main()
