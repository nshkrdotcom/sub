"""Linux-only systemd user-manager qualification. Run with the custody test binary."""
import errno
import os
from pathlib import Path
import select
import signal
import struct
import sys
import time
import uuid

import dbus


def frame(reader):
    size, = struct.unpack(">I", reader.read(4))
    assert size <= 32
    data = reader.read(size)
    assert len(data) == size
    return data


def verify_empty(events, directory):
    # The manager may remove the empty leaf between exit notification and read.
    changed = select.poll()
    changed.register(events, select.POLLPRI)
    while True:
        try:
            if b"populated 0" in os.pread(events, 4096, 0).splitlines():
                return
        except OSError as error:
            if error.errno != errno.ENODEV:
                raise
            assert os.readlink(f"/proc/self/fd/{directory}").endswith(" (deleted)")
            return
        assert changed.poll(1000), "delegated leaf still populated"


def qualify(exe, delegate, disconnect=False):
    name = "sub-custody-" + uuid.uuid4().hex + ".service"
    api = "org.freedesktop.systemd1"
    bus = dbus.SessionBus(private=True)
    manager = dbus.Interface(bus.get_object(api, "/org/freedesktop/systemd1"), api + ".Manager")
    r, tx = os.pipe()
    rx, w = os.pipe()
    err, log = os.pipe()
    with os.fdopen(r, "rb") as stdin, os.fdopen(w, "wb") as stdout, os.fdopen(log, "wb") as stderr:
        manager.StartTransientUnit(name, "fail", [
            ("ExecStart", dbus.Array([(exe, [exe, "owner", "service"], False)], signature="(sasb)")),
            ("Type", "exec"), ("ExitType", "main"), ("KillMode", "control-group"),
            ("Delegate", delegate), ("CollectMode", "inactive-or-failed"),
            ("TimeoutStopUSec", dbus.UInt64(1000000)),
            ("RuntimeMaxUSec", dbus.UInt64(12000000)),
            ("StandardInputFileDescriptor", dbus.types.UnixFd(stdin.fileno())),
            ("StandardOutputFileDescriptor", dbus.types.UnixFd(stdout.fileno())),
            ("StandardErrorFileDescriptor", dbus.types.UnixFd(stderr.fileno())),
        ], [])

    with (
        os.fdopen(rx, "rb") as reader,
        os.fdopen(tx, "wb", buffering=0) as writer,
        os.fdopen(err, "rb") as diagnostics,
    ):
        owner, = struct.unpack("<I", frame(reader))
        guardian = os.pidfd_open(owner)
        props = dbus.Interface(bus.get_object(api, manager.GetUnit(name)), dbus.PROPERTIES_IFACE)

        def get(key):
            return props.Get(api + ".Service", key)

        assert get("MainPID") == owner and get("ExitType") == "main"
        assert get("KillMode") == "control-group" and get("SendSIGKILL")
        assert get("Restart") == "no"
        granted = bool(get("Delegate"))
        assert granted == delegate
        group = Path("/sys/fs/cgroup" + get("ControlGroup"))
        assert group.name == name and str(owner) in (group / "cgroup.procs").read_text().split()
        leaf = group / f"custody-{owner}"
        assert not leaf.exists()
        bus.close()
        released = time.monotonic()
        if disconnect:
            writer.close()
        else:
            writer.write(struct.pack(">IB", 1, granted))
        if not delegate or disconnect:
            assert frame(reader) == b"unsupported" and reader.read() == b""
            assert b"Unsupported" in diagnostics.read()
            assert not leaf.exists()
            os.close(guardian)
            print("rejected before launch", "requester EOF" if disconnect else "no delegation")
            return

        root, child = struct.unpack("<II", frame(reader))
        fds = [guardian, os.pidfd_open(root), os.pidfd_open(child)]
        assert os.getpgid(root) == root and os.getsid(child) == child
        assert set((leaf / "cgroup.procs").read_text().split()) == {str(root), str(child)}
        directory = os.open(leaf, os.O_DIRECTORY)
        events = os.open("cgroup.events", os.O_RDONLY, dir_fd=directory)
        assert b"populated 1" in os.pread(events, 4096, 0).splitlines()
        assert not select.select(fds, [], [], 0)[0]
        start = time.monotonic()
        signal.pidfd_send_signal(guardian, signal.SIGKILL)
        for fd in fds:
            assert select.select([fd], [], [], 3)[0]
            os.close(fd)
        elapsed = time.monotonic() - start
        assert time.monotonic() - released < 3
        verify_empty(events, directory)
        os.close(events)
        os.close(directory)
        print(f"guardian, root and setsid descendant exited, leaf empty, exit observed in {elapsed*1000:.2f} ms")


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    signal.alarm(25)
    binary = str(Path(sys.argv[1]).resolve(strict=True))
    qualify(binary, False)
    qualify(binary, True, disconnect=True)
    qualify(binary, True)
