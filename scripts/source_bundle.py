"""Project a product-specific locked native workspace from present tracked and untracked sources."""
from pathlib import Path
import os
import re
import shutil
import subprocess
import sys
import tomllib


def source_paths(root, paths):
    """Read the complete source worktree without changing its Git index."""
    output = subprocess.check_output(
        ["git", "ls-files", "--cached", "--others", "--exclude-standard", "-z", "--", *paths],
        cwd=root)
    candidates = {os.fsdecode(name) for name in output.split(b"\0") if name}
    return sorted(name for name in candidates
                  if (root / name).is_file() or (root / name).is_symlink())


def project_lock(native, project):
    # Project the one workspace onto the exported sources. Cargo can
    # prune unused lock entries, but cannot change a selected pin.
    manifest = native / 'Cargo.toml'
    member = {"apps/sub": "direct", "apps/sub_ind": "independent"}[project]
    workspace = tomllib.loads(manifest.read_text())
    if set(workspace) != {"workspace"} or set(workspace["workspace"]) != {"resolver","members","default-members"}:
        raise ValueError("unexpected workspace structure")
    members = ["core","platform",member]
    if not set(members) <= set(workspace["workspace"]["members"]):
        raise ValueError("missing workspace member")
    resolver = workspace["workspace"]["resolver"]
    if resolver != "3":
        raise ValueError("unreviewed Cargo resolver")
    manifest.write_text(f'[workspace]\nresolver = "3"\nmembers = {members!r}\n')
    def packages():
        return {(p['name'], p['version'], p.get('source'), p.get('checksum')) for p in
                tomllib.loads((native / 'Cargo.lock').read_text())['package']}
    pinned = packages()
    metadata = ['cargo','metadata','--offline','--format-version','1','--filter-platform',
                'x86_64-pc-windows-msvc' if os.name == 'nt' else 'x86_64-unknown-linux-gnu']
    subprocess.run(metadata, cwd=native, check=True, stdout=subprocess.DEVNULL)
    if not packages() <= pinned:
        raise ValueError("projection changed locked dependencies")
    subprocess.run([*metadata, "--locked"], cwd=native, check=True, stdout=subprocess.DEVNULL)


def bundle(product, output):
    root = Path(__file__).resolve().parents[1]
    crate = {"sub": "direct", "sub_ind": "independent"}[product]
    paths = ["scripts/sign.ps1",
             "native/Cargo.toml", "native/Cargo.lock", "native/rust-toolchain.toml"]
    for name in ("core", "platform", crate):
        paths += [f"native/{name}/src", f"native/{name}/Cargo.toml"]
    for path in source_paths(root, paths):
        dest = output / path
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(root / path, dest, follow_symlinks=False)
    native = output / "native"
    for name in ("platform", crate):
        manifest = native / name / "Cargo.toml"
        text = manifest.read_text()
        expected = tomllib.loads(text)
        for key in ("example", "test", "dev-dependencies"):
            expected.pop(key, None)
        sections = re.split(r"(?m)(?=^\[)", text)
        text = "".join(part for part in sections if not part.startswith(
            ("[[example]]", "[[test]]", "[dev-dependencies]")))
        if tomllib.loads(text) != expected:
            raise ValueError(f"unsafe product projection for {name}")
        manifest.write_text(text.rstrip() + "\n")
    project_lock(native, "apps/" + product)


if __name__ == "__main__":
    bundle(sys.argv[1], Path(sys.argv[2]))
