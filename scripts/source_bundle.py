"""Project a product-specific locked native workspace from present tracked and untracked sources."""
from pathlib import Path
import os
import subprocess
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
