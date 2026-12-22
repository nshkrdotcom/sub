"""Project a product-specific locked native workspace from tracked sources."""
from pathlib import Path
import os
import shutil
import subprocess
import sys
import tomllib


def project_lock(native, project):
    # Project the one workspace onto the exported sources. Cargo can
    # prune unused lock entries, but cannot change a selected pin.
    manifest = native / 'Cargo.toml'
    other = 'independent' if project == 'apps/sub' else 'direct'
    manifest.write_text(manifest.read_text().replace(', "agent"', '').replace(', "'+other+'"', ''))
    def packages():
        return {(p['name'], p['version'], p.get('checksum')) for p in
                tomllib.loads((native / 'Cargo.lock').read_text())['package']}
    pinned = packages()
    subprocess.run(['cargo','metadata','--offline','--format-version','1','--filter-platform',
                    'x86_64-pc-windows-msvc' if os.name == 'nt' else 'x86_64-unknown-linux-gnu'],
                   cwd=native, check=True, stdout=subprocess.DEVNULL)
    if not packages() <= pinned:
        raise ValueError("projection changed locked dependencies")


def bundle(product, output):
    root = Path(__file__).resolve().parents[1]
    crate = {"sub": "direct", "sub_ind": "independent"}[product]
    paths = ["scripts/sign.ps1",
             "native/Cargo.toml", "native/Cargo.lock", "native/rust-toolchain.toml"]
    for name in ("core", "platform", crate):
        paths += [f"native/{name}/src", f"native/{name}/Cargo.toml"]
    tracked = subprocess.check_output(["git", "ls-files", "-z", "--", *paths], cwd=root)
    for path in filter(None, tracked.decode().split("\0")):
        dest = output / path
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(root / path, dest)
    native = output / "native"
    for name in ("platform", crate):
        manifest = native / name / "Cargo.toml"
        text = manifest.read_text()
        for section in ("[[example]]", "[[test]]", "[dev-dependencies]"):
            text = text.partition(section)[0]
        manifest.write_text(text.rstrip() + "\n")
    project_lock(native, "apps/" + product)


if __name__ == "__main__":
    bundle(sys.argv[1], Path(sys.argv[2]))
