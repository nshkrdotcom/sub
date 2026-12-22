"""Run one CI test project with the other product absent from its source tree."""
from pathlib import Path
import os
import shutil
import subprocess
import sys
import tempfile
import tomllib

root = Path(__file__).resolve().parents[1]
project, = sys.argv[1:]
sources = {
    'core/sub_core': ['native/tests/contracts/sp2.json'],
    'apps/sub': ['scripts', 'native/Cargo.toml', 'native/Cargo.lock', 'native/rust-toolchain.toml', 'native/core', 'native/platform',
                 'native/direct', 'native/examples', 'native/tests'],
    'apps/sub_ind': ['scripts', 'native/Cargo.toml', 'native/Cargo.lock', 'native/rust-toolchain.toml', 'native/core', 'native/platform',
                     'native/independent', 'native/examples', 'native/tests/contracts.rs',
                     'native/tests/contracts', 'native/tests/retention.rs'],
}
files = subprocess.check_output(['git','ls-files','-z','--',project,'core/sub_core',
                                 *sources[project]], cwd=root).decode().split(chr(0))
with tempfile.TemporaryDirectory(prefix='sub-source-') as tmp:
    for f in filter(None,files):
        dest = Path(tmp)/f
        dest.parent.mkdir(parents=True,exist_ok=True)
        shutil.copyfile(root/f,dest)
    if project != 'core/sub_core':
        # Project the one workspace onto the exported sources. Cargo can
        # prune unused lock entries, but cannot change a selected pin.
        native = Path(tmp) / 'native'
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
        assert packages() <= pinned
        subprocess.run(['cargo', 'tree', '--locked', '--depth', '1'], cwd=native, check=True)
    if os.getenv('SUB_OFFLINE'):
        # The installed driver runs each Mix suite at the signed source root.
        # Keep its signing context and avoid running the suites twice.
        sys.exit(0)
    env = dict(os.environ, MIX_ENV='test', MIX_DEPS_PATH=os.environ.get('MIX_DEPS_PATH', str(root/project/'deps')),
               CARGO_TARGET_DIR=os.environ.get('CARGO_TARGET_DIR',str(Path(tmp)/'target')))
    if project == 'core/sub_core':
        env['RUSTUP_TOOLCHAIN'] = 'absent'
    mix = shutil.which('mix.bat' if os.name == 'nt' else 'mix')
    subprocess.run([mix,'test','--warnings-as-errors'],cwd=Path(tmp)/project,env=env,check=True)
