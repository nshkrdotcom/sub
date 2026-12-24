"""Compile one source product with the other product absent from its tree."""
from pathlib import Path
import os
import shutil
import subprocess
import sys
import tempfile
from source_bundle import project_lock, source_paths

root = Path(__file__).resolve().parents[1]
project, = sys.argv[1:]
sources = {
    'core/sub_core': ['native/tests/contracts/frames.json'],
    'apps/sub': ['scripts', 'native/Cargo.toml', 'native/Cargo.lock', 'native/rust-toolchain.toml', 'native/core', 'native/platform',
                 'native/direct', 'native/examples', 'native/tests'],
    'apps/sub_ind': ['scripts', 'native/Cargo.toml', 'native/Cargo.lock', 'native/rust-toolchain.toml', 'native/core', 'native/platform',
                     'native/independent', 'native/examples', 'native/tests/contracts.rs',
                     'native/tests/contracts', 'native/tests/retention.rs'],
}
files = source_paths(root, [project, 'core/sub_core', *sources[project]])
with tempfile.TemporaryDirectory(prefix='sub-source-') as tmp:
    for f in files:
        dest = Path(tmp)/f
        dest.parent.mkdir(parents=True,exist_ok=True)
        shutil.copy2(root/f,dest,follow_symlinks=False)
    if project != 'core/sub_core':
        native = Path(tmp) / "native"
        project_lock(native, project)
        subprocess.run(['cargo', 'tree', '--locked', '--offline', '--depth', '1'], cwd=native, check=True)
    # A detached compilation is the isolation witness, not a duplicate run of
    # all checkout tests. Reuse downloaded packages and Cargo dependencies, but
    # never the checkout's BEAM output. Offline mode must not skip compilation.
    env = dict(os.environ, MIX_ENV='prod',
               MIX_DEPS_PATH=os.environ.get('MIX_DEPS_PATH', str(root / project / 'deps')),
               CARGO_TARGET_DIR=os.environ.get('CARGO_TARGET_DIR', str(root / 'native/target')))
    env.pop('MIX_BUILD_PATH', None)
    if project == 'core/sub_core':
        env['RUSTUP_TOOLCHAIN'] = 'absent'
    mix = shutil.which('mix.bat' if os.name == 'nt' else 'mix')
    subprocess.run([mix, 'compile', '--warnings-as-errors'], cwd=Path(tmp) / project,
                   env=env, check=True)
