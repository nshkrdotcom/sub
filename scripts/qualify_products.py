"""Assemble clean Independent and combined consumer releases and run bundled ERTS."""
from pathlib import Path
import os
import shutil
import subprocess
import tempfile
import json

ROOT = Path(__file__).resolve().parents[1]
WIN = os.name == 'nt'
mix = shutil.which('mix.bat' if WIN else 'mix')
for consumer, name, apps in [('ind_only', 'Independent', ['sub_ind']),
                             ('combined', 'Combined', ['sub_ind', 'sub'])]:
    with tempfile.TemporaryDirectory(prefix='sub-release-') as tmp:
        output = Path(tmp) / 'release'
        # The output must be a new release, not a new compiler/dependency cache.
        # The consumer's normal production build owns its compiled artifacts.
        env = dict(os.environ, MIX_ENV='prod')
        env.pop('MIX_BUILD_PATH', None)
        subprocess.run([mix, 'release', '--path', output], check=True, env=env,
                       cwd=ROOT / 'integration' / consumer)
        assert len(list((output/'lib').glob('sub_core-*'))) == 1
        for app, product in [('sub', 'subd'), ('sub_ind', 'subd_ind')]:
            dirs = list((output/'lib').glob(app+'-*'))
            assert len(dirs) == int(app in apps)
            if dirs:
                priv = dirs[0]/'priv'
                assert sorted(p.name for p in priv.iterdir()) == ['installed-native.json','native']
                manifest = json.loads((priv/'installed-native.json').read_bytes())
                assert manifest['product'] == product
                assert [p.name for p in (priv/'native').iterdir()] == [manifest['name']]
        runtime = {k:v for k,v in os.environ.items() if not k.upper().startswith(
            ('SUB_', 'MIX_', 'HEX_', 'CARGO_', 'RUST', 'ERL_', 'ELIXIR_', 'RELEASE_'))}
        runtime['PATH'] = str(Path(os.environ['SystemRoot'])/'System32') if WIN else '/usr/bin:/bin'
        launcher = output / 'bin' / (name.lower()+'_consumer'+('.bat' if WIN else ''))
        expr = name+'Consumer.verify()'
        cmd = [launcher, 'eval', expr]
        if WIN:
            cmd = f'"{os.environ["SystemRoot"]}\\System32\\cmd.exe" /d /s /c ""{launcher}" eval "{expr}""'
        subprocess.run(cmd, check=True, env=runtime, cwd=tmp, timeout=90)
        print(f"{name} bundled ERTS and product closure passed", flush=True)
