"""Assemble clean Independent and combined consumer releases and run bundled ERTS."""
from pathlib import Path
import os
import shutil
import subprocess
import tempfile
import json
import hashlib
import sys

ROOT = Path(__file__).resolve().parents[1]
WIN = os.name == 'nt'
mix = shutil.which('mix.bat' if WIN else 'mix')
# The service is a separate installed product. Never put TLS in subd or
# either Mix release's private directory.
native = ROOT / "native"
subprocess.run(["cargo","fmt","-p","sub-agent","--check"], cwd=native, check=True)
for args in [["clippy","--all-targets","--","-D","warnings"],["test"], ["build","--release","--bin","sub-agent"]]:
    subprocess.run(["cargo", args[0], "--locked", "-p", "sub-agent", *args[1:]], cwd=native, check=True)
agent = Path(os.environ.get("CARGO_TARGET_DIR",native/"target"))/"release"/("sub-agent.exe" if WIN else "sub-agent")
if WIN and os.getenv("SUB_DEV_SIGNING")=="required":
    subprocess.run(["powershell.exe","-NoProfile","-NonInteractive","-File",os.environ["SUB_DEV_SIGN_SCRIPT"],"-Path",agent,"-VerifyOnly"],check=True)
print("Qualified agent",agent,hashlib.sha256(agent.read_bytes()).hexdigest(),flush=True)
if os.environ.get("SUB_OFFLINE"):
    for project in ["core/sub_core", "apps/sub", "apps/sub_ind"]:
        env = dict(os.environ, SUB_TEST_PEER_BUILD="1" if project == "apps/sub_ind" else "0")
        env.pop("MIX_BUILD_PATH", None)
        subprocess.run([sys.executable, "scripts/isolated.py", project], cwd=ROOT, env=env, check=True)
for consumer, name, apps in [('ind_only', 'Independent', ['sub_ind']),
                             ('combined', 'Combined', ['sub_ind', 'sub'])]:
    with tempfile.TemporaryDirectory(prefix='sub-release-') as tmp:
        output = Path(tmp) / 'release'
        env = dict(os.environ, MIX_ENV='prod', MIX_BUILD_PATH=str(Path(tmp) / 'build'))
        subprocess.run([mix, 'deps.get', '--check-locked'], check=True, env=env,
                       cwd=ROOT / 'integration' / consumer)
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
