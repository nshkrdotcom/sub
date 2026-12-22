"""Enforce the dependency-free, deterministic Rust policy boundary in CI."""
import json
from pathlib import Path
import re
import subprocess

metadata = json.loads(subprocess.check_output(
    ["cargo", "metadata", "--locked", "--format-version", "1", "--no-deps", "--manifest-path", str(Path(__file__).resolve().parent / "core/Cargo.toml")]
))
core, = [p for p in metadata["packages"] if p["name"] == "sub-core"]
if core["dependencies"] or core["id"] not in metadata["workspace_default_members"]:
    raise SystemExit("sub-core must be a dependency-free default member")
for product, excluded in [('sub-native','sub-independent'), ('sub-independent','sub-native')]:
    graph = subprocess.check_output(
        ['cargo','tree','--locked','-p',product,'--edges','normal,build','--prefix','none'],
        text=True).splitlines()
    names = {line.split()[0] for line in graph}
    if names & {excluded, 'sub-agent','tokio-rustls','rustls','ring'}:
        raise SystemExit(f"unexpected product dependency in {product}")
    print(product, sorted(names))

forbidden = re.compile(
    r"\b(?:fs|net|process|thread|os|io|env|sync|Instant|SystemTime|RandomState|"
    r"HashMap|HashSet|include|include_bytes|include_str|println|eprintln|dbg|"
    r"option_env|global_asm|asm|extern)\b|#\s*\[\s*path\s*="
)


def violation(text):
    code = re.sub(r'//[^\n]*|"(?:\\.|[^"\\])*"', "", text)
    return forbidden.search(code)


for example in [
    "use std::{fs as files};",
    "std::time::Instant::now()",
    "include!(path);",
    '#[path = "../shell.rs"] mod helper;',
    "mod helper { use std::time as t; pub fn read() { t::SystemTime::now(); } }",
]:
    if not violation(example):
        raise SystemExit("ineffective effect check")
for source in Path(core["manifest_path"]).parent.rglob("*.rs"):
    match = violation(source.read_text(encoding="utf-8"))
    if match:
        raise SystemExit(f"{source}: disallowed effect {match[0]}")
