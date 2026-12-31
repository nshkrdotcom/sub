"""Build a host manifest from actual local sources and selected installed tools.

Remote profile/deployment data and detached package receipts are supplied as
closed configuration, never invented by this producer. Missing tools fail.
"""
from pathlib import Path
import argparse
import importlib.util
import sys

source = Path(__file__).resolve().parent / "runner.py"
spec = importlib.util.spec_from_file_location("sub_foundation_runner", source)
runner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runner)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--repositories", required=True)
    parser.add_argument("--configuration", required=True)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    root, output = Path(args.repositories), Path(args.output)
    runner.require(root.is_absolute() and output.is_absolute() and not output.exists(), "absolute sources and fresh output")
    config = runner.load(args.configuration)
    runner.require(set(config) == {"tools", "seed", "tool_ms", "remote", "packages"}, "exact host configuration")
    runner.require(runner.seed_valid(config["seed"]), "bounded UInt32 seed")
    runner.require(type(config["tool_ms"]) is int and 1000 <= config["tool_ms"] <= 1800000, "finite command watchdog")
    runner.require(set(config["tools"]) == {"python", "elixir", "mix", "cargo", "rustc"}, "complete selected tools")
    tools = {}
    for name, requested in config["tools"].items():
        selected = Path(requested)
        runner.require(selected.is_absolute(), "select an actual absolute installed tool")
        selected = selected.resolve(strict=True)
        tools[name] = {"path": str(selected), "sha256": runner.digest(runner.read(selected, 536870912))}
    record = {"schema": "sub.foundation.host/1", "target": runner.native_identity()["target"],
        "seed": config["seed"], "tools": tools, "repositories": {}, "watchdogs": {"tool_ms": config["tool_ms"]},
        "remote": config["remote"], "packages": config["packages"]}
    for name in runner.REPOSITORIES:
        repository = root / name
        runner.require(not output.is_relative_to(repository), "host output must be outside source hash domains")
        record["repositories"][name] = {"root": str(repository), "source_sha256": runner.digest(runner.canonical(runner.tree(repository)))}
    runner.require(root / "sub" == runner.ROOT, "use the actual owning checkout")
    runner.require(tools["python"]["sha256"] == runner.digest(runner.read(Path(sys.executable).resolve(), 536870912)), "run with the selected Python")
    runner.write(output, record)
    runner.validate_host(output)


if __name__ == "__main__":
    main()
