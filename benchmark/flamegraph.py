import gzip
import json
import os
import shutil
import subprocess
import sys
from collections import Counter
from pathlib import Path

OUTPUT = Path("target/flamegraphs")


def tool(binary, package):
    installed = shutil.which(binary)
    if installed:
        return installed
    root = OUTPUT / "tools"
    path = root / "bin" / binary
    if not path.is_file():
        subprocess.run(
            ["cargo", "install", "--debug", "--locked", "--root", root, "--bin", binary, package],
            check=True,
        )
    return path


def build(bench):
    messages = subprocess.check_output([
        "cargo", "build", "--locked", "--features", "benchmarks", "--bench", bench, "--bin", "ocg",
        "--message-format=json-render-diagnostics",
    ])
    binaries = {}
    for line in messages.splitlines():
        artifact = json.loads(line)
        if artifact.get("executable"):
            binaries[artifact["target"]["name"]] = artifact["executable"]
    return binaries[bench], binaries["ocg"]


def fold(profile, symbols, process):
    names = symbols["string_table"]
    tables = {}
    for lib in symbols["data"]:
        entries = lib["symbol_table"]
        tables[lib["code_id"]] = {
            address: names[entries[index]["symbol"]]
            for address, index in lib["known_addresses"]
        }
    libraries = [tables.get(lib.get("codeId"), {}) for lib in profile["libs"]]
    stacks = Counter()
    for thread in profile["threads"]:
        if thread["processName"] != process:
            continue
        frame = thread["frameTable"]
        func = thread["funcTable"]
        resources = thread["resourceTable"]["lib"]
        labels = []
        for address, index in zip(frame["address"], frame["func"]):
            label = thread["stringArray"][func["name"][index]]
            resource = func["resource"][index]
            if resource >= 0 and resources[resource] is not None:
                label = libraries[resources[resource]].get(address, label)
            labels.append(label.replace(";", ","))
        table = thread["stackTable"]
        samples = thread["samples"]
        for stack, cpu in zip(samples["stack"], samples["threadCPUDelta"]):
            if stack is None or not cpu:
                continue
            path = []
            while stack is not None:
                path.append(labels[table["frame"][stack]])
                stack = table["prefix"][stack]
            stacks[";".join(reversed(path))] += cpu
    return stacks


def render(path, inferno, process):
    with gzip.open(path, "rt") as source, path.with_suffix(".syms.json").open() as sidecar:
        profile = json.load(source)
        stacks = fold(profile, json.load(sidecar), process)
    if not stacks:
        sys.exit(f"No CPU samples recorded for {process}")
    base = path.with_suffix("")
    folded = base.with_suffix(".folded")
    with folded.open("w") as output:
        for stack, cpu in stacks.items():
            print(stack, cpu, file=output)
    unit = profile["meta"]["sampleUnits"]["threadCPUDelta"]
    svg = subprocess.check_output([
        inferno, "--deterministic", "--colors", "rust", "--width", "1600",
        "--countname", f"CPU {unit}", "--title", f"OCG / {base.stem}", folded,
    ])
    base.with_suffix(".svg").write_bytes(svg)
    print(base.with_suffix(".svg"))


def record(section, *args):
    bench = {"search": "backend", "concurrent": "database_writes", "throughput": "backend"}[section]
    OUTPUT.mkdir(parents=True, exist_ok=True)
    executable, host = build(bench)
    samply = tool("samply", "samply@0.13.1")
    inferno = tool("inferno-flamegraph", "inferno@0.12.8")
    path = OUTPUT / f"{section}.json.gz"
    with (OUTPUT / f"{section}.log").open("w") as log:
        subprocess.run(
            [samply, "record", "--save-only", "--unstable-presymbolicate",
             "--output", path, executable, section, *args],
            env=dict(os.environ, OCG_BIN=host), stdout=log, check=True,
        )
    # Only throughput launches a separate OCG host. Exclude the client and metadata helpers.
    render(path, inferno, Path(host if section == "throughput" else executable).name)


if __name__ == "__main__":
    record(*sys.argv[1:])
