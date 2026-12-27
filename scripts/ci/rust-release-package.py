"""Select one tagged Rust crate and wait for its workspace dependencies to publish."""

import argparse
import json
import subprocess
import sys
import time
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen


RELEASE_CRATES = {"hexane", "automerge", "automerge-sync", "automerge-test"}
RUST_DIR = Path(__file__).resolve().parents[2] / "rust"


def release_plan(tag, metadata):
    crates = {
        crate["name"]: crate
        for crate in metadata["packages"]
        if crate["name"] in RELEASE_CRATES
    }
    tags = {f"rust/{name}-{crate['version']}": name for name, crate in crates.items()}
    if tag not in tags:
        raise ValueError(f"Invalid Rust release tag {tag!r}; expected one of: {', '.join(sorted(tags))}")

    name = tags[tag]
    dependencies = set()
    for dep in crates[name]["dependencies"]:
        # Path-only dev dependencies aren't shipped (automerge uses automerge-test
        # in tests, but automerge-test depends on automerge for its release).
        if dep["kind"] == "dev" or not dep.get("path") or dep["name"] not in crates:
            continue
        dependency = crates[dep["name"]]
        if Path(dep["path"]) == Path(dependency["manifest_path"]).parent:
            dependencies.add((dependency["name"], dependency["version"]))
    return name, sorted(dependencies)


def is_indexed(name, version):
    # The allowlisted crate names are lowercase and at least four characters long.
    request = Request(
        f"https://index.crates.io/{name[:2]}/{name[2:4]}/{name}",
        headers={"Cache-Control": "no-cache"},
    )
    try:
        with urlopen(request, timeout=10) as index:
            return any(
                entry["vers"] == version and not entry["yanked"]
                for entry in map(json.loads, index)
            )
    except HTTPError as error:
        if error.code == 404:
            return False
        raise


def wait_for_dependencies(dependencies, timeout=20 * 60, interval=20):
    deadline = time.monotonic() + timeout
    for name, version in dependencies:
        while True:
            try:
                if is_indexed(name, version):
                    break
            except (OSError, ValueError) as error:
                print(f"Could not read the crates.io index for {name}: {error}", file=sys.stderr)

            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError(
                    f"{name}@{version} is not available on crates.io. Check its release "
                    "and rerun this workflow after the dependency is available."
                )
            print(f"Waiting for {name}@{version} on crates.io", file=sys.stderr)
            time.sleep(min(interval, remaining))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("tag")
    args = parser.parse_args()
    metadata = json.loads(
        subprocess.check_output(
            ["cargo", "metadata", "--no-deps", "--format-version", "1"], cwd=RUST_DIR
        )
    )
    try:
        package, dependencies = release_plan(args.tag, metadata)
        wait_for_dependencies(dependencies)
    except (ValueError, TimeoutError) as error:
        parser.exit(1, f"{error}\n")
    print(package)


if __name__ == "__main__":
    main()
