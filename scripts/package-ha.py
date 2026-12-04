"""Build a native ARM64 local-app bundle without publishing or activating it."""

import argparse
import hashlib
import json
import re
import shutil
import subprocess
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo

import yaml

ROOT = Path(__file__).resolve().parents[1]


def command(*args):
    return subprocess.check_output(args, cwd=ROOT, text=True).strip()


def build():
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", default="dist-ha")
    args = parser.parse_args()
    output = (ROOT / args.output).resolve()
    assert output.is_relative_to(ROOT) and not output.exists()
    assert command("uname", "-m") == "aarch64", "Use the native ARM64 CI runner"
    source = ROOT / "packaging/ha"
    config = yaml.safe_load((source / "config.yaml").read_text())
    upstream = yaml.safe_load((ROOT / "addon/config.yaml").read_text())
    assert config["schema"] == upstream["schema"]
    assert config["boot"] == "manual" and "image" not in config and config["arch"] == ["aarch64"]
    version = config["version"]
    revision = command("git", "rev-parse", "HEAD")
    assert re.fullmatch(r"[a-f0-9]{40}", revision)
    output.mkdir()
    bundle = output / config["slug"]
    (bundle / "bin").mkdir(parents=True)
    base = "ghcr.io/home-assistant/aarch64-base-debian:bookworm"
    rust = "rust:1-bookworm"
    for image in (base, rust):
        subprocess.run(["docker", "pull", image], check=True)
        assert command("docker", "image", "inspect", "--format", "{{.Architecture}}", image) == "arm64"
    pinned_base = json.loads(command("docker", "image", "inspect", base))[0]["RepoDigests"][0]
    pinned_rust = json.loads(command("docker", "image", "inspect", rust))[0]["RepoDigests"][0]
    builder = "govee-ha-builder:" + revision[:12]
    subprocess.run(["docker", "build", "--file", str(source / "Dockerfile.builder"),
        "--build-arg", "RUST_FROM=" + pinned_rust, "--build-arg", "PACKAGE_VERSION=" + version,
        "--tag", builder, "."], cwd=ROOT, check=True)
    container = command("docker", "create", builder, "/bin/true")
    try:
        for src, dst in (("/work/target/release/govee", bundle / "bin/govee"),
                         ("/work/dependency-tree.txt", output / "dependency-tree.txt")):
            subprocess.run(["docker", "cp", f"{container}:{src}", str(dst)], check=True)
    finally:
        subprocess.run(["docker", "rm", container], check=True)
    for name in ("config.yaml", "run.sh", "README.md"):
        shutil.copyfile(source / name, bundle / name)
    for name in ("AmazonRootCA1.pem", "LICENSE.md"):
        shutil.copyfile(ROOT / name, bundle / name)
    shutil.copytree(ROOT / "assets", bundle / "assets")
    dockerfile = (source / "Dockerfile.runtime").read_text().replace("@@BASE@@", pinned_base).replace("@@VERSION@@", version).replace("@@REVISION@@", revision)
    (bundle / "Dockerfile").write_text(dockerfile)
    assert "ARG BUILD_FROM" not in dockerfile and "FROM " + pinned_base in dockerfile
    binary_hash = hashlib.sha256((bundle / "bin/govee").read_bytes()).hexdigest()
    receipt = {"version": version, "revision": revision, "architecture": "aarch64", "platform": "linux/arm64",
        "builder": pinned_rust, "base": pinned_base, "binary_sha256": binary_hash,
        "boot": "manual", "credentials_included": False, "rust_compilation_on_ha": False,
        "supervisor_build_override_tested": True, "deprecated_build_yaml": False}
    (bundle / "BUILD.json").write_text(json.dumps(receipt, indent=2) + "\n")
    files = sorted(p for p in bundle.rglob("*") if p.is_file())
    hashes = [f"{hashlib.sha256(path.read_bytes()).hexdigest()}  {path.relative_to(bundle).as_posix()}" for path in files]
    (bundle / "SHA256SUMS").write_text("\n".join(hashes) + "\n")
    image = "govee2mqtt-ha-startup:" + version
    # Match the Supervisor's fallback build arguments. An injected Alpine base
    # must not replace the pinned Debian runtime needed by this glibc binary.
    subprocess.run(["docker", "build", "--tag", image,
        "--build-arg", "BUILD_FROM=ghcr.io/home-assistant/base:latest",
        "--build-arg", "BUILD_ARCH=aarch64", "--build-arg", "BUILD_VERSION=" + version,
        str(bundle)], check=True)
    inspect = json.loads(command("docker", "image", "inspect", image))[0]
    assert inspect["Architecture"] == "arm64" and inspect["Config"]["Labels"]["io.hass.arch"] == "aarch64"
    assert inspect["Config"]["Labels"]["io.hass.base.name"] == "debian"
    assert not (bundle / "build.yaml").exists()
    observed = command("docker", "run", "--rm", "--network=none", "--entrypoint", "/app/govee", image, "--version")
    assert version in observed
    receipt.update(image=image, image_id=inspect["Id"], version_output=observed)
    archive = output / f"govee2mqtt-startup-{version}-aarch64.zip"
    with ZipFile(archive, "w", ZIP_DEFLATED) as result:
        for path in sorted(p for p in bundle.rglob("*") if p.is_file()):
            info = ZipInfo(path.relative_to(output).as_posix(), date_time=(1980, 1, 1, 0, 0, 0))
            info.compress_type = ZIP_DEFLATED
            info.external_attr = (0o755 if path.name in {"run.sh", "govee"} else 0o644) << 16
            result.writestr(info, path.read_bytes())
    receipt.update(archive=archive.name, archive_sha256=hashlib.sha256(archive.read_bytes()).hexdigest())
    (output / "package.json").write_text(json.dumps(receipt, indent=2) + "\n")
    print(json.dumps(receipt))


if __name__ == "__main__":
    build()
