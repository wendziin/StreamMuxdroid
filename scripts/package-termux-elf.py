#!/usr/bin/env python3
"""Package the transitive ELF dependencies of Termux executables."""
import re
import shutil
import subprocess
import sys
from pathlib import Path

SYSTEM = {
    "libc.so", "libm.so", "libdl.so", "liblog.so", "libandroid.so",
    "libz.so", "libOpenSLES.so", "libmediandk.so", "libvulkan.so",
    "libEGL.so", "libGLESv2.so", "libGLESv3.so", "libcamera2ndk.so",
}

# Termux ships compatibility shims with the same names as Android system
# libraries. The Termux binaries need them, but keeping the system name makes
# them shadow the device copy for the whole process: the linker then binds
# libhwui against the shim libmediandk, which lacks AMEDIAFORMAT_KEY_HEIGHT and
# breaks ffmpeg/ffprobe with "cannot locate symbol".
SHIMS = {
    "libandroid.so": "libtermux-android.so",
    "libmediandk.so": "libtermux-mediandk.so",
    # The device libvulkan drags the whole graphics stack (libui, libbinder,
    # libunwindstack); keep the self-contained Termux loader instead.
    "libvulkan.so": "libtermux-vulkan.so",
    # libavdevice now links libcamera2ndk, which pulls Android's runtime stack
    # (libandroid_runtime, libhwui, libunwindstack). Those system libs must keep
    # resolving against the device copies: Android's liblzma exports Xzs_* for
    # libunwindstack and libcrypto/libssl are BoringSSL, not Termux's OpenSSL.
    "liblzma.so": "libtermux-lzma.so",
    "libcrypto.so": "libtermux-crypto.so",
    "libssl.so": "libtermux-ssl.so",
}


def command(*args):
    return subprocess.check_output(args, text=True)


def package(prefix, destination, abi):
    machine, linker = {
        "arm64-v8a": ("AArch64", "/system/bin/linker64"),
        "armeabi-v7a": ("ARM", "/system/bin/linker"),
    }[abi]
    done = {}

    def resolve(name):
        if not re.fullmatch(r"lib[\w.+-]+\.so(?:\.[\w.+-]+)?", name):
            raise ValueError(f"Unsupported dependency name: {name}")
        file = prefix / "lib" / name
        for _ in range(16):
            if not file.is_symlink():
                return file if file.is_file() else None
            link = file.readlink()
            if link.is_absolute():
                file = prefix / link.relative_to("/data/data/com.termux/files/usr")
            else:
                file = file.parent / link
        raise ValueError(f"Symlink loop: {name}")

    def add(source, output, executable=False):
        resolved = source.resolve(strict=True)
        if not resolved.is_relative_to(prefix):
            raise ValueError(f"Unexpected path outside extracted packages: {source.name}")
        if output in done:
            if done[output] != resolved:
                raise ValueError(f"Conflicting ELF files for {output}")
            return
        header = command("readelf", "-h", str(resolved))
        if not re.search(r"Machine:\s*" + machine + r"\s*$", header, re.M) or not re.search(r"Type:\s*DYN", header):
            raise ValueError(f"Wrong architecture or ELF type: {source.name}")
        if executable and f"Requesting program interpreter: {linker}]" not in command("readelf", "-lW", str(resolved)):
            raise ValueError(f"Wrong Android linker: {source.name}")
        done[output] = resolved
        target = destination / output
        shutil.copyfile(resolved, target)
        target.chmod(0o755)
        options = []
        metadata = command("readelf", "-dW", str(resolved))
        if re.search(r"\((?:RUNPATH|RPATH)\)", metadata):
            options += ["--remove-rpath"]
        if not executable:
            options += ["--set-soname", output]
        for dependency in re.findall(r"\(NEEDED\).*?\[(.*?)\]", metadata):
            renamed = re.sub(r"(\.so)\..+$", r"\1", dependency)
            candidate = resolve(dependency)
            if renamed in SYSTEM:
                if candidate is not None and renamed in SHIMS:
                    renamed = SHIMS[renamed]
                else:
                    # System library always wins; just drop any version suffix.
                    if renamed != dependency:
                        options += ["--replace-needed", dependency, renamed]
                    continue
            if candidate is None:
                raise ValueError(f"Missing dependency of {source.name}: {dependency}")
            add(candidate, renamed)
            if renamed != dependency:
                options += ["--replace-needed", dependency, renamed]
        if options:
            subprocess.run(["patchelf", "--page-size", "16384", *options, str(target)], check=True)

    destination.mkdir(parents=True, exist_ok=True)
    for executable in ("node", "ffmpeg", "ffprobe"):
        add(prefix / "bin" / executable, f"lib{executable}.so", executable=True)
    print(f"{abi}: {len(done)} ELF files packaged")


if __name__ == "__main__":
    package(Path(sys.argv[1]).resolve(), Path(sys.argv[2]), sys.argv[3])
