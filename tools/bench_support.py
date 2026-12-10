"""Build locked Criterion targets and record the CPU used for a benchmark."""

import json
import os
from pathlib import Path
import platform
import subprocess


REPO = Path(__file__).resolve().parents[1]
TRACE = REPO / "calibration/simpa-1s.json"


def bench_executable(target, features):
    command = ["cargo", "bench", "--locked", "--bench", target, "--features", features,
               "--no-run", "--message-format=json-render-diagnostics"]
    output = subprocess.check_output(command, cwd=REPO, text=True)
    for line in output.splitlines():
        item = json.loads(line)
        if item.get("executable") and item["target"]["name"] == target:
            return Path(item["executable"])
    raise RuntimeError(f"Cargo did not produce the {target} benchmark")


def host_cpu():
    if os.name == "nt":
        import ctypes
        import winreg

        with winreg.OpenKey(winreg.HKEY_LOCAL_MACHINE, r"HARDWARE\DESCRIPTION\System\CentralProcessor\0") as key:
            model = winreg.QueryValueEx(key, "ProcessorNameString")[0].strip()
        process = ctypes.c_size_t()
        system = ctypes.c_size_t()
        if not ctypes.windll.kernel32.GetProcessAffinityMask(
            ctypes.c_void_p(-1), ctypes.byref(process), ctypes.byref(system)
        ):
            raise OSError("GetProcessAffinityMask failed")
        return model, [i for i in range(process.value.bit_length()) if process.value >> i & 1]
    model = next((line.split(":", 1)[1].strip() for line in Path("/proc/cpuinfo").read_text().splitlines()
                  if line.startswith("model name")), platform.machine())
    return model, sorted(os.sched_getaffinity(0))
