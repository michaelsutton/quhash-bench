"""Snapshot cumulative block-device counters on the filesystem holding the database."""

import argparse
import ctypes
import json
import os
from pathlib import Path
import re
import sys
import time


COUNTERS = ("read_bytes", "write_bytes", "read_ops", "write_ops")


def windows_ioctl(device, code, result):
    from ctypes import wintypes

    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.CreateFileW.argtypes = [
        wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD, wintypes.LPVOID,
        wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE,
    ]
    kernel.CreateFileW.restype = wintypes.HANDLE
    kernel.DeviceIoControl.argtypes = [
        wintypes.HANDLE, wintypes.DWORD, wintypes.LPVOID, wintypes.DWORD,
        wintypes.LPVOID, wintypes.DWORD, ctypes.POINTER(wintypes.DWORD), wintypes.LPVOID,
    ]
    kernel.CloseHandle.argtypes = [wintypes.HANDLE]
    handle = kernel.CreateFileW("\\\\.\\" + device, 0, 7, None, 3, 0, None)
    if handle == wintypes.HANDLE(-1).value:
        raise ctypes.WinError(ctypes.get_last_error())
    try:
        length = wintypes.DWORD()
        if not kernel.DeviceIoControl(handle, code, None, 0, ctypes.byref(result),
                                      ctypes.sizeof(result), ctypes.byref(length), None):
            raise ctypes.WinError(ctypes.get_last_error())
        if length.value != ctypes.sizeof(result):
            raise ValueError(f"unexpected {device} IOCTL response of {length.value} bytes")
        return result
    finally:
        kernel.CloseHandle(handle)


def windows_snapshot(device):
    # winioctl.h DISK_PERFORMANCE. Windows LONG/DWORD are 32 bits on x64.
    class DiskPerformance(ctypes.Structure):
        _fields_ = [
            ("read_bytes", ctypes.c_int64), ("write_bytes", ctypes.c_int64),
            ("read_time", ctypes.c_int64), ("write_time", ctypes.c_int64),
            ("idle_time", ctypes.c_int64), ("read_ops", ctypes.c_uint32),
            ("write_ops", ctypes.c_uint32), ("queue_depth", ctypes.c_uint32),
            ("split_count", ctypes.c_uint32), ("query_time", ctypes.c_int64),
            ("storage_device_number", ctypes.c_uint32), ("manager", ctypes.c_wchar * 8),
        ]
    stats = windows_ioctl(device, 0x70020, DiskPerformance())
    return {
        "device": device,
        "source": "IOCTL_DISK_PERFORMANCE",
        "scope": "whole-device" if device.startswith("PhysicalDrive") else "volume",
        "ops_width_bits": 32,
        **{key: getattr(stats, key) for key in COUNTERS},
    }


def linux_snapshot(device):
    if Path(device).name != device:
        raise ValueError("use a Linux kernel block device name, for example nvme0n1")
    directory = (Path("/sys/class/block") / device).resolve(strict=True)
    fields = [int(v) for v in (directory / "stat").read_text().split()]
    # Linux diskstats exports sectors of 512 bytes, independent of sector size.
    return {
        "device": device,
        "source": "linux-sysfs-block-stat",
        "scope": "partition" if (directory / "partition").exists() else "whole-device",
        "read_ops": fields[0], "read_bytes": 512 * fields[2],
        "write_ops": fields[4], "write_bytes": 512 * fields[6],
        "ops_width_bits": 64,
    }


def choose_device(scratch, requested):
    scratch = Path(scratch).resolve(strict=True)
    if sys.platform == "win32":
        drive = scratch.drive.upper()
        if not re.fullmatch(r"[A-Z]:", drive):
            raise ValueError("use a local Windows volume for scratch")
        # STORAGE_DEVICE_NUMBER: DeviceType, DeviceNumber, PartitionNumber.
        number = windows_ioctl(drive, 0x2D1080, (ctypes.c_uint32 * 3)())[1]
        physical = f"PhysicalDrive{number}"
        if requested is not None:
            if requested.isdecimal():
                requested = "PhysicalDrive" + requested
            if requested.casefold() not in {physical.casefold(), drive.casefold()}:
                raise ValueError(f"{scratch} maps to {physical} / {drive}, not {requested}")
            return physical if requested.casefold() == physical.casefold() else drive
        try:
            windows_snapshot(physical)
            return physical
        except PermissionError:
            return drive
    if sys.platform == "linux":
        fs_device = scratch.stat().st_dev
        node = Path(f"/sys/dev/block/{os.major(fs_device)}:{os.minor(fs_device)}")
        if not node.exists():
            raise ValueError(f"scratch {scratch} must be on an identifiable local block filesystem")
        mounted = node.resolve(strict=True)
        disk = mounted.parent if (mounted / "partition").exists() else mounted
        if requested and requested not in {disk.name, mounted.name}:
            raise ValueError(f"{scratch} maps to {mounted.name} / {disk.name}, not {requested}")
        return requested or disk.name
    raise RuntimeError(f"unsupported platform {sys.platform}")


def snapshot(device):
    entry = windows_snapshot(device) if sys.platform == "win32" else linux_snapshot(device)
    entry["unix_ns"] = time.time_ns()
    return entry


def delta(start, end):
    for field in ("device", "scope", "source", "ops_width_bits"):
        if start[field] != end[field]:
            raise ValueError(f"counter identity changed at {field}")
    values = {field: end[field] - start[field] for field in COUNTERS}
    for field in COUNTERS:
        if values[field] < 0:
            if field.endswith("_ops") and start["ops_width_bits"] == 32:
                values[field] += 2**32
            else:
                raise ValueError(f"device counter {field} went backwards")
    return values


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["snapshot"])
    parser.add_argument("--device", required=True)
    opts = parser.parse_args()
    print(json.dumps(snapshot(opts.device)))
