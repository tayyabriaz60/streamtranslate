#!/usr/bin/env python3
"""
Standalone utility: list every PortAudio device index and exact name string.
Send the output to support when configuring mic_device_name / output_device_name.

Requires: pip install sounddevice
Run: python dump_devices.py
"""
from __future__ import annotations

import sounddevice as sd


def main() -> None:
    devices = sd.query_devices()
    print("StreamTranslate — audio device dump (PortAudio / sounddevice)")
    print("=" * 72)
    try:
        di_raw, dout_raw = sd.default.device
        di = int(di_raw) if di_raw is not None else None
        dout = int(dout_raw) if dout_raw is not None else None
        print(f"Windows default INPUT index:   {di}")
        if di is not None and 0 <= di < len(devices):
            print(f"  -> {devices[di].get('name')!r}")
        print(f"Windows default OUTPUT index:  {dout}")
        if dout is not None and 0 <= dout < len(devices):
            print(f"  -> {devices[dout].get('name')!r}")
    except Exception as exc:
        print(f"(Could not read default devices: {exc})")
    print("=" * 72)
    for i, d in enumerate(devices):
        ins = int(d.get("max_input_channels") or 0)
        outs = int(d.get("max_output_channels") or 0)
        if ins > 0 or outs > 0:
            name = d.get("name") or ""
            print(f"[{i:3d}]  in_ch={ins:2d}  out_ch={outs:2d}  {name}")


if __name__ == "__main__":
    main()
