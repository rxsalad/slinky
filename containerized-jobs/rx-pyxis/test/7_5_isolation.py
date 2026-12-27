#!/usr/bin/env python3
"""Per-job GPU isolation check: can a --gres=gpu:4 job touch GPUs 5-8?

Enumeration layer (amd-smi/device_count) + access layer (matmul try/except per device).
With no ConstrainDevices in cgroup.conf the expectation is "everything usable" (accounting-only
isolation); measured behavior on this setup: device_count = 4 via Slurm-set visibility env
(CUDA_/ROCR_VISIBLE_DEVICES) -- env-based soft isolation.
"""
import torch

n = torch.cuda.device_count()
print(f"device_count: {n} (the job requested only 4)")
for i in range(n):
    try:
        d = torch.device(f"cuda:{i}")
        x = torch.randn(256, 256, device=d)
        y = x @ x
        torch.cuda.synchronize(d)
        print(f"  cuda:{i}: OK")
    except Exception as e:
        print(f"  cuda:{i}: FAIL {type(e).__name__}: {str(e)[:80]}")
