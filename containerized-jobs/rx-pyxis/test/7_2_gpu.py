#!/usr/bin/env python3
"""GPU compute check: matmul on every visible GPU (8 expected on the 8-GPU nodes)."""
import torch

ok = 0
for i in range(torch.cuda.device_count()):
    d = torch.device(f"cuda:{i}")
    x = torch.randn(512, 512, device=d)
    y = x @ x
    torch.cuda.synchronize(d)
    ok += 1
print(f"matmul OK on {ok}/{torch.cuda.device_count()} GPUs, cap {torch.cuda.get_device_capability(0)}")
