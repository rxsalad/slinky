#!/usr/bin/env python3
"""MI325X 单节点 8-GPU AllReduce 带宽测试：每 rank 16 GiB float32。

与 b300_ar_16g.py 对照——同一逻辑，AMD 侧。RCCL（ROCm 的 NCCL 等价物）
自动用 Infinity Fabric（IF）域内通信。mp.spawn + env:// 协议需要 MASTER_ADDR。
"""
import os, time, torch
import torch.distributed as dist
import torch.multiprocessing as mp

def worker(rank):
    torch.cuda.set_device(rank)
    dist.init_process_group("nccl", rank=rank, world_size=8)  # RCCL 接受 nccl 后端
    n = 4 * 1024**3          # 4G 元素 × 4B = 16 GiB float32
    x = torch.full((n,), float(rank + 1), device="cuda")
    dist.barrier(); torch.cuda.synchronize()
    dist.all_reduce(x); torch.cuda.synchronize()      # warmup
    iters = 5
    t0 = time.time()
    for _ in range(iters):
        dist.all_reduce(x)
    torch.cuda.synchronize()
    dt = (time.time() - t0) / iters
    sz = n * 4
    algbw = sz / dt
    busbw = algbw * 2 * 7 / 8     # 2*(N-1)/N, N=8
    if rank == 0:
        print(f"8-GPU IF allreduce {sz/2**30:.0f} GiB x {iters} iters:")
        print(f"  time/iter: {dt*1000:.1f} ms")
        print(f"  algbw: {algbw/2**30:.2f} GiB/s")
        print(f"  busbw:  {busbw/2**30:.2f} GiB/s")
    dist.destroy_process_group()

if __name__ == "__main__":
    mp.spawn(worker, nprocs=8, join=True)
    print("MI325X 8-GPU OK")
