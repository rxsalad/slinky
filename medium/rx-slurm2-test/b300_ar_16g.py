#!/usr/bin/env python3
"""B300 单节点 8-GPU AllReduce 带宽测试：每 rank 16 GiB float32。

由 sbatch + torchrun 提交（-–nproc-per-node=8 → 每 GPU 一个 rank），
NCCL 后端走 NVLink 域内通信。与第 7 章的 pod TCP 基线对照。

busbw = algbw × 2(N-1)/N（ring allreduce 的有效带宽公式）。
"""
import os, time, torch
import torch.distributed as dist
import torch.multiprocessing as mp

def worker(rank):
    torch.cuda.set_device(rank)
    dist.init_process_group("nccl", rank=rank, world_size=8)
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
        print(f"8-GPU NVLink allreduce {sz/2**30:.0f} GiB x {iters} iters:")
        print(f"  time/iter: {dt*1000:.1f} ms")
        print(f"  algbw: {algbw/2**30:.2f} GiB/s")
        print(f"  busbw:  {busbw/2**30:.2f} GiB/s")
    dist.destroy_process_group()

if __name__ == "__main__":
    mp.spawn(worker, nprocs=8, join=True)
    print("B300 8-GPU OK")
