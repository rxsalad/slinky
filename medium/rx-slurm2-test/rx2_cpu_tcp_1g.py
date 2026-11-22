#!/usr/bin/env python3
"""rx-slurm2 跨节点 CPU-only AllReduce：1 GiB × 2 节点，gloo 走 pod eth0 TCP。

与第 7 章（rx-slurm1 的 CPU TCP ~0.2 GiB/s）对照——同一实验在不同集群上：
不同点：rx-slurm2 的 CPU/MEM 不限（224 核 vs rx-slurm1 的 4 核/pod），网络路径相同
（都是 Cilium TCP overlay）。预期结果相近（网络是瓶颈，CPU 核数不影响）。
"""
import os, time, torch
import torch.distributed as dist
import torch.multiprocessing as mp

def worker(rank):
    # 跨节点：用 init_process_group(env://)，MASTER_ADDR 在 sbatch 里设
    dist.init_process_group("gloo", rank=rank, world_size=2)
    n = 256 * 1024 * 1024          # 1 GiB float32
    x = torch.full((n,), float(rank + 1))
    dist.all_reduce(x)  # warmup
    iters = 5
    t0 = time.time()
    for _ in range(iters):
        dist.all_reduce(x)
    dt = (time.time() - t0) / iters
    sz = n * 4
    algbw = sz / dt
    busbw = algbw * 2 * 1 / 2      # 2*(N-1)/N, N=2 → 因子 1
    node = os.environ.get("SLURMD_NODENAME", "?")
    if rank == 0:
        print(f"cross-node CPU gloo allreduce 1 GiB x {iters} iters:")
        print(f"  time/iter: {dt*1000:.1f} ms")
        print(f"  algbw: {algbw/2**30:.2f} GiB/s")
        print(f"  busbw:  {busbw/2**30:.2f} GiB/s")
    print(f"[rank {rank}] node={node} sample={x[0].item():.1f}")
    dist.destroy_process_group()

if __name__ == "__main__":
    # 单进程每节点（srun 拉起），mp 不用 fork
    worker(int(os.environ["SLURM_PROCID"]))
