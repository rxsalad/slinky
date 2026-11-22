#!/usr/bin/env python3
"""PyTorch allReduce 带宽测试：每 rank 1 GiB float32，warmup + 5 次计时。

运行方式（由 ar_1g.sbatch 提交）：
  srun torchrun --nnodes=2 --nproc-per-node=1 \
    --rdzv-backend=c10d --rdzv-endpoint=<HEAD>:29511 allreduce_1g.py
torchrun 注入 RANK/WORLD_SIZE/MASTER_ADDR 等环境变量，gloo 后端（CPU）。
输出：time/iter、algbw（数据量/耗时）、busbw（按 ring allreduce 的有效带宽公式
      busbw = algbw × 2×(N-1)/N；2 rank 时两者相等）。
"""
import os, time, torch
import torch.distributed as dist

def main():
    rank = int(os.environ["RANK"]); world = int(os.environ["WORLD_SIZE"])
    node = os.environ.get("SLURMD_NODENAME", os.environ.get("SLURM_PROCID", "?"))
    torch.manual_seed(42 + rank)             # 种子含 rank：各 rank 数据不同，
                                             # 归约后两 rank 值一致即为正确性验证
    n = 256 * 1024 * 1024                     # 1 GiB of float32（256M 元素 × 4B）
    x = torch.randn(n)
    dist.init_process_group(backend="gloo")  # CPU 后端 gloo；GPU 集群换 nccl
    dist.all_reduce(x)                       # warmup（首次含连接建立/路由探测，不计入）
    iters = 5
    t0 = time.time()
    for _ in range(iters):
        dist.all_reduce(x)
    dt = (time.time() - t0) / iters
    size = x.numel() * x.element_size()
    algbw = size / dt
    busbw = algbw * 2 * (world - 1) / world
    if rank == 0:
        print(f"tensor: {size/2**30:.2f} GiB x {iters} iters, ranks: {world}")
        print(f"time/iter: {dt*1000:.1f} ms, algbw: {algbw/2**30:.2f} GiB/s, busbw: {busbw/2**30:.2f} GiB/s")
    print(f"[rank {rank}] node={node} ok, sample={x[0].item():.4f}")
    dist.destroy_process_group()

if __name__ == "__main__":
    main()
