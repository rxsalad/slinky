#!/usr/bin/env python3
"""PyTorch allReduce 带宽测试——纯 srun 版（无 torchrun）。

与 allreduce_1g.py（torchrun 版）对照：不用 elastic agent，srun 直接拉起 N 个
python 进程；rendezvous 用 torch 原生的 init_method=tcp://，master 地址由
sbatch 取首节点后经环境变量 MASTER_ADDR 传入（srun 继承 sbatch 的导出环境，
各 rank 都能拿到）。rank/world 从 srun 注入的 SLURM_PROCID/SLURM_NTASKS 读。
"""
import os, time, torch
import torch.distributed as dist

def main():
    rank = int(os.environ["SLURM_PROCID"])          # srun 注入（torchrun 版用的是 RANK）
    world = int(os.environ["SLURM_NTASKS"])
    node = os.environ.get("SLURMD_NODENAME", "?")
    master = "tcp://" + os.environ["MASTER_ADDR"] + ":" + os.environ.get("MASTER_PORT", "29512")
    torch.manual_seed(42 + rank)                     # 种子含 rank：归约后一致 = 正确性验证
    n = 256 * 1024 * 1024                            # 1 GiB of float32
    x = torch.randn(n)
    dist.init_process_group(backend="gloo", init_method=master, rank=rank, world_size=world)
    dist.all_reduce(x)                               # warmup（rendezvous 建立不含入计时）
    iters = 5
    t0 = time.time()
    for _ in range(iters):
        dist.all_reduce(x)
    dt = (time.time() - t0) / iters
    size = x.numel() * x.element_size()
    algbw = size / dt
    busbw = algbw * 2 * (world - 1) / world
    if rank == 0:
        print(f"srun+tcp:// rendezvous, ranks: {world}")
        print(f"time/iter: {dt*1000:.1f} ms, algbw: {algbw/2**30:.2f} GiB/s, busbw: {busbw/2**30:.2f} GiB/s")
    print(f"[rank {rank}] node={node} ok, sample={x[0].item():.4f}")
    dist.destroy_process_group()

if __name__ == "__main__":
    main()
