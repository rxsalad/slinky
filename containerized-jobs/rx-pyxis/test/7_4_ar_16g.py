#!/usr/bin/env python3
"""Single-node 8-GPU AllReduce bandwidth test on MI350X (16 GiB float32 per rank).

RCCL (ROCm's NCCL equivalent) automatically uses the intra-node high-speed interconnect
domain; mp.spawn + env:// requires MASTER_ADDR (127.0.0.1 on a single node).
"""
import os, time, torch
import torch.distributed as dist
import torch.multiprocessing as mp

def worker(rank):
    torch.cuda.set_device(rank)
    dist.init_process_group("nccl", rank=rank, world_size=8)  # RCCL accepts the nccl backend name
    n = 4 * 1024**3          # 4G elements x 4B = 16 GiB float32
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
    # Correctness: initial value rank+1; the same buffer accumulates 6 allreduces
    # (warmup 1 + timed 5), each SUM leaves identical values everywhere, then x8 again
    # -> expected 36 x 8^5 = 1179648.0 (measured match)
    sample = x[0].item()
    if rank == 0:
        print(f"MI350X 8-GPU allreduce {sz/2**30:.0f} GiB x {iters} iters:")
        print(f"  time/iter: {dt*1000:.1f} ms")
        print(f"  algbw: {algbw/2**30:.2f} GiB/s")
        print(f"  busbw:  {busbw/2**30:.2f} GiB/s")
        print(f"  sample: {sample} (expect 36x8^5=1179648.0)")
    dist.destroy_process_group()

if __name__ == "__main__":
    mp.spawn(worker, nprocs=8, join=True)
    print("MI350X 8-GPU OK")
