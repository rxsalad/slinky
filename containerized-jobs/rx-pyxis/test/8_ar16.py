#!/usr/bin/env python3
"""2-node 16-GPU cross-node AllReduce on mi325x8 nodes (16 GiB per rank).

Launched by torchrun (--nnodes=2 --nproc-per-node=8); world_size=16 is injected by torchrun.
MASTER_ADDR must use the pod-level FQDN of the headless Service (short names bypass CoreDNS).
Correctness: initial value rank+1, after SUM = 136; the same buffer accumulates 6 allreduces
-> 136 x 16^5.
"""
import os, time, torch
import torch.distributed as dist

def main():
    rank = int(os.environ["RANK"])
    world = int(os.environ["WORLD_SIZE"])
    local = int(os.environ["LOCAL_RANK"])
    torch.cuda.set_device(local)
    dist.init_process_group("nccl", rank=rank, world_size=world)  # RCCL accepts the nccl backend name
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
    busbw = algbw * 2 * (world - 1) / world     # 2*(N-1)/N, N=16
    sample = x[0].item()
    if rank == 0:
        print(f"mi325x8 2-node 16-GPU allreduce {sz/2**30:.0f} GiB x {iters} iters:")
        print(f"  time/iter: {dt*1000:.1f} ms")
        print(f"  algbw: {algbw/2**30:.2f} GiB/s")
        print(f"  busbw:  {busbw/2**30:.2f} GiB/s")
        print(f"  sample: {sample} (expect 136x16^5={136*16**5})")
    dist.destroy_process_group()

if __name__ == "__main__":
    main()
    if int(os.environ.get("RANK", -1)) == 0:
        print("2-node 16-GPU OK")
