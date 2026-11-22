#!/usr/bin/env python3
"""MPI allReduce 带宽测试（mpi4py + OpenMPI）：与 allreduce_1g.py（torch gloo）对照。

运行方式（由 mpi_ar.sbatch 提交）：
  srun --mpi=pmix_v5 python3 mpi_allreduce_1g.py
pmix_v5 是 srun 的 PMIx 插件（9.3）：拉起各 rank 并注入 MPI 的进程映射。
用 numpy 缓冲区 + MPI.IN_PLACE 的 Allreduce（比 mpi4py 的对象级 allreduce 快得多——
后者每元素走 pickle）。归约语义与 torch 版相同，结果可与 7.2 对照。
"""
import time, numpy as np
from mpi4py import MPI

comm = MPI.COMM_WORLD
rank, size = comm.Get_rank(), comm.Get_size()
node = MPI.Get_processor_name()
n = 256 * 1024 * 1024                    # 1 GiB of float32
x = np.full(n, float(rank + 1), dtype=np.float32)   # rank0=1.0, rank1=2.0：SUM 后
                                                   # 各 rank 应变为同一值（3, 6, 12...倍增）
comm.Allreduce(MPI.IN_PLACE, x, op=MPI.SUM)  # warmup（首次含通信器建立）
iters = 5
t0 = time.time()
for _ in range(iters):
    comm.Allreduce(MPI.IN_PLACE, x, op=MPI.SUM)
dt = (time.time() - t0) / iters
size_bytes = x.nbytes
algbw = size_bytes / dt
busbw = algbw * 2 * (size - 1) / size   # 与 torch 版同一公式，便于对照
if rank == 0:
    print(f"mpi4py allreduce: {size_bytes/2**30:.2f} GiB x {iters} iters, ranks: {size}")
    print(f"time/iter: {dt*1000:.1f} ms, algbw: {algbw/2**30:.2f} GiB/s, busbw: {busbw/2**30:.2f} GiB/s")
print(f"[rank {rank}] node={node} sample={x[0]:.4f}", flush=True)
comm.Barrier()
MPI.Finalize()
