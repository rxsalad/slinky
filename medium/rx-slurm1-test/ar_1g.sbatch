#!/bin/bash
# =============================================================================
# PyTorch allReduce 1GB × 2 节点（torchrun + c10d rendezvous）
# 结果/输出：%x-%j.out 即 ar-1g-<jobid>.out（写到本目录 /shared/rx-slurm1-test）
# 提交前注意：脚本刚写入时 worker 的目录缓存可能还没见到（2.4 异步边界，
#             新目录最明显）——等约 8 秒或先 srun ls 确认再 sbatch
# =============================================================================
#SBATCH --job-name=ar-1g
#SBATCH --partition=cpu
#SBATCH -N 2 --ntasks-per-node=1          # 2 节点各 1 任务（每节点一个 rank）
#SBATCH --cpus-per-task=2                 # gloo allreduce 单线程即可，2 核留裕量
#SBATCH --mem=6G                          # 1GiB 张量 × 中间缓冲，远小于 pod 12Gi 限制
#SBATCH --time=00:10:00
#SBATCH --output=/shared/rx-slurm1-test/%x-%j.out
set -e
# 集合点：取首节点当 torchrun 的 rendezvous master（c10d TCPStore 监听 29511）
HEAD=$(scontrol show hostnames $SLURM_JOB_NODELIST | head -n1)
echo "nodes: $(scontrol show hostnames $SLURM_JOB_NODELIST | tr "\n" " ")"
# srun 在每个节点启动一个 torchrun（--nnodes=2 静态集合；两个 torchrun 经 HEAD 汇合）
srun torchrun --nnodes=$SLURM_NNODES --nproc-per-node=1 \
  --rdzv-backend=c10d --rdzv-endpoint=$HEAD:29511 \
  /shared/rx-slurm1-test/allreduce_1g.py
