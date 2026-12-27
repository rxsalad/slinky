#!/bin/bash
# Per-node launcher for multi-node AllReduce (POC ch.8). Runs INSIDE each task's
# container (one srun task per node). Receives MASTER_NODE, MASTER_ADDR, and
# NODE_LIST from the sbatch wrapper (exported env forwarded by pyxis).
#
# Works for any node count: each node finds its position in the sorted
# NODE_LIST to derive its torchrun rank — rank 0 is the master (first in
# sorted order), others are rank 1, 2, 3, ...
#
# PITFALL avoided: SLURM_NODEID follows scheduler allocation order, NOT
# hostname order (measured: can be reversed). Rank is derived from the
# deterministic sorted list, never from NODEID.

export NCCL_DEBUG=INFO
export NCCL_CROSS_NIC=0
export NCCL_NET_DISABLE_INTRA=1
export NCCL_IB_TC=104
export NCCL_SOCKET_IFNAME=eth0
export NCCL_IB_HCA=mlx5_0,mlx5_1,mlx5_2,mlx5_3,mlx5_4,mlx5_5,mlx5_6,mlx5_7

# Find this node's position in the sorted list (line number = rank + 1)
MYPOS=$(echo "$NODE_LIST" | grep -n "^$(hostname)$" | cut -d: -f1)
RANK=$((MYPOS - 1))
echo "node=$(hostname) rank=$RANK (master=$MASTER_NODE)"

timeout 900 torchrun \
  --nnodes=$(echo "$NODE_LIST" | wc -l) \
  --nproc-per-node=8 \
  --node-rank=$RANK \
  --master-addr=$MASTER_ADDR \
  --master-port=29520 \
  /shared/pyxis-test/8_ar16.py
