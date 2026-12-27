#!/bin/bash
# Full-link verification inside a pyxis container: install tools (the same list as
# test-pods/mi350x8-server.yaml + libionic), then verify GPU compute / RDMA verbs / fabric NIC / NFS.
# Self-contained: a brand-new container (fresh rootfs) also runs through in one shot --
# the install steps no-op when everything is already installed.
# Run inside the container job with --container-writable (installs require a writable rootfs)
# and --container-mounts=/shared:/shared (the scripts live under /shared/pyxis-test/).
set -e
echo "== 1. Install tools (no-op if already installed):"
export DEBIAN_FRONTEND=noninteractive
apt-get update -qq && apt-get install -y -qq infiniband-diags ibverbs-utils iputils-ping iproute2 >/dev/null 2>&1 && echo "net/rdma tools installed"
mkdir -p /etc/apt/keyrings
[ -f /etc/apt/keyrings/rocm.gpg ] || curl -fsSL https://repo.radeon.com/rocm/rocm.gpg.key | gpg --dearmor -o /etc/apt/keyrings/rocm.gpg 2>/dev/null
# libionic version follows the node firmware (measured 1.117.5-a-196 on this node, see 4.3;
# on a different node query it with `ethtool -i fabric0`)
echo "deb [arch=amd64 signed-by=/etc/apt/keyrings/rocm.gpg] https://repo.radeon.com/amdainic/pensando/ubuntu/1.117.5-a-196 noble main" > /etc/apt/sources.list.d/ainic.list
apt-get update -qq >/dev/null 2>&1 && apt-get install -y -qq libionic1 >/dev/null 2>&1 && echo "libionic1 installed"
echo "== 2. GPU:"
echo "GPUs: $(amd-smi list 2>/dev/null | grep -c BDF)"
python3 /shared/pyxis-test/7_2_gpu.py
echo "== 3. RDMA:"
echo "uverbs: $(ls /dev/infiniband | grep -c uverbs)"
ibv_devinfo -l 2>&1 | head -3
ibstat ionic_0 2>&1 | grep -E "State:|Rate:"
echo "== 4. fabric NIC:"
echo "fabric: $(ls /sys/class/net | grep -c fabric) ports, MTU $(cat /sys/class/net/fabric0/mtu)"
echo "== 5. NFS:"
echo "pyxis-72-$(hostname)" > /shared/pyxis-7.2.txt && cat /shared/pyxis-7.2.txt && rm /shared/pyxis-7.2.txt && echo "NFS write/read/delete OK"
