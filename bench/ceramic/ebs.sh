#!/usr/bin/env bash
# Put DISK on an emulated EBS volume: ext4 on a sparse loop file behind
# dm-delay, plus a cgroup that caps IOPS, bandwidth and memory for the daemon
# and its shadow. The memory cap counts page cache, so shadow redo and TOAST
# reads miss cache as on a TOAST relation far larger than RAM. run.sh starts
# the daemon in the cgroup when $DISK/.ebs exists. Needs passwordless sudo.
#
#   ./ebs.sh up | down | status
#   ./ebs.sh join <cmd...>   exec cmd inside the cgroup, children inherit it
#
# Knobs (up):
#   EBS_SIZE=48G           sparse loop file size
#   EBS_IMG=path           loop file (default $DISK.img)
#   EBS_READ_MS=1 EBS_WRITE_MS=1   dm-delay latency per IO, whole ms, 0 for none
#   EBS_RIOPS=3000 EBS_WIOPS=3000 EBS_RBPS=125M EBS_WBPS=125M
#                          io.max, gp3 baseline; empty for unlimited
#   EBS_MEM=1536M          memory.max for daemon and shadow, page cache included
set -euo pipefail
# shellcheck source-path=SCRIPTDIR source=common.sh
. "$(dirname "$0")/common.sh"
NAME=$(basename "$DISK")-ebs
DEV=/dev/mapper/$NAME
CG=/sys/fs/cgroup/$NAME
IMG=${EBS_IMG:-$DISK.img}

up() {
  if mountpoint -q "$DISK"; then echo "$DISK already mounted" >&2; return 1; fi
  if [[ -d $DISK && -n $(ls -A "$DISK") ]]; then echo "$DISK not empty" >&2; return 1; fi
  sudo -n modprobe dm-delay
  truncate -s "${EBS_SIZE:-48G}" "$IMG"
  # Direct IO keeps the host page cache from absorbing reads below dm-delay
  local loop sectors
  loop=$(sudo -n losetup --direct-io=on -f --show "$IMG")
  sectors=$(sudo -n blockdev --getsz "$loop")
  sudo -n dmsetup create "$NAME" --table \
    "0 $sectors delay $loop 0 ${EBS_READ_MS:-1} $loop 0 ${EBS_WRITE_MS:-1}"
  sudo -n mkfs.ext4 -q -E lazy_itable_init=0,lazy_journal_init=0 "$DEV"
  mkdir -p "$DISK"
  sudo -n mount -o noatime "$DEV" "$DISK"
  sudo -n chown "$(id -u):$(id -g)" "$DISK"
  local maj_min limits=
  maj_min=$(lsblk -dno MAJ:MIN "$DEV" | tr -d ' ')
  [[ -n ${EBS_RIOPS-3000} ]] && limits+=" riops=${EBS_RIOPS-3000}"
  [[ -n ${EBS_WIOPS-3000} ]] && limits+=" wiops=${EBS_WIOPS-3000}"
  [[ -n ${EBS_RBPS-125M} ]] && limits+=" rbps=$(numfmt --from=iec "${EBS_RBPS-125M}")"
  [[ -n ${EBS_WBPS-125M} ]] && limits+=" wbps=$(numfmt --from=iec "${EBS_WBPS-125M}")"
  sudo -n mkdir -p "$CG"
  [[ -z $limits ]] || echo "$maj_min$limits" | sudo -n tee "$CG/io.max" >/dev/null
  numfmt --from=iec "${EBS_MEM:-1536M}" | sudo -n tee "$CG/memory.max" >/dev/null
  echo 0 | sudo -n tee "$CG/memory.swap.max" >/dev/null
  echo "$CG" >"$DISK/.ebs"
  status
}

down() {
  if [[ -d $CG ]]; then
    if [[ -s $CG/cgroup.procs ]]; then echo "processes still in $CG" >&2; return 1; fi
    sudo -n rmdir "$CG"
  fi
  if mountpoint -q "$DISK"; then sudo -n umount "$DISK"; fi
  local loop=
  if [[ -e $DEV ]]; then
    loop=$(sudo -n dmsetup deps -o devname "$NAME" | sed -n 's/.*(\(loop[0-9]*\)).*/\1/p')
    sudo -n dmsetup remove "$NAME"
  fi
  [[ -z $loop ]] || sudo -n losetup -d "/dev/$loop"
  rm -f -- "$IMG"
}

status() {
  sudo -n dmsetup table "$NAME" 2>/dev/null || echo "no $NAME"
  [[ -d $CG ]] && echo "io.max $(cat "$CG/io.max") memory.max $(cat "$CG/memory.max")"
  df -h "$DISK" | tail -1
}

case ${1:-} in
  up|down|status) "$1" ;;
  join) shift; echo $$ | sudo -n tee "$CG/cgroup.procs" >/dev/null; exec "$@" ;;
  *) echo "usage: ebs.sh up|down|status|join" >&2; exit 1 ;;
esac
