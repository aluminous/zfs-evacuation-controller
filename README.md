# zfs-evacuation-controller

Move [OpenEBS zfs-localpv](https://github.com/openebs/zfs-localpv) volumes off
a Kubernetes node before removing it. A zfs-localpv PV is tied to one node by
immutable `nodeAffinity`, and upstream does not provide volume migration
(openebs/zfs-localpv#291, #469).

The controller copies the dataset with `zfs send`/`zfs recv`, then recreates
the PV under its original name. The PVC keeps that PV name, so workloads and
other objects that refer to it do not need to change.

## What the controller does

- It runs without a DaemonSet or code that executes ZFS commands. zfs-localpv's
  node agents perform `zfs send | nc` and `nc | zfs recv` through their own
  `ZFSBackup` and `ZFSRestore` CRs. Both agents dial out. For each attempt, the
  controller relays the stream through two peer-IP-pinned listeners that each
  accept one connection.
- The destination dataset gets a new, unique `volumeHandle` (for example,
  `pvc-xxx-e1a2b3`). The controller does not touch a same-named dataset already
  present on the target. The PV name stays the same.
- After receiving the data, the controller creates a ZFSVolume CR for the new
  dataset. The target node agent adopts that dataset and marks it Ready, using
  the same mechanism as zfs-localpv's Velero restore path.
- A `ValidatingAdmissionPolicy` (Kubernetes 1.30 or later) prevents pods from
  attaching PVCs being evacuated, including generic ephemeral volumes. The
  controller maintains the `paramKind` object that supplies the locked PVC
  sets because CEL cannot look up PVCs. `pvcKeys` (WhenIdle) denies every pod
  that references a locked PVC. `claimablePvcKeys` (WhenClaimed) denies only
  pods that could bypass the source node's cordon through `spec.nodeName` or a
  `node.kubernetes.io/unschedulable` toleration.
- In WhenClaimed mode, volumes move with their consumer. The Pending pod left
  by a drain defines the group. All ZFS PVCs it references move to one target
  that meets the pod's placement constraints and has capacity for the group.
  After the PV swap, kube-scheduler requeues that same pod and binds it to the
  relocated volumes. Nothing is deleted or recreated.
- Because PV `nodeAffinity` is immutable, the controller replaces the PV. It
  removes `pv-protection` only after verifying quiescence, then recreates the
  PV with the same name and a `claimRef` containing the PVC UID. The PV
  controller rebinds the PVC. The evacuation controller saves both PV manifests
  in ZFSEvacuation status before the delete, so recovery can resume after a
  controller crash.
- Before any transfer, the controller adds a guard finalizer to the source
  ZFSVolume and changes the PV's reclaim policy to `Retain`. The replacement PV
  starts as `Retain`, then returns to the original policy after it is Bound. The
  source dataset is deleted only after the swap succeeds.

## Usage

```sh
kubectl apply -f deploy/crds.yaml -f deploy/rbac.yaml \
  -f deploy/admission.yaml -f deploy/controller.yaml

# Trigger 1: annotate a PV to evacuate that one volume.
kubectl annotate pv pvc-1234... zfsevac.alumino.us/evacuate=true

# Trigger 2: taint a node to evacuate ALL its zfs-localpv volumes. Use a
# hard effect (NoSchedule/NoExecute): taint-triggered evacuations refuse to
# copy while the source can still receive pods, and a hard taint satisfies
# that by itself (so does kubectl cordon/drain). A softer effect triggers
# too, but everything holds until the node repels pods. A tainted node is
# also excluded as an evacuation target.
kubectl taint node worker-3 zfsevac.alumino.us/evacuate=:NoSchedule

kubectl get zfsevacuations        # short name: zevac
```

Both triggers **lock the PVC immediately**, whether it is in use or not. This
is the attach lock described above. The controller evicts nothing. Drain the
node yourself, or let the workload finish. The order matters. Trigger first and
evict second.

An evacuation runs in one of two modes, given in `spec.mode`. The controller
reads the mode once, when it takes the lock. The modes are:

- **WhenIdle.** The annotation trigger uses this mode. The transfer starts once
  the last pod referencing the PVC is gone. *No* pod may be created against the
  PVC until the volume has moved. A Deployment/StatefulSet replacement is denied
  at creation and its controller retries until the swap. The pod is then
  scheduled on the new node. Volumes are placed independently. This emergency
  mode ignores co-location and does not require a cordon.
- **WhenClaimed.** The taint trigger always uses this mode. The intended
  sequence is the taint with a hard effect, then `kubectl drain`. The evicted
  consumer's replacement is created, because the lock allows scheduler-routed
  pods. It stays Pending, because PV affinity pins it to a node that repels
  pods. That Pending pod defines the group. All of its ZFS PVCs move to one node
  that satisfies the pod's nodeSelector, affinity and tolerations and has room
  for all of them. `status.colocation` records the pod, the members, and which
  member led the placement. Once the PVs are swapped, the scheduler binds the
  same pod there. A volume with no consumer resolves no group and is placed on
  its own. The source must repel pods (cordon, or the evacuate taint with a
  NoSchedule/NoExecute effect) from before the copy to completion, **whether
  or not any consumer exists**. The lock admits scheduler-routed pods, so
  only the node's own state keeps a newly created consumer off the source
  mid-copy. If the source does not repel pods, the evacuation holds in
  Quiescing, Committing or Swapping with a `status.message` asking for the
  cordon. Removing the taint cancels, as always.

Do not trigger what you do not intend to drain. While a WhenIdle lock holds,
a crashed consumer cannot restart until the migration completes.

Remove the annotation or delete the ZFSEvacuation to cancel. The controller
honors cancellation any time before the commit point, which is the old-PV
delete. After that, the state machine only rolls forward.

The ZFSEvacuation spec has optional per-evacuation tuning fields: `mode`,
`targetNode` (under WhenClaimed it also anchors the pod's other volumes),
`targetPool`, `settleSeconds`, `transferTimeoutSeconds`, `maxAttempts`,
`headroomPercent`.

## State machine

The phases run in this order: Pending, Guarding, Retaining, Locking, Quiescing,
TargetSelecting, Transferring, Adopting, Committing, Swapping, CleaningUp,
Completed. The **commit point** falls between Committing and Swapping. Aborting
and Failed are reachable before the commit point. Every phase is idempotent. The
controller writes intent to status before the corresponding external mutation.

## Preconditions / phase-1 scope

Up front, the controller refuses volumes with ZFSSnapshots, clones,
`marked-for-deletion`, or an in-flight resize, and volumes whose source node is
already gone. When the source node is gone, the data is unreachable, so restore
from backup instead. The controller runs one transfer per source and per target
node at a time. Each attempt is a full (non-incremental) send.

If `spec.targetPool` is set, the destination poolname is that value verbatim.
Otherwise it is the PV's StorageClass `poolname` parameter, which is what
provisioning on the target would have used. If there is no such parameter, the
controller carries over the source volume's poolName. Poolnames may be dataset
paths ("zroot/csi"). The controller judges target eligibility and capacity on
the zpool component. If the parent dataset of the destination does not exist on
the target, the restore fails there. The operator must provision parent datasets
on every node, because the controller is unprivileged and cannot create or probe
them.

How an evacuation cancels depends on its trigger. Annotation evacuations cancel
when the annotation is removed. Taint evacuations cancel when the source node's
taint is removed. A *deleted* node does not cancel the evacuation. The taint key
defaults to `zfsevac.alumino.us/evacuate`. The environment variable
`EVACUATE_TAINT_KEY` sets a different key.

## Operational notes

- The old `volumeHandle` changes. You must re-point anything keyed on it
  (external backup tooling, Velero ZFSBackup references) after evacuation.
- If completed Job pods reference the PVC, evacuation waits. Pod *objects*
  are the only unmount signal available without a privileged agent. Use
  `ttlSecondsAfterFinished`.
- Quiescence is "no pod objects + settle period" (default 90 s). The guarantee
  is crash-consistency in the worst case. The `ValidatingAdmissionPolicy` lock
  prevents any writer from re-attaching mid-copy.
- Each attempt creates the ZFSBackup first. It creates the ZFSRestore only once
  the source has connected to the relay. The relay buffers the send stream (up
  to 64 MiB) until the target connects. This order matters because the
  zfs-localpv agents run `nc -w 3`, where `-w` is an *idle* timeout. A restore
  that connects before the source has produced bytes fails after exactly 3 s.
  Either side of a stream that stalls for 3 s mid-flight fails too. Relayed/DERP
  paths between nodes routinely stall like this, so give nodes a direct path.
  `transferTimeoutSeconds` (default 3600) bounds the wait for the source, the
  wait for the target and a stalled stream, but never kills a stream that is
  still moving bytes. A stall longer than `TRANSFER_STALL_SECONDS` (default 120)
  fails the attempt. Each evacuation makes up to `maxAttempts` (default 3)
  attempts. The controller records the reason each attempt failed in
  `status.transfer.failureReason` and in the events.
- The relay is cleartext TCP. Its access control is the runtime peer allowlist.
  The controller derives the allowlist live from the Node objects (node
  addresses and pod CIDRs) and scopes it per attempt to the two expected nodes.
  The relay's listeners each accept one connection, on random ports. The project
  ships no NetworkPolicy. A NetworkPolicy would hardcode site CIDRs into a
  manifest and add nothing the pinning doesn't already do more precisely. zfs
  send streams are internally checksummed. On corruption, recv fails with an
  error.
- If a node is deleted while CRs still reference it, the controller strips
  the stuck `zfs.openebs.io/finalizer` itself. The disk was removed with the
  node.
- The transfer snapshot exists twice. `zfs send` needs one on the source, named
  `@zevac-a<attempt>-<hex>`. The ZFSBackup makes it, and the ZFSBackup's
  finalizer destroys it. The received stream recreates the snapshot on the
  target, where nothing in zfs-localpv has a record of it. CleaningUp destroys
  the target copy through the target's node agent. It registers a ZFSSnapshot CR
  for the copy (the agent's create is a no-op on an existing snapshot). It then
  deletes the CR so the agent's finalizer runs `zfs destroy`. This runs before
  the source dataset is destroyed, so a target agent that never answers leaves
  both copies intact rather than a snapshot that silently pins every block the
  volume later overwrites.

## Development

```sh
cargo test                      # state-machine/pure-logic unit tests
cargo run -- --print-crds       # regenerate deploy/crds.yaml
tests/e2e/run.sh                # end-to-end (needs two-node ZFS cluster, see below)
```

End-to-end testing needs real ZFS nodes, which kind/k3d on macOS can't provide.
Use two Linux VMs (lima/multipass) running k3s with file-backed zpools and
zfs-localpv installed. See `tests/e2e/README.md`.
