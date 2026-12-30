# Kube-OVN Operator

## Responsibilities

The Operator deploys, configures, upgrades, and adopts Kube-OVN. It manages
explicit Central member replacements and reports cluster health. Upstream
Kube-OVN and OVSDB own database operation and recovery.

## Central startup and restart

- Use the entrypoint provided by the official Kube-OVN image.
- Before an in-place restart, verify the node UID, address, and database host path.
  Confirm that the previous database processes have exited.
- Do not use offline database files to decide whether recovery is possible.
  Never modify, delete, or rebuild database files from the Operator.

## Failure handling

- If a Raft group loses quorum, a member falls behind, or an identity changes,
  record the reason in the affected resource's `status` and continue observing.
- Never remove a voter, select a different node, or rebuild the cluster in
  response to a database failure. Change membership only during an explicitly
  requested member replacement.
- After upstream recovery, verify both live Northbound and Southbound databases
  against the recorded bindings before reporting recovery or updating identities.
