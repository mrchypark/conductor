# Fresh-disk recovery test contract

**Unverified.** Do not rely on an object archive as the sole recovery
source for Conductor. No procedure verified here establishes which
acknowledged writes can be restored to an empty directory or whether
recovery requires a surviving peer. Preserve existing disks and backups.

An **archive-only restore** must start with empty storage and no access
to the original data directory or any source peer. If a surviving peer
supplies state, report **peer-assisted recovery** instead. Replacing a
voter, switching HTTP traffic or reconnecting a SQL client does not by
itself establish how the destination recovered its data.

## How to verify a restore

This is a test specification, not a recovery command for an existing
deployment. Run only against disposable data.

1. Identify the storage engine's documented restore interface for the
   version in [go.mod](../go.mod). Record the required archive objects,
   metadata and peer dependencies. Determine which acknowledged writes
   the interface guarantees to restore. If the procedure is undocumented,
   report the gap and stop.
2. Provision an isolated object-store emulator, a private test bucket or
   container and a source data directory. Keep the archive available
   independently of that directory. Use test credentials only.
3. Write representative state through Conductor. For example, confirm a
   completed execution, its output and events, and a versioned handler.
   Record IDs and expected values outside the source directory. Distinguish
   confirmed writes from requests that were only accepted or timed out.
4. Stop the source and make its directory inaccessible. Verify that the
   destination is new and empty. Restore through the supported API without
   copying local state. For an archive-only claim, exclude all original
   peers. Report a peer-assisted restore separately.
5. Compare execution status, output and events using
   [`GetExecution` and `ListExecutionEvents`](../internal/storage/executions.go).
   For a Starlark handler, call [`GetStarlarkHandler`](../internal/storage/handlers.go)
   with the original workspace ID, key and version and compare the returned
   record with the saved one. Fail the test on restore errors,
   missing records or mismatches. Opening the store, passing readiness
   or accepting a new write does not establish recovery of prior data.
6. Record the recovery inputs, peer availability and last confirmed write
   recovered. Remove only resources created for the test and verify cleanup,
   including after failure.

Run the applicable adapter contracts separately against isolated Floci
(S3), floci-gcp (GCS) and floci-az (Azure Blob) instances pinned by version
or digest. Use the actual provider adapters. Report unavailable providers
and unsupported emulator features as gaps. Do not fall back to live cloud
services. Neither an adapter pass nor an emulator restore proves production
cloud parity.

## Existing evidence and its limits

- [TestThreeProcessRhizaHA](../internal/storage/ha_e2e_test.go) restarts
  the stopped peer with its original directory and surviving peers.
- [TestOpenReloadsStarlarkHandlerFromRhiza](../internal/storage/store_test.go)
  reopens the same database path and reads a stored handler.

Both tests exercise reuse of existing local state. Neither starts recovery
with an empty destination and no access to the original directory.
