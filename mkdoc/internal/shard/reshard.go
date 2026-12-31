package shard

// ReshardState is a resharding job state.
type ReshardState uint8

const (
	ReshardIdle ReshardState = iota
	ReshardDualWrite
	ReshardBackfill
	ReshardCatchUp
	ReshardCutover
	ReshardFailed
)

// ReshardJob tracks an online resharding operation.
//
// Protocol (Mongo 5.0+-like but cleaner):
//  1. reshardCollection writes the new shard key + target shards into config
//     (collection gets a resharding epoch + dual-write mode).
//  2. All writers dual-write to old and new shard spaces (or capture the change
//     feed at a fixed cluster time T).
//  3. Backfill: scan snapshot at T into new shards; then apply changes since T.
//  4. Catch-up + cutover: quiesce briefly (or use an epoch barrier), flip metadata
//     to the new shard key, drop old shard data, resume reads/writes on new routing.
//  5. Rollback: if failure before cutover, discard the new space and resume old routing.
//
// TODO(M9): implement the state machine in config + executor; resumable after
// crashes; tests: reshard while random reads/writes are in flight, verify the
// final state equals a single-shard reference.
type ReshardJob struct {
	Collection string
	State      ReshardState
}

// Step advances the resharding state machine.
func (j *ReshardJob) Step() (ReshardState, error) { panic("TODO(M9): reshard step") }
