/*
  Copyright 2026 The ARCORIS Authors

  Licensed under the Apache License, Version 2.0 (the "License");
  you may not use this file except in compliance with the License.
  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
*/

package bufferpool

import "testing"

func TestPoolHotPathDoesNotReferenceSnapshots(t *testing.T) {
	for _, file := range []string{"pool_get.go", "pool_put.go"} {
		facts := parsePolicyPublicationASTFacts(t, file)
		for _, forbidden := range []string{
			"Snapshot",
			"PoolSnapshot",
			"PoolPartitionSnapshot",
			"PoolGroupSnapshot",
			"ControllerSchedulerSnapshot",
			"ControllerStatus",
			"TickInto",
			"PublishPolicy",
			"PublishPressure",
			"EWMA",
			"activeRegistry",
			"coordinator",
			"controllerScheduler",
			"coordinatorScheduler",
		} {
			if facts.hasIdentifier(forbidden) || facts.hasSelector(forbidden) || facts.hasCall(forbidden) {
				t.Fatalf("%s references %q; Pool.Get/Put must stay snapshot-free", file, forbidden)
			}
		}
	}
}

func TestPoolHotPathDoesNotReferenceSummaries(t *testing.T) {
	for _, file := range []string{"pool_get.go", "pool_put.go"} {
		facts := parsePolicyPublicationASTFacts(t, file)
		for _, forbidden := range []string{
			"Summary",
			"PoolSummary",
			"PoolPartitionSummary",
			"PoolGroupSummary",
		} {
			if facts.hasIdentifier(forbidden) || facts.hasSelector(forbidden) || facts.hasCall(forbidden) {
				t.Fatalf("%s references %q; Pool.Get/Put must stay summary-free", file, forbidden)
			}
		}
	}
}

func TestPoolHotPathDoesNotReferenceActiveRegistry(t *testing.T) {
	for _, file := range []string{"pool_get.go", "pool_put.go"} {
		facts := parsePolicyPublicationASTFacts(t, file)
		for _, forbidden := range []string{
			"partitionActiveRegistry",
			"activeRegistry",
			"markActive",
			"markDirty",
			"markPoolActiveAndDirty",
			"markReleasedLeasePoolDirty",
		} {
			if facts.hasIdentifier(forbidden) || facts.hasSelector(forbidden) || facts.hasCall(forbidden) {
				t.Fatalf("%s references %q; Pool.Get/Put must not mark active registry state", file, forbidden)
			}
		}
	}
}

func TestPoolHotPathDoesNotReferenceControllerSampling(t *testing.T) {
	for _, file := range []string{"pool_get.go", "pool_put.go"} {
		facts := parsePolicyPublicationASTFacts(t, file)
		for _, forbidden := range []string{
			"controllerSampleIndexes",
			"controllerSamplingDecision",
			"partitionControllerSamplingDecision",
			"PoolPartitionSample",
			"PoolPartitionSampleScopeSelectedPools",
			"PoolPartitionSampleScopePartition",
			"Summary",
			"Snapshot",
		} {
			if facts.hasIdentifier(forbidden) || facts.hasSelector(forbidden) || facts.hasCall(forbidden) {
				t.Fatalf("%s references %q; Pool.Get/Put must stay controller-sampling-free", file, forbidden)
			}
		}
	}
}

func TestPoolSnapshotDoesNotReferenceManagedOwners(t *testing.T) {
	facts := parsePolicyPublicationASTFacts(t, "pool_snapshot.go")
	for _, forbidden := range []string{
		"PoolPartition",
		"PoolGroup",
		"TickInto",
		"PublishPolicy",
		"PublishPressure",
		"startControllerScheduler",
		"startCoordinatorScheduler",
	} {
		if facts.hasIdentifier(forbidden) || facts.hasSelector(forbidden) || facts.hasCall(forbidden) {
			t.Fatalf("pool_snapshot.go references %q; Pool snapshot must stay Pool-local", forbidden)
		}
	}
}

func TestPoolSummaryDoesNotReferenceManagedOwners(t *testing.T) {
	facts := parsePolicyPublicationASTFacts(t, "pool_summary.go")
	for _, forbidden := range []string{
		"PoolPartition",
		"PoolGroup",
		"TickInto",
		"PublishPolicy",
		"PublishPressure",
		"startControllerScheduler",
		"startCoordinatorScheduler",
	} {
		if facts.hasIdentifier(forbidden) || facts.hasSelector(forbidden) || facts.hasCall(forbidden) {
			t.Fatalf("pool_summary.go references %q; Pool summary must stay Pool-local", forbidden)
		}
	}
}

func TestPartitionSnapshotDoesNotTouchPoolHotPath(t *testing.T) {
	facts := parsePolicyPublicationASTFacts(t, "partition_snapshot.go")
	assertPolicyPublicationFileHasNoCalls(t, facts, "partition_snapshot.go", "Get", "Put", "Trim", "Tick", "TickInto")
}

func TestPartitionSummaryDoesNotTouchPoolHotPath(t *testing.T) {
	facts := parsePolicyPublicationASTFacts(t, "partition_summary.go")
	assertPolicyPublicationFileHasNoCalls(t, facts, "partition_summary.go", "Get", "Put", "Trim", "Tick", "TickInto")
}

func TestPartitionSnapshotDoesNotBypassPoolBoundary(t *testing.T) {
	facts := parsePolicyPublicationASTFacts(t, "partition_snapshot.go")
	for _, forbidden := range []string{"classState", "bucket", "shard", "shards", "mustClassStateFor", "publishRuntimeSnapshot", "applyPlannedPoolBudgetBatchLocked", "executeTrimPlan"} {
		if facts.hasIdentifier(forbidden) || facts.hasSelector(forbidden) || facts.hasCall(forbidden) {
			t.Fatalf("partition_snapshot.go references %q; partition snapshot must use Pool-owned boundaries", forbidden)
		}
	}
}

func TestPartitionSummaryDoesNotBypassPoolBoundary(t *testing.T) {
	facts := parsePolicyPublicationASTFacts(t, "partition_summary.go")
	for _, forbidden := range []string{"classState", "bucket", "shard", "shards", "mustClassStateFor", "publishRuntimeSnapshot", "applyPlannedPoolBudgetBatchLocked", "executeTrimPlan"} {
		if facts.hasIdentifier(forbidden) || facts.hasSelector(forbidden) || facts.hasCall(forbidden) {
			t.Fatalf("partition_summary.go references %q; partition summary must use Pool-owned boundaries", forbidden)
		}
	}
}

func TestPartitionSnapshotDoesNotReferencePoolGroup(t *testing.T) {
	facts := parsePolicyPublicationASTFacts(t, "partition_snapshot.go")
	if facts.hasIdentifier("PoolGroup") || facts.hasSelector("PoolGroup") || facts.hasCall("PoolGroup") {
		t.Fatalf("partition_snapshot.go references PoolGroup; partition snapshot must stay partition-local")
	}
}

func TestPartitionSummaryDoesNotReferencePoolGroup(t *testing.T) {
	facts := parsePolicyPublicationASTFacts(t, "partition_summary.go")
	if facts.hasIdentifier("PoolGroup") || facts.hasSelector("PoolGroup") || facts.hasCall("PoolGroup") {
		t.Fatalf("partition_summary.go references PoolGroup; partition summary must stay partition-local")
	}
}

func TestSnapshotSummaryDoesNotMutateActiveRegistry(t *testing.T) {
	facts := parsePolicyPublicationASTFactsForFiles(t,
		"pool_summary.go",
		"pool_snapshot.go",
		"partition_summary.go",
		"partition_snapshot.go",
		"group_summary.go",
		"group_snapshot.go",
	)
	for _, forbidden := range []string{
		"markActive",
		"markActiveIndex",
		"markInactiveIndex",
		"markDirty",
		"markDirtyIndex",
		"markAllDirty",
		"markDirtyProcessed",
		"markDirtyIndexesProcessed",
		"resetDirty",
		"resetDirtyIndexes",
		"observeControllerActivity",
		"observeControllerActivityWithDirtyIndexes",
	} {
		if facts.hasIdentifier(forbidden) || facts.hasSelector(forbidden) || facts.hasCall(forbidden) {
			t.Fatalf("snapshot/summary code references mutating active-registry API %q", forbidden)
		}
	}
}

func TestGroupSnapshotDoesNotTouchPoolHotPath(t *testing.T) {
	facts := parsePolicyPublicationASTFacts(t, "group_snapshot.go")
	assertPolicyPublicationFileHasNoCalls(t, facts, "group_snapshot.go", "Get", "Put", "Trim", "TrimClass", "TrimShard")
}

func TestGroupSummaryDoesNotTouchPoolHotPath(t *testing.T) {
	facts := parsePolicyPublicationASTFacts(t, "group_summary.go")
	assertPolicyPublicationFileHasNoCalls(t, facts, "group_summary.go", "Get", "Put", "Trim", "TrimClass", "TrimShard")
}

func TestGroupSnapshotDoesNotScanPoolInternals(t *testing.T) {
	facts := parsePolicyPublicationASTFacts(t, "group_snapshot.go")
	for _, forbidden := range []string{"classState", "bucket", "shard", "shards", "mustClassStateFor"} {
		if facts.hasIdentifier(forbidden) || facts.hasSelector(forbidden) || facts.hasCall(forbidden) {
			t.Fatalf("group_snapshot.go references %q; group snapshot must not scan Pool internals", forbidden)
		}
	}
}

func TestGroupSummaryDoesNotScanPoolInternals(t *testing.T) {
	facts := parsePolicyPublicationASTFacts(t, "group_summary.go")
	for _, forbidden := range []string{"classState", "bucket", "shard", "shards", "mustClassStateFor"} {
		if facts.hasIdentifier(forbidden) || facts.hasSelector(forbidden) || facts.hasCall(forbidden) {
			t.Fatalf("group_summary.go references %q; group summary must not scan Pool internals", forbidden)
		}
	}
}

func TestGroupSnapshotDoesNotTickPartitions(t *testing.T) {
	facts := parsePolicyPublicationASTFacts(t, "group_snapshot.go")
	assertPolicyPublicationFileHasNoCalls(t, facts, "group_snapshot.go", "Tick", "TickInto")
}

func TestGroupSummaryDoesNotTickPartitions(t *testing.T) {
	facts := parsePolicyPublicationASTFacts(t, "group_summary.go")
	assertPolicyPublicationFileHasNoCalls(t, facts, "group_summary.go", "Tick", "TickInto")
}

func TestGroupSnapshotDoesNotManagePartitionSchedulers(t *testing.T) {
	facts := parsePolicyPublicationASTFacts(t, "group_snapshot.go")
	for _, forbidden := range []string{
		"startControllerScheduler",
		"stopControllerScheduler",
		"applyControllerSchedulerPolicyChange",
		"applyPublishedControllerSchedulerPolicyChange",
		"controllerScheduler",
	} {
		if facts.hasIdentifier(forbidden) || facts.hasSelector(forbidden) || facts.hasCall(forbidden) {
			t.Fatalf("group_snapshot.go references %q; group snapshot must not manage partition schedulers", forbidden)
		}
	}
}

func TestGroupSummaryDoesNotManagePartitionSchedulers(t *testing.T) {
	facts := parsePolicyPublicationASTFacts(t, "group_summary.go")
	for _, forbidden := range []string{
		"startControllerScheduler",
		"stopControllerScheduler",
		"applyControllerSchedulerPolicyChange",
		"applyPublishedControllerSchedulerPolicyChange",
		"controllerScheduler",
	} {
		if facts.hasIdentifier(forbidden) || facts.hasSelector(forbidden) || facts.hasCall(forbidden) {
			t.Fatalf("group_summary.go references %q; group summary must not manage partition schedulers", forbidden)
		}
	}
}

func TestGroupSummaryDoesNotEmbedFullSnapshots(t *testing.T) {
	facts := parsePolicyPublicationASTFacts(t, "group_summary.go")
	for _, forbidden := range []string{"PoolPartitionSnapshot", "PoolSnapshot"} {
		if facts.hasIdentifier(forbidden) || facts.hasSelector(forbidden) || facts.hasCall(forbidden) {
			t.Fatalf("group_summary.go references %q; group summary must not embed full snapshots", forbidden)
		}
	}
}

func TestGroupCodeDoesNotComputePartitionActiveSampling(t *testing.T) {
	facts := parsePolicyPublicationASTFactsForFiles(t,
		"group.go",
		"group_coordinator.go",
		"group_coordinator_evaluation.go",
		"group_summary.go",
		"group_snapshot.go",
	)
	for _, forbidden := range []string{
		"partitionActiveRegistry",
		"activeRegistry",
		"controllerSamplingDecision",
		"controllerSampleIndexes",
		"mergePartitionIndexSets",
		"allPartitionIndexes",
		"markDirtyProcessed",
		"markDirtyIndexesProcessed",
	} {
		if facts.hasIdentifier(forbidden) || facts.hasSelector(forbidden) || facts.hasCall(forbidden) {
			t.Fatalf("group code references partition active sampling primitive %q", forbidden)
		}
	}
}

func TestPartitionActiveRegistryDoesNotTouchPoolHotPath(t *testing.T) {
	facts := parsePolicyPublicationASTFacts(t, "partition_active_registry.go")
	for _, forbidden := range []string{
		"Get",
		"Put",
		"classState",
		"bucket",
		"shard",
		"PoolGroup",
		"startControllerScheduler",
		"stopControllerScheduler",
		"StartScheduler",
		"StopScheduler",
	} {
		if facts.hasIdentifier(forbidden) || facts.hasSelector(forbidden) || facts.hasCall(forbidden) {
			t.Fatalf("partition_active_registry.go references %q; active registry must stay partition-control local", forbidden)
		}
	}
}

func TestPartitionControllerSamplingDoesNotTouchPoolHotPath(t *testing.T) {
	facts := parsePolicyPublicationASTFacts(t, "partition_controller_sampling.go")
	for _, forbidden := range []string{
		"Get",
		"Put",
		"classState",
		"bucket",
		"shard",
		"PoolGroup",
		"startControllerScheduler",
		"stopControllerScheduler",
		"StartScheduler",
		"StopScheduler",
	} {
		if facts.hasIdentifier(forbidden) || facts.hasSelector(forbidden) || facts.hasCall(forbidden) {
			t.Fatalf("partition_controller_sampling.go references %q; sampling must stay partition-control local", forbidden)
		}
	}
}
