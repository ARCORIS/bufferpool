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

func TestPartitionSnapshotDoesNotTouchPoolHotPath(t *testing.T) {
	facts := parsePolicyPublicationASTFacts(t, "partition_snapshot.go")
	assertPolicyPublicationFileHasNoCalls(t, facts, "partition_snapshot.go", "Get", "Put", "Trim", "Tick", "TickInto")
}

func TestPartitionSnapshotDoesNotBypassPoolBoundary(t *testing.T) {
	facts := parsePolicyPublicationASTFacts(t, "partition_snapshot.go")
	for _, forbidden := range []string{"classState", "bucket", "shard", "shards", "mustClassStateFor", "publishRuntimeSnapshot", "applyPlannedPoolBudgetBatchLocked", "executeTrimPlan"} {
		if facts.hasIdentifier(forbidden) || facts.hasSelector(forbidden) || facts.hasCall(forbidden) {
			t.Fatalf("partition_snapshot.go references %q; partition snapshot must use Pool-owned boundaries", forbidden)
		}
	}
}

func TestPartitionSnapshotDoesNotReferencePoolGroup(t *testing.T) {
	facts := parsePolicyPublicationASTFacts(t, "partition_snapshot.go")
	if facts.hasIdentifier("PoolGroup") || facts.hasSelector("PoolGroup") || facts.hasCall("PoolGroup") {
		t.Fatalf("partition_snapshot.go references PoolGroup; partition snapshot must stay partition-local")
	}
}

func TestGroupSnapshotDoesNotTouchPoolHotPath(t *testing.T) {
	facts := parsePolicyPublicationASTFacts(t, "group_snapshot.go")
	assertPolicyPublicationFileHasNoCalls(t, facts, "group_snapshot.go", "Get", "Put", "Trim", "TrimClass", "TrimShard")
}

func TestGroupSnapshotDoesNotScanPoolInternals(t *testing.T) {
	facts := parsePolicyPublicationASTFacts(t, "group_snapshot.go")
	for _, forbidden := range []string{"classState", "bucket", "shard", "shards", "mustClassStateFor"} {
		if facts.hasIdentifier(forbidden) || facts.hasSelector(forbidden) || facts.hasCall(forbidden) {
			t.Fatalf("group_snapshot.go references %q; group snapshot must not scan Pool internals", forbidden)
		}
	}
}

func TestGroupSnapshotDoesNotTickPartitions(t *testing.T) {
	facts := parsePolicyPublicationASTFacts(t, "group_snapshot.go")
	assertPolicyPublicationFileHasNoCalls(t, facts, "group_snapshot.go", "Tick", "TickInto")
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
