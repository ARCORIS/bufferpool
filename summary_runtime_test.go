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

import (
	"reflect"
	"sync/atomic"
	"testing"
	"time"
)

func TestPoolSummaryAfterNewPool(t *testing.T) {
	pool := MustNew(PoolConfig{Policy: poolTestSmallSingleShardPolicy()})
	defer closePoolForTest(t, pool)

	summary := pool.Summary()
	if summary.Lifecycle != LifecycleActive || summary.ClassCount == 0 || summary.ShardCount == 0 {
		t.Fatalf("Pool.Summary() = %+v, want active pool topology", summary)
	}
	if !summary.IsEmpty() {
		t.Fatalf("Pool.Summary().IsEmpty() = false, want true for new pool")
	}
}

func TestPoolSummaryAfterGetPutActivity(t *testing.T) {
	pool := MustNew(PoolConfig{Policy: poolTestSingleShardPolicy()})
	defer closePoolForTest(t, pool)

	buffer, err := pool.Get(300)
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if err := pool.Put(buffer); err != nil {
		t.Fatalf("Put() error = %v", err)
	}

	summary := pool.Summary()
	if summary.Counters.Gets != 1 || summary.Counters.Puts != 1 || summary.CurrentRetainedBuffers == 0 {
		t.Fatalf("Pool.Summary() = %+v, want Get/Put counters and retained storage", summary)
	}
}

func TestPoolSummaryAfterClose(t *testing.T) {
	pool := MustNew(PoolConfig{Policy: poolTestSingleShardPolicy()})
	if err := pool.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	if summary := pool.Summary(); summary.Lifecycle != LifecycleClosed {
		t.Fatalf("Pool.Summary().Lifecycle = %s, want closed", summary.Lifecycle)
	}
}

func TestPoolSummaryCopySafety(t *testing.T) {
	pool := MustNew(PoolConfig{Policy: poolTestSmallSingleShardPolicy()})
	defer closePoolForTest(t, pool)

	summary := pool.Summary()
	summary.Name = "mutated"
	summary.Counters.Gets = 999

	fresh := pool.Summary()
	if fresh.Name == "mutated" || fresh.Counters.Gets == 999 {
		t.Fatalf("mutating PoolSummary changed future summary: %+v", fresh)
	}
}

func TestPoolSummaryDoesNotIncludeClassSlices(t *testing.T) {
	if _, ok := reflect.TypeOf(PoolSummary{}).FieldByName("Classes"); ok {
		t.Fatalf("PoolSummary exposes Classes; summary must not include class slices")
	}
	assertSummaryTypeHasNoSlices(t, reflect.TypeOf(PoolSummary{}))
}

func TestPoolSummaryDoesNotMutateRuntime(t *testing.T) {
	pool := MustNew(PoolConfig{Policy: poolTestSingleShardPolicy()})
	defer closePoolForTest(t, pool)
	before := pool.currentRuntimeSnapshot()

	_ = pool.Summary()

	after := pool.currentRuntimeSnapshot()
	if after.Generation != before.Generation || after.Pressure != before.Pressure {
		t.Fatalf("runtime changed after Summary: before=%+v after=%+v", before, after)
	}
}

func TestPoolSummaryMatchesPoolSnapshotTopLevelFields(t *testing.T) {
	pool := MustNew(PoolConfig{Policy: poolTestSingleShardPolicy()})
	defer closePoolForTest(t, pool)

	summary := pool.Summary()
	snapshot := pool.Snapshot()

	if summary.Name != snapshot.Name ||
		summary.Lifecycle != snapshot.Lifecycle ||
		summary.Generation != snapshot.Generation ||
		summary.PolicyGeneration != snapshot.PolicyGeneration ||
		summary.Pressure != snapshot.Pressure ||
		summary.ClassCount != snapshot.ClassCount() ||
		summary.ShardCount != snapshot.ShardCount() ||
		summary.CurrentRetainedBuffers != snapshot.CurrentRetainedBuffers ||
		summary.CurrentRetainedBytes != snapshot.CurrentRetainedBytes {
		t.Fatalf("summary = %+v snapshot = %+v, want matching top-level fields", summary, snapshot)
	}
}

func TestPoolSummaryConcurrentGetPut(t *testing.T) {
	pool := MustNew(PoolConfig{Policy: poolTestSingleShardPolicy()})
	defer closePoolForTest(t, pool)

	runPoolSummaryBesideWork(t, pool, func() error {
		buffer, err := pool.Get(300)
		if err != nil {
			return err
		}
		return pool.Put(buffer)
	})
}

func TestPoolSummaryConcurrentClose(t *testing.T) {
	pool := MustNew(PoolConfig{Policy: poolTestSingleShardPolicy()})
	runSnapshotBesideClose(t, func() { _ = pool.Summary() }, pool.Close)
	if summary := pool.Summary(); summary.Lifecycle != LifecycleClosed {
		t.Fatalf("summary lifecycle = %s, want closed", summary.Lifecycle)
	}
}

func TestPoolPartitionSummaryAfterNewPartition(t *testing.T) {
	partition := testNewPoolPartition(t, "alpha", "beta")

	summary := partition.Summary()
	if summary.Lifecycle != LifecycleActive || summary.PoolCount != 2 || summary.ActivePoolCount != 2 || len(summary.Pools) != 2 {
		t.Fatalf("PoolPartition.Summary() = %+v, want active two-pool summary", summary)
	}
}

func TestPoolPartitionSummaryAfterAcquireRelease(t *testing.T) {
	partition := testNewPoolPartition(t, "primary")
	lease, err := partition.Acquire("primary", 300)
	requirePartitionNoError(t, err)
	requirePartitionNoError(t, partition.Release(lease, lease.Buffer()))

	summary := partition.Summary()
	if summary.Metrics.LeaseAcquisitions != 1 || summary.Metrics.LeaseReleases != 1 || summary.ActiveLeaseCount != 0 {
		t.Fatalf("PoolPartition.Summary() = %+v, want one released lease", summary)
	}
}

func TestPoolPartitionSummaryAfterTick(t *testing.T) {
	partition := testNewPoolPartition(t, "primary")
	var report PartitionControllerReport
	requirePartitionNoError(t, partition.TickInto(&report))

	if summary := partition.Summary(); summary.ControllerStatus != report.Status {
		t.Fatalf("summary controller status = %+v, want %+v", summary.ControllerStatus, report.Status)
	}
}

func TestPoolPartitionSummaryAfterPublishPolicy(t *testing.T) {
	partition := newPartitionPolicyUpdatePartition(t, "alpha", "beta")

	result, err := partition.PublishPolicy(partitionPolicyUpdatePolicy(2*KiB, false))
	requirePartitionNoError(t, err)

	summary := partition.Summary()
	if summary.PolicyGeneration != result.Generation || summary.Budget.MaxRetainedBytes != 2*KiB.Bytes() {
		t.Fatalf("summary = %+v publication = %+v, want published generation and budget", summary, result)
	}
}

func TestPoolPartitionSummaryAfterSchedulerEnableDisableRetime(t *testing.T) {
	factory := newRecordingControllerSchedulerTickerFactory()
	partition, err := newPoolPartitionWithControllerSchedulerTickerFactory(partitionPolicyUpdateConfig("alpha"), factory.factory)
	requirePartitionNoError(t, err)
	t.Cleanup(func() { requirePartitionNoError(t, partition.Close()) })

	enable := partition.Policy()
	enable.Controller = PartitionControllerPolicy{Enabled: true, TickInterval: time.Second}
	enableResult, err := partition.PublishPolicy(enable)
	requirePartitionNoError(t, err)
	assertPartitionSchedulerSummary(t, partition.Summary(), true, true, time.Second)
	if !enableResult.SchedulerApplied {
		t.Fatalf("enable result = %+v, want SchedulerApplied", enableResult)
	}

	retime := partition.Policy()
	retime.Controller.TickInterval = 2 * time.Second
	retimeResult, err := partition.PublishPolicy(retime)
	requirePartitionNoError(t, err)
	assertPartitionSchedulerSummary(t, partition.Summary(), true, true, 2*time.Second)
	if !retimeResult.SchedulerApplied {
		t.Fatalf("retime result = %+v, want SchedulerApplied", retimeResult)
	}

	disable := partition.Policy()
	disable.Controller = PartitionControllerPolicy{}
	disableResult, err := partition.PublishPolicy(disable)
	requirePartitionNoError(t, err)
	assertPartitionSchedulerSummary(t, partition.Summary(), false, false, 0)
	if !disableResult.SchedulerApplied {
		t.Fatalf("disable result = %+v, want SchedulerApplied", disableResult)
	}
}

func TestPoolPartitionSummaryAfterClose(t *testing.T) {
	partition := newPartitionPolicyUpdatePartition(t, "alpha")
	requirePartitionNoError(t, partition.Close())

	summary := partition.Summary()
	if summary.Lifecycle != LifecycleClosed || summary.Scheduler.Running {
		t.Fatalf("summary after close = %+v, want closed with scheduler stopped", summary)
	}
}

func TestPoolPartitionSummaryDoesNotEmbedFullPoolSnapshots(t *testing.T) {
	if _, ok := reflect.TypeOf(PoolPartitionPoolSummary{}).FieldByName("Pool"); ok {
		t.Fatalf("PoolPartitionPoolSummary embeds Pool; summary must not embed full Pool snapshots")
	}
	assertSummaryTypeDoesNotContain(t, reflect.TypeOf(PoolPartitionSummary{}), reflect.TypeOf(PoolSnapshot{}))
	assertSummaryTypeDoesNotContain(t, reflect.TypeOf(PoolPartitionPoolSummary{}), reflect.TypeOf(PoolSnapshot{}))
}

func TestPoolPartitionSummaryMatchesSnapshotTopLevelFields(t *testing.T) {
	partition := newPartitionPolicyUpdatePartition(t, "alpha", "beta")

	summary := partition.Summary()
	snapshot := partition.Snapshot()

	if summary.Name != snapshot.Name ||
		summary.Lifecycle != snapshot.Lifecycle ||
		summary.Generation != snapshot.Generation ||
		summary.PolicyGeneration != snapshot.PolicyGeneration ||
		summary.PressureSignal != snapshot.PressureSignal ||
		summary.Pressure != snapshot.Pressure ||
		summary.Budget != snapshot.Budget ||
		summary.ControllerStatus != snapshot.ControllerStatus ||
		summary.Scheduler != snapshot.Scheduler ||
		summary.PoolCount != snapshot.PoolCount() ||
		summary.ActivePoolCount != snapshot.ActivePoolCount ||
		summary.DirtyPoolCount != snapshot.DirtyPoolCount ||
		summary.Metrics != snapshot.Metrics {
		t.Fatalf("summary = %+v snapshot = %+v, want matching top-level fields", summary, snapshot)
	}
}

func TestPoolPartitionSummaryCopySafety(t *testing.T) {
	partition := testNewPoolPartition(t, "primary")

	summary := partition.Summary()
	if len(summary.Pools) == 0 {
		t.Fatalf("test requires Pool summaries")
	}
	summary.Pools[0].Name = "mutated"

	if fresh := partition.Summary(); fresh.Pools[0].Name == "mutated" {
		t.Fatalf("mutating Pool summary slice changed future summary")
	}
}

func TestPoolPartitionSummaryConcurrentAcquireRelease(t *testing.T) {
	partition := testNewPoolPartition(t, "primary")
	runPartitionSummaryBesideWork(t, partition, func() error {
		lease, err := partition.Acquire("primary", 300)
		if err != nil {
			return err
		}
		return partition.Release(lease, lease.Buffer())
	})
}

func TestPoolPartitionSummaryConcurrentTickInto(t *testing.T) {
	partition := testNewPoolPartition(t, "primary")
	runPartitionSummaryBesideWork(t, partition, func() error {
		var report PartitionControllerReport
		return partition.TickInto(&report)
	})
}

func TestPoolPartitionSummaryConcurrentPublishPolicy(t *testing.T) {
	partition := newPartitionPolicyUpdatePartition(t, "alpha")
	var iteration int
	runPartitionSummaryBesideWork(t, partition, func() error {
		iteration++
		_, err := partition.PublishPolicy(partitionPolicyUpdatePolicy(SizeFromBytes(uint64(iteration%2+1)*KiB.Bytes()), iteration%2 == 0))
		return err
	})
}

func TestPoolPartitionSummaryConcurrentClose(t *testing.T) {
	partition := MustNewPoolPartition(partitionPolicyUpdateConfig("alpha"))
	runSnapshotBesideClose(t, func() { _ = partition.Summary() }, partition.Close)
	if summary := partition.Summary(); summary.Lifecycle != LifecycleClosed {
		t.Fatalf("summary lifecycle = %s, want closed", summary.Lifecycle)
	}
}

func TestPoolGroupSummaryAfterNewGroup(t *testing.T) {
	group := testNewPoolGroup(t, "alpha", "beta")

	summary := group.Summary()
	if summary.Lifecycle != LifecycleActive || summary.PartitionCount != 2 || len(summary.Partitions) != 2 {
		t.Fatalf("PoolGroup.Summary() = %+v, want active two-partition summary", summary)
	}
}

func TestPoolGroupSummaryAfterAcquireRelease(t *testing.T) {
	group := testNewPoolGroup(t, "alpha")
	lease, err := group.Acquire("alpha-pool", 300)
	requireGroupNoError(t, err)
	requireGroupNoError(t, group.Release(lease, lease.Buffer()))

	summary := group.Summary()
	if summary.Metrics.LeaseAcquisitions != 1 || summary.Metrics.LeaseReleases != 1 {
		t.Fatalf("PoolGroup.Summary() = %+v, want one released lease", summary)
	}
}

func TestPoolGroupSummaryAfterTick(t *testing.T) {
	group := testNewPoolGroup(t, "alpha")
	var report PoolGroupCoordinatorReport
	requireGroupNoError(t, group.TickInto(&report))

	if summary := group.Summary(); summary.CoordinatorStatus != report.Status {
		t.Fatalf("summary coordinator status = %+v, want %+v", summary.CoordinatorStatus, report.Status)
	}
}

func TestPoolGroupSummaryAfterPublishPolicy(t *testing.T) {
	group := newGroupPolicyUpdateGroup(t, "alpha", "beta")

	result, err := group.PublishPolicy(groupPolicyUpdatePolicy(2 * KiB))
	requireGroupNoError(t, err)

	summary := group.Summary()
	if summary.PolicyGeneration != result.Generation || PartitionBudgetSnapshot(summary.Budget).MaxRetainedBytes != 2*KiB.Bytes() {
		t.Fatalf("summary = %+v publication = %+v, want published generation and budget", summary, result)
	}
}

func TestPoolGroupSummaryAfterSchedulerEnableDisableRetime(t *testing.T) {
	factory := newRecordingControllerSchedulerTickerFactory()
	group, err := newPoolGroupWithCoordinatorSchedulerTickerFactory(groupPolicyUpdateConfig("alpha"), factory.factory)
	requireGroupNoError(t, err)
	t.Cleanup(func() { requireGroupNoError(t, group.Close()) })

	enable := group.Policy()
	enable.Coordinator = PoolGroupCoordinatorPolicy{Enabled: true, TickInterval: time.Second}
	enableResult, err := group.PublishPolicy(enable)
	requireGroupNoError(t, err)
	assertGroupSchedulerSummary(t, group.Summary(), true, true, time.Second)
	if !enableResult.SchedulerApplied {
		t.Fatalf("enable result = %+v, want SchedulerApplied", enableResult)
	}

	retime := group.Policy()
	retime.Coordinator.TickInterval = 2 * time.Second
	retimeResult, err := group.PublishPolicy(retime)
	requireGroupNoError(t, err)
	assertGroupSchedulerSummary(t, group.Summary(), true, true, 2*time.Second)
	if !retimeResult.SchedulerApplied {
		t.Fatalf("retime result = %+v, want SchedulerApplied", retimeResult)
	}

	disable := group.Policy()
	disable.Coordinator = PoolGroupCoordinatorPolicy{}
	disableResult, err := group.PublishPolicy(disable)
	requireGroupNoError(t, err)
	assertGroupSchedulerSummary(t, group.Summary(), false, false, 0)
	if !disableResult.SchedulerApplied {
		t.Fatalf("disable result = %+v, want SchedulerApplied", disableResult)
	}
}

func TestPoolGroupSummaryAfterClose(t *testing.T) {
	group := newGroupPolicyUpdateGroup(t, "alpha")
	requireGroupNoError(t, group.Close())

	summary := group.Summary()
	if summary.Lifecycle != LifecycleClosed || summary.Scheduler.Running {
		t.Fatalf("summary after close = %+v, want closed with scheduler stopped", summary)
	}
}

func TestPoolGroupSummaryDoesNotEmbedFullPartitionSnapshots(t *testing.T) {
	if _, ok := reflect.TypeOf(PoolGroupPartitionSummary{}).FieldByName("Partition"); ok {
		t.Fatalf("PoolGroupPartitionSummary embeds Partition; summary must not embed full partition snapshots")
	}
	assertSummaryTypeDoesNotContain(t, reflect.TypeOf(PoolGroupSummary{}), reflect.TypeOf(PoolPartitionSnapshot{}))
	assertSummaryTypeDoesNotContain(t, reflect.TypeOf(PoolGroupPartitionSummary{}), reflect.TypeOf(PoolPartitionSnapshot{}))
}

func TestPoolGroupSummaryDoesNotEmbedFullPoolSnapshots(t *testing.T) {
	assertSummaryTypeDoesNotContain(t, reflect.TypeOf(PoolGroupSummary{}), reflect.TypeOf(PoolSnapshot{}))
	assertSummaryTypeDoesNotContain(t, reflect.TypeOf(PoolGroupPartitionSummary{}), reflect.TypeOf(PoolSnapshot{}))
}

func TestPoolGroupSummaryMatchesSnapshotTopLevelFields(t *testing.T) {
	group := newGroupPolicyUpdateGroup(t, "alpha", "beta")

	summary := group.Summary()
	snapshot := group.Snapshot()

	if summary.Name != snapshot.Name ||
		summary.Lifecycle != snapshot.Lifecycle ||
		summary.Generation != snapshot.Generation ||
		summary.PolicyGeneration != snapshot.PolicyGeneration ||
		summary.PressureSignal != snapshot.PressureSignal ||
		summary.Pressure != snapshot.Pressure ||
		summary.Budget != snapshot.Budget ||
		summary.CoordinatorStatus != snapshot.CoordinatorStatus ||
		summary.Scheduler != snapshot.Scheduler ||
		summary.PartitionCount != snapshot.PartitionCount() ||
		summary.Metrics != snapshot.Metrics {
		t.Fatalf("summary = %+v snapshot = %+v, want matching top-level fields", summary, snapshot)
	}
}

func TestPoolGroupSummaryCopySafety(t *testing.T) {
	group := testNewPoolGroup(t, "alpha")

	summary := group.Summary()
	if len(summary.Partitions) == 0 {
		t.Fatalf("test requires partition summaries")
	}
	summary.Partitions[0].Name = "mutated"

	if fresh := group.Summary(); fresh.Partitions[0].Name == "mutated" {
		t.Fatalf("mutating partition summary slice changed future summary")
	}
}

func TestPoolGroupSummaryConcurrentAcquireRelease(t *testing.T) {
	group := testNewPoolGroup(t, "alpha")
	runGroupSummaryBesideWork(t, group, func() error {
		lease, err := group.Acquire("alpha-pool", 300)
		if err != nil {
			return err
		}
		return group.Release(lease, lease.Buffer())
	})
}

func TestPoolGroupSummaryConcurrentTickInto(t *testing.T) {
	group := testNewPoolGroup(t, "alpha")
	runGroupSummaryBesideWork(t, group, func() error {
		var report PoolGroupCoordinatorReport
		return group.TickInto(&report)
	})
}

func TestPoolGroupSummaryConcurrentPublishPolicy(t *testing.T) {
	group := newGroupPolicyUpdateGroup(t, "alpha")
	var iteration int
	runGroupSummaryBesideWork(t, group, func() error {
		iteration++
		_, err := group.PublishPolicy(groupPolicyUpdatePolicy(SizeFromBytes(uint64(iteration%2+1) * KiB.Bytes())))
		return err
	})
}

func TestPoolGroupSummaryConcurrentClose(t *testing.T) {
	group := MustNewPoolGroup(groupPolicyUpdateConfig("alpha"))
	runSnapshotBesideClose(t, func() { _ = group.Summary() }, group.Close)
	if summary := group.Summary(); summary.Lifecycle != LifecycleClosed {
		t.Fatalf("summary lifecycle = %s, want closed", summary.Lifecycle)
	}
}

func TestPartitionActiveRegistryBitCountBoundaries(t *testing.T) {
	for _, total := range []int{0, 1, 63, 64, 65, 127, 128, 129} {
		words := make([]atomic.Uint64, partitionActiveRegistryChunkCount(total)+1)
		for index := 0; index < total; index++ {
			partitionActiveRegistrySetBit(words, index)
		}
		partitionActiveRegistrySetBit(words, total)

		if got := partitionActiveRegistryBitCount(words, total); got != total {
			t.Fatalf("partitionActiveRegistryBitCount(total=%d) = %d, want %d", total, got, total)
		}
	}
}

func TestPoolPartitionSummaryActiveDirtyCounts(t *testing.T) {
	partition := newPartitionPolicyUpdatePartition(t, "alpha", "beta", "gamma")
	partition.activeRegistry.resetDirty()
	requirePartitionNoError(t, partition.activeRegistry.markInactiveIndex(1))
	requirePartitionNoError(t, partition.activeRegistry.markDirtyIndex(2))

	summary := partition.Summary()
	if summary.ActivePoolCount != 2 || summary.DirtyPoolCount != 1 {
		t.Fatalf("summary active/dirty = %d/%d, want 2/1", summary.ActivePoolCount, summary.DirtyPoolCount)
	}
}

func TestPoolPartitionSnapshotActiveDirtyCounts(t *testing.T) {
	partition := newPartitionPolicyUpdatePartition(t, "alpha", "beta", "gamma")
	partition.activeRegistry.resetDirty()
	requirePartitionNoError(t, partition.activeRegistry.markInactiveIndex(1))
	requirePartitionNoError(t, partition.activeRegistry.markDirtyIndex(2))

	snapshot := partition.Snapshot()
	if snapshot.ActivePoolCount != 2 || snapshot.DirtyPoolCount != 1 {
		t.Fatalf("snapshot active/dirty = %d/%d, want 2/1", snapshot.ActivePoolCount, snapshot.DirtyPoolCount)
	}
}

func TestPoolPartitionSummaryActiveDirtyCountsAfterIdleExpiry(t *testing.T) {
	partition := testNewPoolPartition(t, "alpha", "beta")
	expirePartitionActiveRegistryForSummaryTest(t, partition)

	summary := partition.Summary()
	if summary.ActivePoolCount != 0 || summary.DirtyPoolCount != 0 {
		t.Fatalf("summary active/dirty after expiry = %d/%d, want 0/0", summary.ActivePoolCount, summary.DirtyPoolCount)
	}
}

func TestPoolPartitionSnapshotActiveDirtyCountsAfterIdleExpiry(t *testing.T) {
	partition := testNewPoolPartition(t, "alpha", "beta")
	expirePartitionActiveRegistryForSummaryTest(t, partition)

	snapshot := partition.Snapshot()
	if snapshot.ActivePoolCount != 0 || snapshot.DirtyPoolCount != 0 {
		t.Fatalf("snapshot active/dirty after expiry = %d/%d, want 0/0", snapshot.ActivePoolCount, snapshot.DirtyPoolCount)
	}
}

func TestPoolGroupSummaryPartitionActiveDirtyCountsAfterIdleExpiry(t *testing.T) {
	group := testNewPoolGroup(t, "alpha")
	partition, ok := group.partition("alpha")
	if !ok {
		t.Fatal("partition alpha not found")
	}
	expirePartitionActiveRegistryForSummaryTest(t, partition)

	summary := group.Summary()
	if len(summary.Partitions) != 1 ||
		summary.Partitions[0].ActivePoolCount != 0 ||
		summary.Partitions[0].DirtyPoolCount != 0 {
		t.Fatalf("group summary partitions = %+v, want expired active/dirty counts", summary.Partitions)
	}
}

func TestPoolGroupSnapshotPartitionActiveDirtyCountsAfterIdleExpiry(t *testing.T) {
	group := testNewPoolGroup(t, "alpha")
	partition, ok := group.partition("alpha")
	if !ok {
		t.Fatal("partition alpha not found")
	}
	expirePartitionActiveRegistryForSummaryTest(t, partition)

	snapshot := group.Snapshot()
	if len(snapshot.Partitions) != 1 ||
		snapshot.Partitions[0].ActivePoolCount != 0 ||
		snapshot.Partitions[0].DirtyPoolCount != 0 ||
		snapshot.Partitions[0].Partition.ActivePoolCount != 0 ||
		snapshot.Partitions[0].Partition.DirtyPoolCount != 0 {
		t.Fatalf("group snapshot partitions = %+v, want expired active/dirty counts", snapshot.Partitions)
	}
}

func TestPoolPartitionSummaryActiveDirtyCountsAfterSelectedCycle(t *testing.T) {
	partition := testNewPoolPartition(t, "alpha", "beta")
	runSelectedCycleForSummaryTest(t, partition)

	summary := partition.Summary()
	if summary.ActivePoolCount != 1 || summary.DirtyPoolCount != 0 {
		t.Fatalf("summary active/dirty after selected cycle = %d/%d, want 1/0", summary.ActivePoolCount, summary.DirtyPoolCount)
	}
}

func TestPoolPartitionSnapshotActiveDirtyCountsAfterSelectedCycle(t *testing.T) {
	partition := testNewPoolPartition(t, "alpha", "beta")
	runSelectedCycleForSummaryTest(t, partition)

	snapshot := partition.Snapshot()
	if snapshot.ActivePoolCount != 1 || snapshot.DirtyPoolCount != 0 {
		t.Fatalf("snapshot active/dirty after selected cycle = %d/%d, want 1/0", snapshot.ActivePoolCount, snapshot.DirtyPoolCount)
	}
}

func TestPoolGroupSummaryPartitionActiveDirtyCountsAfterSelectedCycle(t *testing.T) {
	group := testNewPoolGroup(t, "alpha")
	partition, ok := group.partition("alpha")
	if !ok {
		t.Fatal("partition alpha not found")
	}
	runSelectedCycleForSummaryTest(t, partition)

	summary := group.Summary()
	if len(summary.Partitions) != 1 ||
		summary.Partitions[0].ActivePoolCount != 1 ||
		summary.Partitions[0].DirtyPoolCount != 0 {
		t.Fatalf("group summary partitions = %+v, want selected-cycle active/dirty counts", summary.Partitions)
	}
}

func TestPoolGroupSnapshotPartitionActiveDirtyCountsAfterSelectedCycle(t *testing.T) {
	group := testNewPoolGroup(t, "alpha")
	partition, ok := group.partition("alpha")
	if !ok {
		t.Fatal("partition alpha not found")
	}
	runSelectedCycleForSummaryTest(t, partition)

	snapshot := group.Snapshot()
	if len(snapshot.Partitions) != 1 ||
		snapshot.Partitions[0].ActivePoolCount != 1 ||
		snapshot.Partitions[0].DirtyPoolCount != 0 ||
		snapshot.Partitions[0].Partition.ActivePoolCount != 1 ||
		snapshot.Partitions[0].Partition.DirtyPoolCount != 0 {
		t.Fatalf("group snapshot partitions = %+v, want selected-cycle active/dirty counts", snapshot.Partitions)
	}
}

func TestSummarySnapshotDoNotClearDirtyMarkers(t *testing.T) {
	partition := testNewPoolPartition(t, "alpha", "beta")
	partition.activeRegistry.resetDirty()
	requirePartitionNoError(t, partition.activeRegistry.markDirtyIndex(1))

	_ = partition.Summary()
	_ = partition.Snapshot()

	if dirty := partition.controllerDirtyIndexes(nil); !reflect.DeepEqual(dirty, []int{1}) {
		t.Fatalf("dirty indexes after summary/snapshot = %v, want [1]", dirty)
	}
}

func TestSummarySnapshotDoNotTriggerFullScan(t *testing.T) {
	partition := testNewPoolPartition(t, "alpha", "beta")
	tickPartitionForSamplingTest(t, partition)
	deactivateAllPartitionPoolsForSamplingTest(t, partition)
	beforeCycles := partition.controller.cyclesSinceFullScan
	beforeScope := partition.controller.lastSampleScope

	_ = partition.Summary()
	_ = partition.Snapshot()

	if partition.controller.cyclesSinceFullScan != beforeCycles ||
		partition.controller.lastSampleScope != beforeScope {
		t.Fatalf("controller cadence after summary/snapshot = cycles %d scope %d, want %d/%d",
			partition.controller.cyclesSinceFullScan, partition.controller.lastSampleScope, beforeCycles, beforeScope)
	}
}

func expirePartitionActiveRegistryForSummaryTest(t *testing.T, partition *PoolPartition) {
	t.Helper()
	for i := 0; i < 3; i++ {
		requirePartitionNoError(t, partition.TickInto(&PartitionControllerReport{}))
	}
}

func runSelectedCycleForSummaryTest(t *testing.T, partition *PoolPartition) {
	t.Helper()
	tickPartitionForSamplingTest(t, partition)
	deactivateAllPartitionPoolsForSamplingTest(t, partition)
	requirePartitionNoError(t, partition.activeRegistry.markDirtyIndex(0))
	tickPartitionForSamplingTest(t, partition)
}

func TestPoolPartitionSummaryPoolSliceCopySafety(t *testing.T) {
	partition := testNewPoolPartition(t, "primary")

	summary := partition.Summary()
	if len(summary.Pools) == 0 {
		t.Fatalf("test requires Pool summaries")
	}
	summary.Pools[0].RetainedBytes = 999

	if fresh := partition.Summary(); fresh.Pools[0].RetainedBytes == 999 {
		t.Fatalf("mutating Pool summary slice changed future summary")
	}
}

func TestPoolGroupSummaryPartitionSliceCopySafety(t *testing.T) {
	group := testNewPoolGroup(t, "alpha")

	summary := group.Summary()
	if len(summary.Partitions) == 0 {
		t.Fatalf("test requires partition summaries")
	}
	summary.Partitions[0].PoolCount = 999

	if fresh := group.Summary(); fresh.Partitions[0].PoolCount == 999 {
		t.Fatalf("mutating partition summary slice changed future summary")
	}
}

func TestPoolSnapshotNestedSliceCopySafety(t *testing.T) {
	pool := MustNew(PoolConfig{Policy: poolTestSmallSingleShardPolicy()})
	defer closePoolForTest(t, pool)

	snapshot := pool.Snapshot()
	if len(snapshot.Classes) == 0 || len(snapshot.Classes[0].Shards) == 0 {
		t.Fatalf("test requires nested Pool snapshot slices")
	}
	snapshot.Classes[0].Shards[0].Index = 999

	if fresh := pool.Snapshot(); fresh.Classes[0].Shards[0].Index == 999 {
		t.Fatalf("mutating nested Pool snapshot slice changed future snapshot")
	}
}

func TestPoolPartitionSnapshotNestedSliceCopySafety(t *testing.T) {
	partition := testNewPoolPartition(t, "primary")

	snapshot := partition.Snapshot()
	if len(snapshot.Pools) == 0 || len(snapshot.Pools[0].Pool.Classes) == 0 || len(snapshot.Pools[0].Pool.Classes[0].Shards) == 0 {
		t.Fatalf("test requires nested partition snapshot slices")
	}
	snapshot.Pools[0].Pool.Classes[0].Shards[0].Index = 999

	if fresh := partition.Snapshot(); fresh.Pools[0].Pool.Classes[0].Shards[0].Index == 999 {
		t.Fatalf("mutating nested partition snapshot slice changed future snapshot")
	}
}

func TestPoolGroupSnapshotNestedSliceCopySafety(t *testing.T) {
	group := testNewPoolGroup(t, "alpha")

	snapshot := group.Snapshot()
	if len(snapshot.Partitions) == 0 ||
		len(snapshot.Partitions[0].Partition.Pools) == 0 ||
		len(snapshot.Partitions[0].Partition.Pools[0].Pool.Classes) == 0 ||
		len(snapshot.Partitions[0].Partition.Pools[0].Pool.Classes[0].Shards) == 0 {
		t.Fatalf("test requires nested group snapshot slices")
	}
	snapshot.Partitions[0].Partition.Pools[0].Pool.Classes[0].Shards[0].Index = 999

	if fresh := group.Snapshot(); fresh.Partitions[0].Partition.Pools[0].Pool.Classes[0].Shards[0].Index == 999 {
		t.Fatalf("mutating nested group snapshot slice changed future snapshot")
	}
}

func assertPartitionSchedulerSummary(t *testing.T, summary PoolPartitionSummary, enabled bool, running bool, interval time.Duration) {
	t.Helper()
	if summary.Scheduler.EnabledByPolicy != enabled || summary.Scheduler.Running != running || summary.Scheduler.Interval != interval {
		t.Fatalf("partition scheduler summary = %+v, want enabled=%v running=%v interval=%s",
			summary.Scheduler, enabled, running, interval)
	}
}

func assertGroupSchedulerSummary(t *testing.T, summary PoolGroupSummary, enabled bool, running bool, interval time.Duration) {
	t.Helper()
	if summary.Scheduler.EnabledByPolicy != enabled || summary.Scheduler.Running != running || summary.Scheduler.Interval != interval {
		t.Fatalf("group scheduler summary = %+v, want enabled=%v running=%v interval=%s",
			summary.Scheduler, enabled, running, interval)
	}
}

func assertSummaryTypeHasNoSlices(t *testing.T, typ reflect.Type) {
	t.Helper()
	for index := 0; index < typ.NumField(); index++ {
		field := typ.Field(index)
		if field.Type.Kind() == reflect.Slice {
			t.Fatalf("%s contains slice field %s; PoolSummary must stay aggregate-only", typ.Name(), field.Name)
		}
	}
}

func assertSummaryTypeDoesNotContain(t *testing.T, typ reflect.Type, forbidden reflect.Type) {
	t.Helper()
	for index := 0; index < typ.NumField(); index++ {
		fieldType := typ.Field(index).Type
		if fieldType == forbidden {
			t.Fatalf("%s contains %s; summary must not embed full snapshots", typ.Name(), forbidden.Name())
		}
		if fieldType.Kind() == reflect.Slice && fieldType.Elem() == forbidden {
			t.Fatalf("%s contains []%s; summary must not embed full snapshots", typ.Name(), forbidden.Name())
		}
	}
}

func runPoolSummaryBesideWork(t *testing.T, pool *Pool, work func() error) {
	t.Helper()
	runSnapshotBesideWork(t, func() {
		summary := pool.Summary()
		if summary.PolicyGeneration.IsZero() {
			t.Errorf("Pool summary policy generation is zero")
		}
	}, work)
}

func runPartitionSummaryBesideWork(t *testing.T, partition *PoolPartition, work func() error) {
	t.Helper()
	runSnapshotBesideWork(t, func() {
		summary := partition.Summary()
		if summary.PolicyGeneration.IsZero() {
			t.Errorf("partition summary policy generation is zero")
		}
	}, work)
}

func runGroupSummaryBesideWork(t *testing.T, group *PoolGroup, work func() error) {
	t.Helper()
	runSnapshotBesideWork(t, func() {
		summary := group.Summary()
		if summary.PolicyGeneration.IsZero() {
			t.Errorf("group summary policy generation is zero")
		}
	}, work)
}
