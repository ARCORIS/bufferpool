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
	"errors"
	"sync"
	"testing"
	"time"
)

func TestControllerSchedulerSnapshotDisabledByDefault(t *testing.T) {
	partition := testNewPoolPartition(t, "primary")
	group := testNewPoolGroup(t, "alpha")

	partitionSnapshot := partition.Snapshot()
	if partitionSnapshot.Scheduler != (ControllerSchedulerSnapshot{}) {
		t.Fatalf("partition scheduler snapshot = %+v, want disabled zero value", partitionSnapshot.Scheduler)
	}

	groupSnapshot := group.Snapshot()
	if groupSnapshot.Scheduler != (ControllerSchedulerSnapshot{}) {
		t.Fatalf("group scheduler snapshot = %+v, want disabled zero value", groupSnapshot.Scheduler)
	}
}

func TestPoolSnapshotZeroValueOrUninitializedBehavior(t *testing.T) {
	var pool Pool

	assertPoolPanic(t, errUninitializedPool, func() {
		_ = pool.Snapshot()
	})
}

func TestPoolSnapshotAfterClose(t *testing.T) {
	pool := MustNew(PoolConfig{Policy: poolTestSingleShardPolicy()})
	if err := pool.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	snapshot := pool.Snapshot()
	if snapshot.Lifecycle != LifecycleClosed {
		t.Fatalf("snapshot lifecycle = %s, want closed", snapshot.Lifecycle)
	}
}

func TestPoolSnapshotDoesNotMutateRuntime(t *testing.T) {
	pool := MustNew(PoolConfig{Policy: poolTestSingleShardPolicy()})
	defer closePoolForTest(t, pool)
	before := pool.currentRuntimeSnapshot()

	_ = pool.Snapshot()

	after := pool.currentRuntimeSnapshot()
	if after.Generation != before.Generation || after.Pressure != before.Pressure {
		t.Fatalf("runtime changed after Snapshot: before=%+v after=%+v", before, after)
	}
}

func TestPoolSnapshotPressureReflectsCurrentRuntimePressure(t *testing.T) {
	pool := MustNew(PoolConfig{Policy: poolTestSingleShardPolicy()})
	defer closePoolForTest(t, pool)
	signal := PressureSignal{Level: PressureLevelHigh, Source: PressureSourceManual, Generation: Generation(7)}

	if err := pool.applyPressure(signal); err != nil {
		t.Fatalf("applyPressure() error = %v", err)
	}

	if snapshot := pool.Snapshot(); snapshot.Pressure != signal {
		t.Fatalf("snapshot pressure = %+v, want %+v", snapshot.Pressure, signal)
	}
}

func TestPoolSnapshotCopySafety(t *testing.T) {
	pool := MustNew(PoolConfig{Policy: poolTestSmallSingleShardPolicy()})
	defer closePoolForTest(t, pool)

	snapshot := pool.Snapshot()
	if len(snapshot.Classes) == 0 || len(snapshot.Classes[0].Shards) == 0 {
		t.Fatalf("test requires class and shard snapshots")
	}

	snapshot.Classes[0].Class = SizeClass{}
	snapshot.Classes[0].Shards[0].Index = 999
	snapshot.Policy.Classes.Sizes[0] = ClassSizeFromBytes(999)

	fresh := pool.Snapshot()
	if fresh.Classes[0].Class.IsZero() {
		t.Fatalf("mutating snapshot class changed future snapshot")
	}
	if fresh.Classes[0].Shards[0].Index == 999 {
		t.Fatalf("mutating snapshot shard changed future snapshot")
	}
	if fresh.Policy.Classes.Sizes[0] == ClassSizeFromBytes(999) {
		t.Fatalf("mutating snapshot policy changed future snapshot")
	}
}

func TestPoolPartitionSnapshotAfterPublishPolicy(t *testing.T) {
	partition := newPartitionPolicyUpdatePartition(t, "alpha", "beta")

	result, err := partition.PublishPolicy(partitionPolicyUpdatePolicy(2*KiB, false))
	requirePartitionNoError(t, err)

	snapshot := partition.Snapshot()
	if snapshot.PolicyGeneration != result.Generation || snapshot.Budget.MaxRetainedBytes != 2*KiB.Bytes() {
		t.Fatalf("partition snapshot = %+v, publication = %+v", snapshot, result)
	}
	if !result.BudgetPublication.Published {
		t.Fatalf("publication = %+v, want budget publication", result)
	}
}

func TestPoolPartitionSnapshotAfterTick(t *testing.T) {
	partition := testNewPoolPartition(t, "primary")
	var report PartitionControllerReport

	requirePartitionNoError(t, partition.TickInto(&report))

	snapshot := partition.Snapshot()
	if snapshot.ControllerStatus != report.Status {
		t.Fatalf("snapshot controller status = %+v, want %+v", snapshot.ControllerStatus, report.Status)
	}
}

func TestPoolPartitionSnapshotAfterAcquireRelease(t *testing.T) {
	partition := testNewPoolPartition(t, "primary")
	lease, err := partition.Acquire("primary", 300)
	requirePartitionNoError(t, err)
	requirePartitionNoError(t, partition.Release(lease, lease.Buffer()))

	snapshot := partition.Snapshot()
	if snapshot.Metrics.LeaseAcquisitions != 1 || snapshot.Metrics.LeaseReleases != 1 {
		t.Fatalf("snapshot metrics = %+v, want one acquire/release", snapshot.Metrics)
	}
	if snapshot.Leases.ActiveCount() != 0 {
		t.Fatalf("active leases = %d, want zero", snapshot.Leases.ActiveCount())
	}
}

func TestPoolPartitionSnapshotAfterPressure(t *testing.T) {
	partition := newPartitionPolicyUpdatePartition(t, "alpha")

	publication, err := partition.PublishPressure(PressureLevelHigh)
	requirePartitionNoError(t, err)
	if !publication.FullyApplied() {
		t.Fatalf("PublishPressure() = %+v, want fully applied", publication)
	}

	snapshot := partition.Snapshot()
	if snapshot.PressureSignal.Level != PressureLevelHigh || snapshot.Pressure.Level != PressureLevelHigh {
		t.Fatalf("snapshot pressure = signal %+v effective %+v, want high", snapshot.PressureSignal, snapshot.Pressure)
	}
}

func TestPoolPartitionSnapshotAfterClose(t *testing.T) {
	partition := newPartitionPolicyUpdatePartition(t, "alpha")
	requirePartitionNoError(t, partition.Close())

	snapshot := partition.Snapshot()
	if snapshot.Lifecycle != LifecycleClosed || snapshot.Scheduler.Running {
		t.Fatalf("snapshot after close = %+v, want closed with scheduler stopped", snapshot)
	}
}

func TestPoolPartitionSnapshotSchedulerAfterEnableDisableRetime(t *testing.T) {
	factory := newRecordingControllerSchedulerTickerFactory()
	partition, err := newPoolPartitionWithControllerSchedulerTickerFactory(partitionPolicyUpdateConfig("alpha"), factory.factory)
	requirePartitionNoError(t, err)
	t.Cleanup(func() { requirePartitionNoError(t, partition.Close()) })

	enable := partition.Policy()
	enable.Controller = PartitionControllerPolicy{Enabled: true, TickInterval: time.Second}
	enableResult, err := partition.PublishPolicy(enable)
	requirePartitionNoError(t, err)
	assertPartitionSchedulerSnapshot(t, partition.Snapshot(), true, true, time.Second)
	if !enableResult.SchedulerApplied {
		t.Fatalf("enable result = %+v, want SchedulerApplied", enableResult)
	}

	retime := partition.Policy()
	retime.Controller.TickInterval = 2 * time.Second
	retimeResult, err := partition.PublishPolicy(retime)
	requirePartitionNoError(t, err)
	assertPartitionSchedulerSnapshot(t, partition.Snapshot(), true, true, 2*time.Second)
	if !retimeResult.SchedulerApplied {
		t.Fatalf("retime result = %+v, want SchedulerApplied", retimeResult)
	}

	disable := partition.Policy()
	disable.Controller = PartitionControllerPolicy{}
	disableResult, err := partition.PublishPolicy(disable)
	requirePartitionNoError(t, err)
	assertPartitionSchedulerSnapshot(t, partition.Snapshot(), false, false, 0)
	if !disableResult.SchedulerApplied {
		t.Fatalf("disable result = %+v, want SchedulerApplied", disableResult)
	}
}

func TestPoolPartitionSnapshotSchedulerAfterClose(t *testing.T) {
	factory := newRecordingControllerSchedulerTickerFactory()
	config := partitionPolicyUpdateConfig("alpha")
	config.Policy.Controller = PartitionControllerPolicy{Enabled: true, TickInterval: time.Second}
	partition, err := newPoolPartitionWithControllerSchedulerTickerFactory(config, factory.factory)
	requirePartitionNoError(t, err)

	requirePartitionNoError(t, partition.Close())

	snapshot := partition.Snapshot()
	if !snapshot.Scheduler.EnabledByPolicy || snapshot.Scheduler.Running {
		t.Fatalf("scheduler snapshot after close = %+v, want policy-enabled stopped runtime", snapshot.Scheduler)
	}
}

func TestPoolPartitionSnapshotMatchesPublishPolicySchedulerEnable(t *testing.T) {
	factory := newRecordingControllerSchedulerTickerFactory()
	partition, err := newPoolPartitionWithControllerSchedulerTickerFactory(partitionPolicyUpdateConfig("alpha"), factory.factory)
	requirePartitionNoError(t, err)
	t.Cleanup(func() { requirePartitionNoError(t, partition.Close()) })

	policy := partition.Policy()
	policy.Controller = PartitionControllerPolicy{Enabled: true, TickInterval: time.Second}
	result, err := partition.PublishPolicy(policy)
	requirePartitionNoError(t, err)

	snapshot := partition.Snapshot()
	if !result.SchedulerApplied || !snapshot.Scheduler.EnabledByPolicy || !snapshot.Scheduler.Running || snapshot.Scheduler.Interval != time.Second {
		t.Fatalf("result = %+v snapshot scheduler = %+v, want enabled running one-second interval", result, snapshot.Scheduler)
	}
}

func TestPoolPartitionSnapshotMatchesPublishPolicySchedulerDisable(t *testing.T) {
	factory := newRecordingControllerSchedulerTickerFactory()
	config := partitionPolicyUpdateConfig("alpha")
	config.Policy.Controller = PartitionControllerPolicy{Enabled: true, TickInterval: time.Second}
	partition, err := newPoolPartitionWithControllerSchedulerTickerFactory(config, factory.factory)
	requirePartitionNoError(t, err)
	t.Cleanup(func() { requirePartitionNoError(t, partition.Close()) })

	policy := partition.Policy()
	policy.Controller = PartitionControllerPolicy{}
	result, err := partition.PublishPolicy(policy)
	requirePartitionNoError(t, err)

	snapshot := partition.Snapshot()
	if !result.SchedulerApplied || snapshot.Scheduler.EnabledByPolicy || snapshot.Scheduler.Running || snapshot.Scheduler.Interval != 0 {
		t.Fatalf("result = %+v snapshot scheduler = %+v, want disabled stopped scheduler", result, snapshot.Scheduler)
	}
}

func TestPoolPartitionSnapshotMatchesPublishPolicySchedulerRetime(t *testing.T) {
	factory := newRecordingControllerSchedulerTickerFactory()
	config := partitionPolicyUpdateConfig("alpha")
	config.Policy.Controller = PartitionControllerPolicy{Enabled: true, TickInterval: time.Second}
	partition, err := newPoolPartitionWithControllerSchedulerTickerFactory(config, factory.factory)
	requirePartitionNoError(t, err)
	t.Cleanup(func() { requirePartitionNoError(t, partition.Close()) })

	policy := partition.Policy()
	policy.Controller.TickInterval = 2 * time.Second
	result, err := partition.PublishPolicy(policy)
	requirePartitionNoError(t, err)

	snapshot := partition.Snapshot()
	if !result.SchedulerApplied || !snapshot.Scheduler.EnabledByPolicy || !snapshot.Scheduler.Running || snapshot.Scheduler.Interval != 2*time.Second {
		t.Fatalf("result = %+v snapshot scheduler = %+v, want retimed running scheduler", result, snapshot.Scheduler)
	}
}

func TestPoolPartitionSnapshotMatchesPublishPolicyPressurePreservation(t *testing.T) {
	partition := newPartitionPolicyUpdatePartition(t, "alpha")
	publication, err := partition.PublishPressure(PressureLevelHigh)
	requirePartitionNoError(t, err)
	if !publication.FullyApplied() {
		t.Fatalf("PublishPressure() = %+v, want fully applied", publication)
	}

	result, err := partition.PublishPolicy(partitionPolicyUpdatePolicy(KiB, false))
	requirePartitionNoError(t, err)
	snapshot := partition.Snapshot()
	if !result.PressurePreserved || snapshot.PressureSignal.Level != PressureLevelHigh {
		t.Fatalf("result = %+v snapshot pressure = %+v, want preserved high pressure", result, snapshot.PressureSignal)
	}
}

func TestPoolPartitionSnapshotMatchesPublishPolicyBudgetGeneration(t *testing.T) {
	partition := newPartitionPolicyUpdatePartition(t, "alpha")

	result, err := partition.PublishPolicy(partitionPolicyUpdatePolicy(KiB, false))
	requirePartitionNoError(t, err)

	if snapshot := partition.Snapshot(); snapshot.PolicyGeneration != result.Generation || snapshot.Budget.MaxRetainedBytes != KiB.Bytes() {
		t.Fatalf("snapshot = %+v result = %+v, want published budget generation", snapshot, result)
	}
}

func TestPoolPartitionSnapshotCopySafety(t *testing.T) {
	partition := testNewPoolPartition(t, "primary")
	snapshot := partition.Snapshot()
	if len(snapshot.Pools) == 0 {
		t.Fatalf("test requires Pool snapshots")
	}

	snapshot.Pools[0].Name = "mutated"
	snapshot.Pools[0].Pool.Classes[0].Class = SizeClass{}

	fresh := partition.Snapshot()
	if fresh.Pools[0].Name == "mutated" || fresh.Pools[0].Pool.Classes[0].Class.IsZero() {
		t.Fatalf("partition snapshot exposed mutable Pool storage: %+v", fresh.Pools[0])
	}
}

func TestPoolPartitionSnapshotDoesNotRetainFullControllerReport(t *testing.T) {
	partition := testNewPoolPartition(t, "primary")
	var report PartitionControllerReport
	requirePartitionNoError(t, partition.TickInto(&report))

	snapshot := partition.Snapshot()
	report.Status.FailureReason = "mutated"

	if after := partition.Snapshot(); after.ControllerStatus != snapshot.ControllerStatus {
		t.Fatalf("snapshot retained mutable report state: before=%+v after=%+v", snapshot.ControllerStatus, after.ControllerStatus)
	}
}

func TestPoolPartitionSnapshotDoesNotMutateControllerState(t *testing.T) {
	partition := testNewPoolPartition(t, "primary")
	before := partition.ControllerStatus()

	_ = partition.Snapshot()

	if after := partition.ControllerStatus(); after != before {
		t.Fatalf("ControllerStatus changed after Snapshot: before=%+v after=%+v", before, after)
	}
}

func TestPoolPartitionSnapshotConcurrentTickInto(t *testing.T) {
	partition := testNewPoolPartition(t, "primary")
	runPartitionSnapshotBesideWork(t, partition, func() error {
		var report PartitionControllerReport
		return partition.TickInto(&report)
	})
}

func TestPoolPartitionSnapshotConcurrentPublishPolicy(t *testing.T) {
	partition := newPartitionPolicyUpdatePartition(t, "alpha")
	var iteration int
	runPartitionSnapshotBesideWork(t, partition, func() error {
		iteration++
		_, err := partition.PublishPolicy(partitionPolicyUpdatePolicy(SizeFromBytes(uint64(iteration%2+1)*KiB.Bytes()), iteration%2 == 0))
		return err
	})
}

func TestPoolPartitionSnapshotConcurrentClose(t *testing.T) {
	partition := MustNewPoolPartition(partitionPolicyUpdateConfig("alpha"))
	runSnapshotBesideClose(t, func() { _ = partition.Snapshot() }, partition.Close)
	if snapshot := partition.Snapshot(); snapshot.Lifecycle != LifecycleClosed {
		t.Fatalf("snapshot lifecycle = %s, want closed", snapshot.Lifecycle)
	}
}

func TestPoolGroupSnapshotAfterPublishPolicy(t *testing.T) {
	group := newGroupPolicyUpdateGroup(t, "alpha", "beta")

	result, err := group.PublishPolicy(groupPolicyUpdatePolicy(2 * KiB))
	requireGroupNoError(t, err)

	snapshot := group.Snapshot()
	if snapshot.PolicyGeneration != result.Generation || PartitionBudgetSnapshot(snapshot.Budget).MaxRetainedBytes != 2*KiB.Bytes() {
		t.Fatalf("group snapshot = %+v, publication = %+v", snapshot, result)
	}
}

func TestPoolGroupSnapshotAfterTick(t *testing.T) {
	group := testNewPoolGroup(t, "alpha")
	var report PoolGroupCoordinatorReport

	requireGroupNoError(t, group.TickInto(&report))

	snapshot := group.Snapshot()
	if snapshot.CoordinatorStatus != report.Status {
		t.Fatalf("snapshot coordinator status = %+v, want %+v", snapshot.CoordinatorStatus, report.Status)
	}
}

func TestPoolGroupSnapshotAfterAcquireRelease(t *testing.T) {
	group := testNewPoolGroup(t, "alpha")
	lease, err := group.Acquire("alpha-pool", 300)
	requireGroupNoError(t, err)
	requireGroupNoError(t, group.Release(lease, lease.Buffer()))

	snapshot := group.Snapshot()
	if snapshot.Metrics.LeaseAcquisitions != 1 || snapshot.Metrics.LeaseReleases != 1 {
		t.Fatalf("snapshot metrics = %+v, want one acquire/release", snapshot.Metrics)
	}
	if len(snapshot.Partitions) != 1 || snapshot.Partitions[0].Partition.Leases.ActiveCount() != 0 {
		t.Fatalf("snapshot partitions = %+v, want inactive released lease", snapshot.Partitions)
	}
}

func TestPoolGroupSnapshotAfterPressure(t *testing.T) {
	group := newGroupPolicyUpdateGroup(t, "alpha")

	publication, err := group.PublishPressure(PressureLevelHigh)
	requireGroupNoError(t, err)
	if !publication.FullyApplied() {
		t.Fatalf("PublishPressure() = %+v, want fully applied", publication)
	}

	snapshot := group.Snapshot()
	if snapshot.PressureSignal.Level != PressureLevelHigh || PartitionPressureSnapshot(snapshot.Pressure).Level != PressureLevelHigh {
		t.Fatalf("snapshot pressure = signal %+v effective %+v, want high", snapshot.PressureSignal, snapshot.Pressure)
	}
}

func TestPoolGroupSnapshotAfterClose(t *testing.T) {
	group := newGroupPolicyUpdateGroup(t, "alpha")
	requireGroupNoError(t, group.Close())

	snapshot := group.Snapshot()
	if snapshot.Lifecycle != LifecycleClosed || snapshot.Scheduler.Running {
		t.Fatalf("snapshot after close = %+v, want closed with scheduler stopped", snapshot)
	}
}

func TestPoolGroupSnapshotSchedulerAfterEnableDisableRetime(t *testing.T) {
	factory := newRecordingControllerSchedulerTickerFactory()
	group, err := newPoolGroupWithCoordinatorSchedulerTickerFactory(groupPolicyUpdateConfig("alpha"), factory.factory)
	requireGroupNoError(t, err)
	t.Cleanup(func() { requireGroupNoError(t, group.Close()) })

	enable := group.Policy()
	enable.Coordinator = PoolGroupCoordinatorPolicy{Enabled: true, TickInterval: time.Second}
	enableResult, err := group.PublishPolicy(enable)
	requireGroupNoError(t, err)
	assertGroupSchedulerSnapshot(t, group.Snapshot(), true, true, time.Second)
	if !enableResult.SchedulerApplied {
		t.Fatalf("enable result = %+v, want SchedulerApplied", enableResult)
	}

	retime := group.Policy()
	retime.Coordinator.TickInterval = 2 * time.Second
	retimeResult, err := group.PublishPolicy(retime)
	requireGroupNoError(t, err)
	assertGroupSchedulerSnapshot(t, group.Snapshot(), true, true, 2*time.Second)
	if !retimeResult.SchedulerApplied {
		t.Fatalf("retime result = %+v, want SchedulerApplied", retimeResult)
	}

	disable := group.Policy()
	disable.Coordinator = PoolGroupCoordinatorPolicy{}
	disableResult, err := group.PublishPolicy(disable)
	requireGroupNoError(t, err)
	assertGroupSchedulerSnapshot(t, group.Snapshot(), false, false, 0)
	if !disableResult.SchedulerApplied {
		t.Fatalf("disable result = %+v, want SchedulerApplied", disableResult)
	}
}

func TestPoolGroupSnapshotSchedulerAfterClose(t *testing.T) {
	factory := newRecordingControllerSchedulerTickerFactory()
	config := groupPolicyUpdateConfig("alpha")
	config.Policy.Coordinator = PoolGroupCoordinatorPolicy{Enabled: true, TickInterval: time.Second}
	group, err := newPoolGroupWithCoordinatorSchedulerTickerFactory(config, factory.factory)
	requireGroupNoError(t, err)

	requireGroupNoError(t, group.Close())

	snapshot := group.Snapshot()
	if !snapshot.Scheduler.EnabledByPolicy || snapshot.Scheduler.Running {
		t.Fatalf("scheduler snapshot after close = %+v, want policy-enabled stopped runtime", snapshot.Scheduler)
	}
}

func TestPoolGroupSnapshotMatchesPublishPolicySchedulerEnable(t *testing.T) {
	factory := newRecordingControllerSchedulerTickerFactory()
	group, err := newPoolGroupWithCoordinatorSchedulerTickerFactory(groupPolicyUpdateConfig("alpha"), factory.factory)
	requireGroupNoError(t, err)
	t.Cleanup(func() { requireGroupNoError(t, group.Close()) })

	policy := group.Policy()
	policy.Coordinator = PoolGroupCoordinatorPolicy{Enabled: true, TickInterval: time.Second}
	result, err := group.PublishPolicy(policy)
	requireGroupNoError(t, err)

	snapshot := group.Snapshot()
	if !result.SchedulerApplied || !snapshot.Scheduler.EnabledByPolicy || !snapshot.Scheduler.Running || snapshot.Scheduler.Interval != time.Second {
		t.Fatalf("result = %+v snapshot scheduler = %+v, want enabled running one-second interval", result, snapshot.Scheduler)
	}
}

func TestPoolGroupSnapshotMatchesPublishPolicySchedulerDisable(t *testing.T) {
	factory := newRecordingControllerSchedulerTickerFactory()
	config := groupPolicyUpdateConfig("alpha")
	config.Policy.Coordinator = PoolGroupCoordinatorPolicy{Enabled: true, TickInterval: time.Second}
	group, err := newPoolGroupWithCoordinatorSchedulerTickerFactory(config, factory.factory)
	requireGroupNoError(t, err)
	t.Cleanup(func() { requireGroupNoError(t, group.Close()) })

	policy := group.Policy()
	policy.Coordinator = PoolGroupCoordinatorPolicy{}
	result, err := group.PublishPolicy(policy)
	requireGroupNoError(t, err)

	snapshot := group.Snapshot()
	if !result.SchedulerApplied || snapshot.Scheduler.EnabledByPolicy || snapshot.Scheduler.Running || snapshot.Scheduler.Interval != 0 {
		t.Fatalf("result = %+v snapshot scheduler = %+v, want disabled stopped scheduler", result, snapshot.Scheduler)
	}
}

func TestPoolGroupSnapshotMatchesPublishPolicySchedulerRetime(t *testing.T) {
	factory := newRecordingControllerSchedulerTickerFactory()
	config := groupPolicyUpdateConfig("alpha")
	config.Policy.Coordinator = PoolGroupCoordinatorPolicy{Enabled: true, TickInterval: time.Second}
	group, err := newPoolGroupWithCoordinatorSchedulerTickerFactory(config, factory.factory)
	requireGroupNoError(t, err)
	t.Cleanup(func() { requireGroupNoError(t, group.Close()) })

	policy := group.Policy()
	policy.Coordinator.TickInterval = 2 * time.Second
	result, err := group.PublishPolicy(policy)
	requireGroupNoError(t, err)

	snapshot := group.Snapshot()
	if !result.SchedulerApplied || !snapshot.Scheduler.EnabledByPolicy || !snapshot.Scheduler.Running || snapshot.Scheduler.Interval != 2*time.Second {
		t.Fatalf("result = %+v snapshot scheduler = %+v, want retimed running scheduler", result, snapshot.Scheduler)
	}
}

func TestPoolGroupSnapshotMatchesPublishPolicyPressurePreservation(t *testing.T) {
	group := newGroupPolicyUpdateGroup(t, "alpha")
	publication, err := group.PublishPressure(PressureLevelHigh)
	requireGroupNoError(t, err)
	if !publication.FullyApplied() {
		t.Fatalf("PublishPressure() = %+v, want fully applied", publication)
	}

	result, err := group.PublishPolicy(groupPolicyUpdatePolicy(KiB))
	requireGroupNoError(t, err)
	snapshot := group.Snapshot()
	if !result.PressurePreserved || snapshot.PressureSignal.Level != PressureLevelHigh {
		t.Fatalf("result = %+v snapshot pressure = %+v, want preserved high pressure", result, snapshot.PressureSignal)
	}
}

func TestPoolGroupSnapshotMatchesPublishPolicyBudgetGeneration(t *testing.T) {
	group := newGroupPolicyUpdateGroup(t, "alpha")

	result, err := group.PublishPolicy(groupPolicyUpdatePolicy(KiB))
	requireGroupNoError(t, err)

	if snapshot := group.Snapshot(); snapshot.PolicyGeneration != result.Generation || PartitionBudgetSnapshot(snapshot.Budget).MaxRetainedBytes != KiB.Bytes() {
		t.Fatalf("snapshot = %+v result = %+v, want published budget generation", snapshot, result)
	}
}

func TestPoolGroupSnapshotCopySafety(t *testing.T) {
	group := testNewPoolGroup(t, "alpha")
	snapshot := group.Snapshot()
	if len(snapshot.Partitions) == 0 {
		t.Fatalf("test requires partition snapshots")
	}

	snapshot.Partitions[0].Name = "mutated"
	snapshot.Partitions[0].Partition.Pools[0].Name = "mutated-pool"

	fresh := group.Snapshot()
	if fresh.Partitions[0].Name == "mutated" || fresh.Partitions[0].Partition.Pools[0].Name == "mutated-pool" {
		t.Fatalf("group snapshot exposed mutable partition storage: %+v", fresh.Partitions[0])
	}
}

func TestPoolGroupSnapshotDoesNotRetainFullCoordinatorReport(t *testing.T) {
	group := testNewPoolGroup(t, "alpha")
	var report PoolGroupCoordinatorReport
	requireGroupNoError(t, group.TickInto(&report))

	snapshot := group.Snapshot()
	report.Status.FailureReason = "mutated"

	if after := group.Snapshot(); after.CoordinatorStatus != snapshot.CoordinatorStatus {
		t.Fatalf("snapshot retained mutable report state: before=%+v after=%+v", snapshot.CoordinatorStatus, after.CoordinatorStatus)
	}
}

func TestPoolGroupSnapshotDoesNotMutateCoordinatorState(t *testing.T) {
	group := testNewPoolGroup(t, "alpha")
	before := group.ControllerStatus()

	_ = group.Snapshot()

	if after := group.ControllerStatus(); after != before {
		t.Fatalf("ControllerStatus changed after Snapshot: before=%+v after=%+v", before, after)
	}
}

func TestPoolGroupSnapshotConcurrentTickInto(t *testing.T) {
	group := testNewPoolGroup(t, "alpha")
	runGroupSnapshotBesideWork(t, group, func() error {
		var report PoolGroupCoordinatorReport
		return group.TickInto(&report)
	})
}

func TestPoolGroupSnapshotConcurrentPublishPolicy(t *testing.T) {
	group := newGroupPolicyUpdateGroup(t, "alpha")
	var iteration int
	runGroupSnapshotBesideWork(t, group, func() error {
		iteration++
		_, err := group.PublishPolicy(groupPolicyUpdatePolicy(SizeFromBytes(uint64(iteration%2+1) * KiB.Bytes())))
		return err
	})
}

func TestPoolGroupSnapshotConcurrentClose(t *testing.T) {
	group := MustNewPoolGroup(groupPolicyUpdateConfig("alpha"))
	runSnapshotBesideClose(t, func() { _ = group.Snapshot() }, group.Close)
	if snapshot := group.Snapshot(); snapshot.Lifecycle != LifecycleClosed {
		t.Fatalf("snapshot lifecycle = %s, want closed", snapshot.Lifecycle)
	}
}

func TestPoolSnapshotConcurrentGetPut(t *testing.T) {
	pool := MustNew(PoolConfig{Policy: poolTestSingleShardPolicy()})
	defer closePoolForTest(t, pool)

	runPoolSnapshotBesideWork(t, pool, func() error {
		buffer, err := pool.Get(300)
		if err != nil {
			return err
		}
		return pool.Put(buffer)
	})
}

func TestPoolSnapshotConcurrentClose(t *testing.T) {
	pool := MustNew(PoolConfig{Policy: poolTestSingleShardPolicy()})
	runSnapshotBesideClose(t, func() { _ = pool.Snapshot() }, pool.Close)
	if snapshot := pool.Snapshot(); snapshot.Lifecycle != LifecycleClosed {
		t.Fatalf("snapshot lifecycle = %s, want closed", snapshot.Lifecycle)
	}
}

func TestPoolSnapshotClassSliceCopySafety(t *testing.T) {
	pool := MustNew(PoolConfig{Policy: poolTestSmallSingleShardPolicy()})
	defer closePoolForTest(t, pool)

	snapshot := pool.Snapshot()
	if len(snapshot.Classes) == 0 {
		t.Fatalf("test requires class snapshots")
	}
	snapshot.Classes[0].RetainedBytes = 999

	if fresh := pool.Snapshot(); fresh.Classes[0].RetainedBytes == 999 {
		t.Fatalf("mutating class slice changed future snapshot")
	}
}

func TestPoolPartitionSnapshotPoolSliceCopySafety(t *testing.T) {
	partition := testNewPoolPartition(t, "primary")

	snapshot := partition.Snapshot()
	if len(snapshot.Pools) == 0 {
		t.Fatalf("test requires Pool snapshots")
	}
	snapshot.Pools[0].RetainedBytes = 999

	if fresh := partition.Snapshot(); fresh.Pools[0].RetainedBytes == 999 {
		t.Fatalf("mutating Pool slice changed future snapshot")
	}
}

func TestPoolGroupSnapshotPartitionSliceCopySafety(t *testing.T) {
	group := testNewPoolGroup(t, "alpha")

	snapshot := group.Snapshot()
	if len(snapshot.Partitions) == 0 {
		t.Fatalf("test requires partition snapshots")
	}
	snapshot.Partitions[0].PoolCount = 999

	if fresh := group.Snapshot(); fresh.Partitions[0].PoolCount == 999 {
		t.Fatalf("mutating partition slice changed future snapshot")
	}
}

func assertPartitionSchedulerSnapshot(t *testing.T, snapshot PoolPartitionSnapshot, enabled bool, running bool, interval time.Duration) {
	t.Helper()
	if snapshot.Scheduler.EnabledByPolicy != enabled || snapshot.Scheduler.Running != running || snapshot.Scheduler.Interval != interval {
		t.Fatalf("partition scheduler snapshot = %+v, want enabled=%v running=%v interval=%s",
			snapshot.Scheduler, enabled, running, interval)
	}
}

func assertGroupSchedulerSnapshot(t *testing.T, snapshot PoolGroupSnapshot, enabled bool, running bool, interval time.Duration) {
	t.Helper()
	if snapshot.Scheduler.EnabledByPolicy != enabled || snapshot.Scheduler.Running != running || snapshot.Scheduler.Interval != interval {
		t.Fatalf("group scheduler snapshot = %+v, want enabled=%v running=%v interval=%s",
			snapshot.Scheduler, enabled, running, interval)
	}
}

func runPoolSnapshotBesideWork(t *testing.T, pool *Pool, work func() error) {
	t.Helper()

	runSnapshotBesideWork(t, func() {
		snapshot := pool.Snapshot()
		if snapshot.PolicyGeneration.IsZero() {
			t.Errorf("Pool snapshot policy generation is zero")
		}
	}, work)
}

func runPartitionSnapshotBesideWork(t *testing.T, partition *PoolPartition, work func() error) {
	t.Helper()

	runSnapshotBesideWork(t, func() {
		snapshot := partition.Snapshot()
		if snapshot.PolicyGeneration.IsZero() {
			t.Errorf("partition snapshot policy generation is zero")
		}
	}, work)
}

func runGroupSnapshotBesideWork(t *testing.T, group *PoolGroup, work func() error) {
	t.Helper()

	runSnapshotBesideWork(t, func() {
		snapshot := group.Snapshot()
		if snapshot.PolicyGeneration.IsZero() {
			t.Errorf("group snapshot policy generation is zero")
		}
	}, work)
}

func runSnapshotBesideWork(t *testing.T, snapshot func(), work func() error) {
	t.Helper()

	const iterations = 64
	start := make(chan struct{})
	errs := make(chan error, iterations)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		for iteration := 0; iteration < iterations; iteration++ {
			snapshot()
		}
	}()
	go func() {
		defer wg.Done()
		<-start
		for iteration := 0; iteration < iterations; iteration++ {
			if err := work(); err != nil && !errors.Is(err, ErrClosed) {
				errs <- err
				return
			}
		}
	}()
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent snapshot work error = %v", err)
	}
}

func runSnapshotBesideClose(t *testing.T, snapshot func(), closeOwner func() error) {
	t.Helper()

	start := make(chan struct{})
	errs := make(chan error, 1)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		for iteration := 0; iteration < 64; iteration++ {
			snapshot()
		}
	}()
	go func() {
		defer wg.Done()
		<-start
		if err := closeOwner(); err != nil && !errors.Is(err, ErrClosed) {
			errs <- err
		}
	}()
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("close error = %v", err)
	}
}
