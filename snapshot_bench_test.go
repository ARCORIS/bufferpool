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
	"fmt"
	"testing"
	"time"
)

var (
	partitionBenchmarkSnapshotSink PoolPartitionSnapshot
	groupBenchmarkSnapshotSink     PoolGroupSnapshot
	poolBenchmarkSummarySink       PoolSummary
	partitionBenchmarkSummarySink  PoolPartitionSummary
	groupBenchmarkSummarySink      PoolGroupSummary
)

func BenchmarkPoolSummary(b *testing.B) {
	pool := poolBenchmarkNewPool(b, poolTestSingleShardPolicy())

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		poolBenchmarkSummarySink = pool.Summary()
	}
}

func BenchmarkPoolSummaryAfterActivity(b *testing.B) {
	pool := poolBenchmarkNewPool(b, poolTestSingleShardPolicy())
	poolBenchmarkSeedRetainedPublic(b, pool, int(KiB.Bytes()), 16)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		poolBenchmarkSummarySink = pool.Summary()
	}
}

func BenchmarkPoolSnapshotAfterActivity(b *testing.B) {
	pool := poolBenchmarkNewPool(b, poolTestSingleShardPolicy())
	poolBenchmarkSeedRetainedPublic(b, pool, int(KiB.Bytes()), 16)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		poolBenchmarkSnapshotSink = pool.Snapshot()
	}
}

func BenchmarkPoolPartitionSummary(b *testing.B) {
	partition := partitionBenchmarkNew(b, 4)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		partitionBenchmarkSummarySink = partition.Summary()
	}
}

func BenchmarkPoolPartitionSummaryActiveDirtyCounts(b *testing.B) {
	partition := partitionBenchmarkNew(b, 64)
	for index := 0; index < len(partition.registry.entries); index += 4 {
		_ = partition.activeRegistry.markDirtyIndex(index)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		partitionBenchmarkSummarySink = partition.Summary()
	}
}

func BenchmarkPoolPartitionSnapshot(b *testing.B) {
	partition := partitionBenchmarkNew(b, 4)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		partitionBenchmarkSnapshotSink = partition.Snapshot()
	}
}

func BenchmarkPoolPartitionSnapshotAfterActivity(b *testing.B) {
	partition := partitionBenchmarkNew(b, 4)
	leases := partitionBenchmarkAcquireActive(b, partition, 16)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		partitionBenchmarkSnapshotSink = partition.Snapshot()
	}
	b.StopTimer()

	partitionBenchmarkReleaseAll(b, partition, leases)
}

func BenchmarkPoolPartitionSummaryAfterActivity(b *testing.B) {
	partition := partitionBenchmarkNew(b, 4)
	leases := partitionBenchmarkAcquireActive(b, partition, 16)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		partitionBenchmarkSummarySink = partition.Summary()
	}
	b.StopTimer()

	partitionBenchmarkReleaseAll(b, partition, leases)
}

func BenchmarkPoolPartitionSnapshotSchedulerEnabled(b *testing.B) {
	factory := newRecordingControllerSchedulerTickerFactory()
	config := partitionPolicyUpdateConfig("alpha")
	config.Policy.Controller = PartitionControllerPolicy{Enabled: true, TickInterval: time.Second}
	partition, err := newPoolPartitionWithControllerSchedulerTickerFactory(config, factory.factory)
	if err != nil {
		b.Fatalf("newPoolPartitionWithControllerSchedulerTickerFactory() error = %v", err)
	}
	b.Cleanup(func() {
		if closeErr := partition.Close(); closeErr != nil {
			b.Fatalf("PoolPartition.Close() error = %v", closeErr)
		}
	})

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		partitionBenchmarkSnapshotSink = partition.Snapshot()
	}
}

func BenchmarkPoolPartitionSummarySchedulerEnabled(b *testing.B) {
	factory := newRecordingControllerSchedulerTickerFactory()
	config := partitionPolicyUpdateConfig("alpha")
	config.Policy.Controller = PartitionControllerPolicy{Enabled: true, TickInterval: time.Second}
	partition, err := newPoolPartitionWithControllerSchedulerTickerFactory(config, factory.factory)
	if err != nil {
		b.Fatalf("newPoolPartitionWithControllerSchedulerTickerFactory() error = %v", err)
	}
	b.Cleanup(func() {
		if closeErr := partition.Close(); closeErr != nil {
			b.Fatalf("PoolPartition.Close() error = %v", closeErr)
		}
	})

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		partitionBenchmarkSummarySink = partition.Summary()
	}
}

func BenchmarkPoolGroupSummary(b *testing.B) {
	group := benchmarkNewPoolGroup(b, 4)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		groupBenchmarkSummarySink = group.Summary()
	}
}

func BenchmarkPoolGroupSnapshot(b *testing.B) {
	group := benchmarkNewPoolGroup(b, 4)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		groupBenchmarkSnapshotSink = group.Snapshot()
	}
}

func BenchmarkPoolGroupSummaryAfterActivity(b *testing.B) {
	group := benchmarkNewPoolGroup(b, 4)
	seedPoolGroupActivity(b, group, 4)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		groupBenchmarkSummarySink = group.Summary()
	}
}

func BenchmarkPoolGroupSnapshotAfterActivity(b *testing.B) {
	group := benchmarkNewPoolGroup(b, 4)
	seedPoolGroupActivity(b, group, 4)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		groupBenchmarkSnapshotSink = group.Snapshot()
	}
}

func BenchmarkPoolGroupSummaryManyPartitions(b *testing.B) {
	for _, partitions := range []int{1, 4, 16} {
		partitions := partitions
		b.Run(fmt.Sprintf("partitions_%d", partitions), func(b *testing.B) {
			group := benchmarkNewPoolGroup(b, partitions)

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				groupBenchmarkSummarySink = group.Summary()
			}
		})
	}
}

func BenchmarkPoolGroupSnapshotManyPartitions(b *testing.B) {
	for _, partitions := range []int{1, 4, 16} {
		partitions := partitions
		b.Run(fmt.Sprintf("partitions_%d", partitions), func(b *testing.B) {
			group := benchmarkNewPoolGroup(b, partitions)

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				groupBenchmarkSnapshotSink = group.Snapshot()
			}
		})
	}
}

func BenchmarkPoolGroupSummarySchedulerEnabled(b *testing.B) {
	factory := newRecordingControllerSchedulerTickerFactory()
	config := groupPolicyUpdateConfig("alpha")
	config.Policy.Coordinator = PoolGroupCoordinatorPolicy{Enabled: true, TickInterval: time.Second}
	group, err := newPoolGroupWithCoordinatorSchedulerTickerFactory(config, factory.factory)
	if err != nil {
		b.Fatalf("newPoolGroupWithCoordinatorSchedulerTickerFactory() error = %v", err)
	}
	b.Cleanup(func() {
		if closeErr := group.Close(); closeErr != nil {
			b.Fatalf("PoolGroup.Close() error = %v", closeErr)
		}
	})

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		groupBenchmarkSummarySink = group.Summary()
	}
}

func BenchmarkPoolGroupSnapshotSchedulerEnabled(b *testing.B) {
	factory := newRecordingControllerSchedulerTickerFactory()
	config := groupPolicyUpdateConfig("alpha")
	config.Policy.Coordinator = PoolGroupCoordinatorPolicy{Enabled: true, TickInterval: time.Second}
	group, err := newPoolGroupWithCoordinatorSchedulerTickerFactory(config, factory.factory)
	if err != nil {
		b.Fatalf("newPoolGroupWithCoordinatorSchedulerTickerFactory() error = %v", err)
	}
	b.Cleanup(func() {
		if closeErr := group.Close(); closeErr != nil {
			b.Fatalf("PoolGroup.Close() error = %v", closeErr)
		}
	})

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		groupBenchmarkSnapshotSink = group.Snapshot()
	}
}
