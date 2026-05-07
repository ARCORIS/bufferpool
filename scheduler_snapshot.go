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

import "time"

// ControllerSchedulerSnapshot is a lightweight observation of an owner-local
// controller scheduler runtime.
//
// The snapshot exposes policy intent and current internal runtime activity
// without exposing a scheduler handle. It does not include ControllerStatus:
// controller status is retained cycle outcome state owned by TickInto.
type ControllerSchedulerSnapshot struct {
	// EnabledByPolicy reports whether the currently published owner policy asks
	// for scheduler dispatch.
	EnabledByPolicy bool

	// Running reports whether the internal scheduler goroutine is active.
	Running bool

	// Interval is the published policy interval when EnabledByPolicy is true.
	// Disabled schedulers report zero even if an older runtime was stopped.
	Interval time.Duration
}

func (p *PoolPartition) controllerSchedulerSnapshot(runtime *partitionRuntimeSnapshot) ControllerSchedulerSnapshot {
	if runtime == nil {
		return ControllerSchedulerSnapshot{}
	}

	policy := runtime.Policy.Controller
	snapshot := ControllerSchedulerSnapshot{
		EnabledByPolicy: policy.Enabled,
		Running:         p.controllerScheduler.isRunning(),
	}
	if policy.Enabled {
		snapshot.Interval = policy.TickInterval
	}
	return snapshot
}

func (g *PoolGroup) coordinatorSchedulerSnapshot(runtime *groupRuntimeSnapshot) ControllerSchedulerSnapshot {
	if runtime == nil {
		return ControllerSchedulerSnapshot{}
	}

	policy := runtime.Policy.Coordinator
	snapshot := ControllerSchedulerSnapshot{
		EnabledByPolicy: policy.Enabled,
		Running:         g.coordinatorScheduler.isRunning(),
	}
	if policy.Enabled {
		snapshot.Interval = policy.TickInterval
	}
	return snapshot
}
