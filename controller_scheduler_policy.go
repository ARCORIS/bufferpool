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

// controller_scheduler_policy.go owns the small internal diff vocabulary used
// by PoolPartition and PoolGroup policy publication. It describes whether an
// already-validated scheduler policy needs owner-local runtime reconfiguration;
// it does not start or stop schedulers by itself.

type schedulerPolicyChangeKind uint8

const (
	schedulerPolicyChangeNone schedulerPolicyChangeKind = iota
	schedulerPolicyChangeEnable
	schedulerPolicyChangeDisable
	schedulerPolicyChangeRetime
)

const (
	schedulerPolicyChangeLabelNone    = "none"
	schedulerPolicyChangeLabelEnable  = "enable"
	schedulerPolicyChangeLabelDisable = "disable"
	schedulerPolicyChangeLabelRetime  = "retime"
)

type schedulerPolicyChange struct {
	Kind schedulerPolicyChangeKind

	PreviousEnabled  bool
	PreviousInterval time.Duration
	NextEnabled      bool
	NextInterval     time.Duration
}

func (c schedulerPolicyChange) label() string {
	switch c.Kind {
	case schedulerPolicyChangeEnable:
		return schedulerPolicyChangeLabelEnable
	case schedulerPolicyChangeDisable:
		return schedulerPolicyChangeLabelDisable
	case schedulerPolicyChangeRetime:
		return schedulerPolicyChangeLabelRetime
	default:
		return schedulerPolicyChangeLabelNone
	}
}

func classifyControllerSchedulerPolicyChange(
	previousEnabled bool,
	previousInterval time.Duration,
	nextEnabled bool,
	nextInterval time.Duration,
) schedulerPolicyChange {
	change := schedulerPolicyChange{
		PreviousEnabled:  previousEnabled,
		PreviousInterval: previousInterval,
		NextEnabled:      nextEnabled,
		NextInterval:     nextInterval,
	}

	switch {
	case !previousEnabled && nextEnabled:
		change.Kind = schedulerPolicyChangeEnable
	case previousEnabled && !nextEnabled:
		change.Kind = schedulerPolicyChangeDisable
	case previousEnabled && nextEnabled && previousInterval != nextInterval:
		change.Kind = schedulerPolicyChangeRetime
	default:
		change.Kind = schedulerPolicyChangeNone
	}

	return change
}

func classifyPartitionSchedulerPolicyChange(
	previous PartitionControllerPolicy,
	next PartitionControllerPolicy,
) schedulerPolicyChange {
	previous = PartitionPolicy{Controller: previous}.Normalize().Controller
	next = PartitionPolicy{Controller: next}.Normalize().Controller

	return classifyControllerSchedulerPolicyChange(
		previous.Enabled,
		previous.TickInterval,
		next.Enabled,
		next.TickInterval,
	)
}

func classifyGroupSchedulerPolicyChange(
	previous PoolGroupCoordinatorPolicy,
	next PoolGroupCoordinatorPolicy,
) schedulerPolicyChange {
	previous = PoolGroupPolicy{Coordinator: previous}.Normalize().Coordinator
	next = PoolGroupPolicy{Coordinator: next}.Normalize().Coordinator

	return classifyControllerSchedulerPolicyChange(
		previous.Enabled,
		previous.TickInterval,
		next.Enabled,
		next.TickInterval,
	)
}

func (c schedulerPolicyChange) needsPreparedStart() bool {
	return c.Kind == schedulerPolicyChangeEnable || c.Kind == schedulerPolicyChangeRetime
}
