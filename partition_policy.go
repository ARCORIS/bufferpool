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

const (
	// defaultPartitionControllerTickInterval is the first opt-in scheduler
	// cadence for PoolPartition. It is used only when Controller.Enabled is true
	// and the caller leaves TickInterval unset. Manual Tick and TickInto do not
	// depend on this value.
	defaultPartitionControllerTickInterval = time.Second

	// defaultPartitionControllerFullScanInterval bounds how many applied active
	// sampling cycles can run before a recovery full scan.
	defaultPartitionControllerFullScanInterval uint64 = 16
)

// PartitionControllerSamplingMode selects the Pool set sampled by partition
// controller ticks.
type PartitionControllerSamplingMode uint8

const (
	// PartitionControllerSamplingModeUnset selects the default active sampling
	// mode during policy normalization.
	PartitionControllerSamplingModeUnset PartitionControllerSamplingMode = iota

	// PartitionControllerSamplingModeActive samples active union dirty Pool
	// indexes on ordinary ticks, with periodic full scans for recovery.
	PartitionControllerSamplingModeActive

	// PartitionControllerSamplingModeFull samples every Pool on every tick.
	PartitionControllerSamplingModeFull
)

// PartitionPolicy defines partition-level control-plane behavior.
//
// Pool Policy describes local retained-storage behavior. PartitionPolicy
// describes how a partition samples owned Pools, interprets aggregate retained
// plus active memory, and plans control-plane work. PoolPartition is manual by
// default; automatic controller ticks run only when Controller.Enabled is
// explicitly true. Manual Tick and TickInto remain available regardless of
// scheduler policy.
type PartitionPolicy struct {
	// Controller configures the partition-local controller scheduler. Disabled
	// policy leaves scheduling off. Enabled policy starts an opt-in owner-local
	// scheduler at construction and still uses the same TickInto path as manual
	// callers.
	Controller PartitionControllerPolicy

	// Budget configures partition-local retained, active, and owned limits.
	Budget PartitionBudgetPolicy

	// Pressure maps aggregate owned bytes into pressure levels.
	Pressure PartitionPressurePolicy

	// Trim configures bounded partition-local retained-storage trim work.
	Trim PartitionTrimPolicy
}

// PartitionControllerPolicy configures opt-in automatic partition controller ticks.
//
// The scheduler is disabled by default. When enabled, PoolPartition starts an
// owner-local scheduler after construction or a later PublishPolicy update; each
// scheduled event calls TickInto and discards the full report after TickInto
// publishes its lightweight ControllerStatus. The scheduler never enters
// Pool.Get or Pool.Put and does not replace manual foreground Tick/TickInto
// calls. PublishPolicy may enable, disable, or retime this owner-local scheduler
// while keeping scheduling opt-in and disabled by default.
type PartitionControllerPolicy struct {
	// Enabled starts the opt-in partition-local controller scheduler.
	Enabled bool

	// TickInterval is the scheduler cadence. When Enabled is true and
	// TickInterval is zero, Normalize applies defaultPartitionControllerTickInterval.
	// When Enabled is false, TickInterval must stay zero so a disabled scheduler
	// cannot carry a misleading dormant cadence.
	TickInterval time.Duration

	// Sampling configures the Pool set sampled by manual and scheduled
	// controller ticks. It does not affect Pool.Get or Pool.Put.
	Sampling PartitionControllerSamplingPolicy
}

// PartitionControllerSamplingPolicy configures partition controller sampling.
type PartitionControllerSamplingPolicy struct {
	// Mode selects active/dirty sampling or full partition sampling.
	Mode PartitionControllerSamplingMode

	// FullScanInterval is the number of applied active-sampling cycles allowed
	// before a recovery full scan. Zero selects the default.
	FullScanInterval uint64
}

// PartitionBudgetPolicy defines partition-level memory limits. Zero means
// unbounded at partition scope.
type PartitionBudgetPolicy struct {
	// MaxRetainedBytes limits bytes retained by owned Pools.
	MaxRetainedBytes Size

	// MaxActiveBytes limits bytes currently checked out through leases.
	MaxActiveBytes Size

	// MaxOwnedBytes limits retained plus active bytes.
	MaxOwnedBytes Size
}

// DefaultPartitionPolicy returns the default explicit-control policy.
func DefaultPartitionPolicy() PartitionPolicy { return PartitionPolicy{} }

// Normalize returns p with supported partition defaults applied.
//
// Scheduler defaults are completed only for explicit opt-in scheduling. Disabled
// policy stays scheduler-free and does not receive a dormant interval.
func (p PartitionPolicy) Normalize() PartitionPolicy {
	p.Controller = p.Controller.Normalize()
	p.Trim = p.Trim.Normalize()
	return p
}

// Validate validates partition policy values.
func (p PartitionPolicy) Validate() error {
	p = p.Normalize()

	if err := p.Controller.validate(); err != nil {
		return err
	}

	if err := p.Budget.Validate(); err != nil {
		return err
	}

	if err := p.Pressure.Validate(); err != nil {
		return err
	}

	if err := p.Trim.Validate(); err != nil {
		return err
	}

	return nil
}

// validate checks scheduler-specific policy without touching budget, pressure,
// or trim validation. Construction and PublishPolicy may both use Enabled=true
// to start or keep the scheduler running.
func (p PartitionControllerPolicy) validate() error {
	if err := p.Sampling.validate(); err != nil {
		return err
	}

	if p.Enabled {
		if p.TickInterval <= 0 {
			return newError(ErrInvalidPolicy, "bufferpool.PartitionPolicy: controller tick interval must be positive")
		}
		return nil
	}

	if p.TickInterval != 0 {
		return newError(ErrInvalidPolicy, "bufferpool.PartitionPolicy: controller tick interval requires enabled controller scheduler")
	}

	return nil
}

// IsZero reports whether p contains no explicit partition policy values.
func (p PartitionPolicy) IsZero() bool {
	return !p.Controller.Enabled &&
		p.Controller.TickInterval == 0 &&
		p.Controller.Sampling.IsZero() &&
		p.Budget.IsZero() &&
		p.Pressure.IsZero() &&
		p.Trim.IsZero()
}

// Normalize returns p with controller defaults applied.
func (p PartitionControllerPolicy) Normalize() PartitionControllerPolicy {
	if p.Enabled && p.TickInterval == 0 {
		p.TickInterval = defaultPartitionControllerTickInterval
	}
	p.Sampling = p.Sampling.Normalize()
	return p
}

// IsZero reports whether p contains no explicit sampling values.
func (p PartitionControllerSamplingPolicy) IsZero() bool {
	return p.Mode == PartitionControllerSamplingModeUnset && p.FullScanInterval == 0
}

// Normalize returns p with sampling defaults applied.
func (p PartitionControllerSamplingPolicy) Normalize() PartitionControllerSamplingPolicy {
	if p.Mode == PartitionControllerSamplingModeUnset {
		p.Mode = PartitionControllerSamplingModeActive
	}
	if p.FullScanInterval == 0 {
		p.FullScanInterval = defaultPartitionControllerFullScanInterval
	}
	return p
}

func (p PartitionControllerSamplingPolicy) validate() error {
	p = p.Normalize()
	switch p.Mode {
	case PartitionControllerSamplingModeActive, PartitionControllerSamplingModeFull:
	default:
		return newError(ErrInvalidPolicy, "bufferpool.PartitionPolicy: unknown controller sampling mode")
	}
	if p.FullScanInterval == 0 {
		return newError(ErrInvalidPolicy, "bufferpool.PartitionPolicy: controller full scan interval must be positive")
	}
	return nil
}

// IsZero reports whether b contains no partition budget limits.
func (b PartitionBudgetPolicy) IsZero() bool {
	return b.MaxRetainedBytes.IsZero() && b.MaxActiveBytes.IsZero() && b.MaxOwnedBytes.IsZero()
}

// Validate validates budget limit relationships.
func (b PartitionBudgetPolicy) Validate() error {
	if !b.MaxOwnedBytes.IsZero() {
		if !b.MaxRetainedBytes.IsZero() && b.MaxRetainedBytes > b.MaxOwnedBytes {
			return newError(ErrInvalidPolicy, "bufferpool.PartitionBudgetPolicy: retained limit must not exceed owned limit")
		}
		if !b.MaxActiveBytes.IsZero() && b.MaxActiveBytes > b.MaxOwnedBytes {
			return newError(ErrInvalidPolicy, "bufferpool.PartitionBudgetPolicy: active limit must not exceed owned limit")
		}
	}
	return nil
}
