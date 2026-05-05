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

import "errors"

// startControllerScheduler starts the opt-in partition-local controller
// scheduler from construction policy.
//
// Construction and PublishPolicy are both scheduler activation paths, but both
// use the same schedulerTick wrapper so scheduled cycles enter the exact
// TickInto path used by manual callers. A disabled controller policy is a no-op
// and keeps default partition behavior manual.
func (p *PoolPartition) startControllerScheduler(tickerFactory controllerSchedulerTickerFactory) error {
	policy := p.config.Policy.Normalize().Controller
	return p.startControllerSchedulerForPolicy(policy, tickerFactory)
}

// stopControllerScheduler stops the partition-local controller scheduler.
//
// Close calls this before taking the foreground close write lock. That ordering
// matters because a scheduled TickInto may already hold or be waiting for the
// foreground read side and controller.mu. Stop waits for the scheduler goroutine
// without holding any partition lock that TickInto might need, then Close can
// safely acquire foregroundMu and clean up child resources.
func (p *PoolPartition) stopControllerScheduler() {
	p.controllerScheduler.Stop()
}

func (p *PoolPartition) startControllerSchedulerForPolicy(
	policy PartitionControllerPolicy,
	tickerFactory controllerSchedulerTickerFactory,
) error {
	policy = PartitionPolicy{Controller: policy}.Normalize().Controller
	if !policy.Enabled {
		return nil
	}

	return p.controllerScheduler.Start(p.controllerSchedulerStartInput(policy, tickerFactory))
}

func (p *PoolPartition) prepareControllerSchedulerStart(
	policy PartitionControllerPolicy,
) (controllerSchedulerPreparedStart, error) {
	policy = PartitionPolicy{Controller: policy}.Normalize().Controller
	return prepareControllerSchedulerStart(p.controllerSchedulerStartInput(policy, p.controllerSchedulerTickerFactory))
}

func (p *PoolPartition) controllerSchedulerStartInput(
	policy PartitionControllerPolicy,
	tickerFactory controllerSchedulerTickerFactory,
) controllerSchedulerStartInput {
	return controllerSchedulerStartInput{
		Interval:      policy.TickInterval,
		Tick:          p.schedulerTick,
		IsClosedError: func(err error) bool { return errors.Is(err, ErrClosed) },
		TickerFactory: tickerFactory,
	}
}

// applyControllerSchedulerPolicyChange runs after policy publication releases
// foreground/controller locks. Disable and retime can wait for Stop here without
// deadlocking a scheduled TickInto that needs those owner locks.
func (p *PoolPartition) applyControllerSchedulerPolicyChange(
	change schedulerPolicyChange,
	prepared controllerSchedulerPreparedStart,
) error {
	switch change.Kind {
	case schedulerPolicyChangeNone:
		return nil
	case schedulerPolicyChangeEnable:
		return p.controllerScheduler.startPrepared(prepared)
	case schedulerPolicyChangeDisable:
		p.stopControllerScheduler()
		return nil
	case schedulerPolicyChangeRetime:
		return p.controllerScheduler.replacePrepared(prepared)
	default:
		return newError(ErrInvalidPolicy, policyUpdateFailureSchedulerChange)
	}
}

// schedulerTick performs one scheduled partition controller cycle.
//
// The report is intentionally stack-local and discarded immediately. TickInto is
// still responsible for publishing lightweight ControllerStatus, enforcing the
// no-overlap gate, applying budgets, running bounded trim, and returning any
// lifecycle error to the scheduler runtime. ControllerStatus remains the last
// controller-cycle outcome; lifecycle queries remain responsible for telling
// callers whether the partition itself is closed.
func (p *PoolPartition) schedulerTick() error {
	var report PartitionControllerReport
	return p.TickInto(&report)
}
