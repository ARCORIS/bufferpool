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

// group_coordinator_report.go owns report models and report assembly helpers
// for explicit PoolGroup coordinator cycles. The finish helpers publish retained
// cycle status and copy the current cycle diagnostics into caller-owned reports,
// but the file must not own coordinator state mutation. Coordinator commits,
// child partition publication, trim, and runtime policy mutation stay in their
// dedicated orchestration helpers.

// PoolGroupCoordinatorReport describes one explicit foreground group coordinator
// cycle.
//
// The report records the observation, window projection, partition scores, and
// retained-budget targets published by one manual TickInto call. It still does
// not execute trim, scan shards directly, compute class EWMA, propagate
// pressure, or start a controller loop.
type PoolGroupCoordinatorReport struct {
	// Status is the lightweight retained coordinator-cycle status published for
	// this manual TickInto attempt. Full samples, scores, and budget diagnostics
	// remain in the report fields below and are not retained by ControllerStatus.
	Status PoolGroupControllerStatus

	// Generation is the group event generation for this tick attempt. It means
	// group state was sampled and a report was produced; it does not by itself
	// mean budget targets were published.
	Generation Generation

	// CoordinatorGeneration is the group coordinator generation committed after
	// observation state is saved. It may advance for an unpublished budget tick
	// because the observation window was still accepted.
	CoordinatorGeneration Generation

	// PolicyGeneration is the group runtime-policy generation used by the tick.
	PolicyGeneration Generation

	// PublishedGeneration is the budget target generation accepted by every
	// partition. It is NoGeneration when allocation is infeasible or a child
	// partition skipped publication.
	PublishedGeneration Generation

	// Lifecycle is the observed group lifecycle state.
	Lifecycle LifecycleState

	// Sample is the detailed aggregate group sample captured by the tick.
	Sample PoolGroupSample

	// Metrics is the lifetime-derived metrics projection from Sample.
	Metrics PoolGroupMetrics

	// Window contains aggregate movement from the previous coordinator sample to
	// Sample.
	Window PoolGroupWindow

	// Rates contains aggregate ratio and throughput projections derived from Window.
	Rates PoolGroupWindowRates

	// Budget is the group budget projection from Sample.
	Budget PoolGroupBudgetSnapshot

	// Pressure is the group pressure interpretation from Sample.
	Pressure PoolGroupPressureSnapshot

	// Scores contains aggregate scalar score values for the group window.
	Scores PoolGroupScoreValues

	// PartitionScores contains one score projection per sampled partition.
	PartitionScores []PoolGroupPartitionScore

	// PartitionBudgetTargets are retained-budget targets considered by this
	// cycle. BudgetPublication.Published says whether every target was accepted.
	PartitionBudgetTargets []PartitionBudgetTarget

	// BudgetPublication reports allocation feasibility and publication status for
	// group-to-partition budget propagation.
	BudgetPublication PoolGroupBudgetPublicationReport

	// SkippedPartitions records partitions that did not accept budget publication.
	SkippedPartitions []PoolGroupSkippedPartition
}

// PoolGroupPartitionScore describes one partition score used for redistribution.
type PoolGroupPartitionScore struct {
	// PartitionName is the group-local partition name.
	PartitionName string

	// Scores contains scalar partition score values computed from the group window.
	Scores PoolPartitionScoreValues

	// Score is the positive allocation weight derived from Scores.
	Score float64
}

// PoolGroupSkippedPartition records a partition skipped during budget publication.
type PoolGroupSkippedPartition struct {
	// PartitionName is the group-local partition name.
	PartitionName string

	// Reason is a diagnostic skip reason.
	Reason string
}

// finishClosedGroupCoordinatorCycle records that lifecycle admission failed.
//
// Closed status is published even when dst is nil, matching the existing
// lifecycle-observed TickInto semantics. The report remains minimal because no
// coordinator evaluation or child publication is allowed after closure.
func (g *PoolGroup) finishClosedGroupCoordinatorCycle(dst *PoolGroupCoordinatorReport) {
	status := g.coordinator.status.publish(ControllerCycleStatusClosed, NoGeneration, NoGeneration, controllerCycleReasonClosed)
	if dst != nil {
		*dst = PoolGroupCoordinatorReport{Status: status, Lifecycle: g.lifecycle.Load()}
	}
}

// finishAlreadyRunningGroupCoordinatorCycle reports explicit overlap rejection.
//
// The cycle gate rejects a second foreground coordinator cycle before it can
// block on coordinator.mu. No generation advances, child publication, or sample
// commit happens on this path.
func (g *PoolGroup) finishAlreadyRunningGroupCoordinatorCycle(dst *PoolGroupCoordinatorReport) {
	status := g.coordinator.status.publish(
		ControllerCycleStatusAlreadyRunning,
		NoGeneration,
		NoGeneration,
		controllerCycleReasonAlreadyRunning,
	)
	*dst = PoolGroupCoordinatorReport{Status: status, Lifecycle: g.lifecycle.Load()}
}

// finishFailedGroupCoordinatorCycle reports a returned publication error.
//
// Returned publication errors are Failed cycles and intentionally keep the same
// minimal diagnostic surface as the pre-refactor implementation: the attempted
// generation and lifecycle are reported, but coordinator observation state is
// not committed and full evaluation diagnostics are not published as successful
// cycle data.
func (g *PoolGroup) finishFailedGroupCoordinatorCycle(
	dst *PoolGroupCoordinatorReport,
	cycle *groupCoordinatorCycleEvaluation,
	err error,
) {
	status := g.coordinator.status.publish(
		ControllerCycleStatusFailed,
		cycle.generation,
		NoGeneration,
		controllerCycleFailureReasonForError(err, controllerCycleReasonFailed),
	)
	*dst = PoolGroupCoordinatorReport{Status: status, Generation: cycle.generation, Lifecycle: g.lifecycle.Load()}
}

// groupCoordinatorCycleStatusDecision describes the retained status that should
// be published after a non-error coordinator cycle.
//
// The group coordinator commits observation state for skipped and unpublished
// cycles, so this status decision is intentionally separate from the commit
// decision. AppliedGeneration and PublishedGeneration remain NoGeneration unless
// every partition accepted the group-to-partition budget target batch.
type groupCoordinatorCycleStatusDecision struct {
	statusKind          ControllerCycleStatus
	appliedGeneration   Generation
	publishedGeneration Generation
	failureReason       string
}

// selectGroupCoordinatorStatus maps publication diagnostics to retained status.
//
// No-target cycles are Skipped because no group-level budget target work exists.
// Skipped-child or infeasible publication cycles are Unpublished. They still
// commit coordinator observation state later so the next group window advances
// exactly as it did before this refactor.
func selectGroupCoordinatorStatus(
	cycle *groupCoordinatorCycleEvaluation,
	budgetPublication PoolGroupBudgetPublicationReport,
) groupCoordinatorCycleStatusDecision {
	if len(cycle.partitionBudgetTargets) == 0 {
		return groupCoordinatorCycleStatusDecision{
			statusKind:          ControllerCycleStatusSkipped,
			appliedGeneration:   NoGeneration,
			publishedGeneration: NoGeneration,
			failureReason:       controllerCycleReasonNoWork,
		}
	}

	if !budgetPublication.Published {
		return groupCoordinatorCycleStatusDecision{
			statusKind:          ControllerCycleStatusUnpublished,
			appliedGeneration:   NoGeneration,
			publishedGeneration: NoGeneration,
			failureReason:       controllerCycleUnpublishedFailureReason(budgetPublication.FailureReason),
		}
	}

	return groupCoordinatorCycleStatusDecision{
		statusKind:          ControllerCycleStatusApplied,
		appliedGeneration:   cycle.generation,
		publishedGeneration: cycle.generation,
		failureReason:       "",
	}
}

// finishGroupCoordinatorCycle publishes status and builds the final report.
//
// This helper runs after evaluation/publication and after the coordinator commit
// for every non-error path. It does not mutate coordinator state itself; it only
// publishes the lightweight retained status and copies the cycle's diagnostic
// values into dst.
func (g *PoolGroup) finishGroupCoordinatorCycle(
	dst *PoolGroupCoordinatorReport,
	cycle *groupCoordinatorCycleEvaluation,
	budgetPublication PoolGroupBudgetPublicationReport,
	decision groupCoordinatorCycleStatusDecision,
	coordinatorGeneration Generation,
) {
	status := g.coordinator.status.publish(
		decision.statusKind,
		cycle.generation,
		decision.appliedGeneration,
		decision.failureReason,
	)
	*dst = cycle.report(status, g.lifecycle.Load(), budgetPublication, decision, coordinatorGeneration)
}

// report builds a full group coordinator report from one transient cycle.
//
// Full samples, scores, and partition target diagnostics stay in the returned
// report only. ControllerStatus retains just the lightweight status snapshot, so
// scheduler-driven ticks do not keep heavy reports alive after TickInto returns.
func (c *groupCoordinatorCycleEvaluation) report(
	status PoolGroupControllerStatus,
	lifecycle LifecycleState,
	budgetPublication PoolGroupBudgetPublicationReport,
	decision groupCoordinatorCycleStatusDecision,
	coordinatorGeneration Generation,
) PoolGroupCoordinatorReport {
	return PoolGroupCoordinatorReport{
		Status:                status,
		Generation:            c.generation,
		CoordinatorGeneration: coordinatorGeneration,
		PolicyGeneration:      c.sample.PolicyGeneration,
		PublishedGeneration:   decision.publishedGeneration,
		Lifecycle:             lifecycle,

		Sample:  c.sample,
		Metrics: c.metrics,
		Window:  c.window,
		Rates:   c.rates,

		Budget:   c.budget,
		Pressure: c.pressure,

		Scores:          c.scores,
		PartitionScores: c.partitionScores,

		PartitionBudgetTargets: c.partitionBudgetTargets,
		BudgetPublication:      budgetPublication,
		SkippedPartitions:      c.skippedPartitions,
	}
}
