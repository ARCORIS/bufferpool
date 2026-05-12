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

// partition_controller_report.go owns report models and report assembly helpers
// for explicit PoolPartition controller cycles. The finish helpers publish the
// retained status for a completed branch and copy diagnostics into caller-owned
// reports, but the file must not own controller state mutation. EWMA/sample
// commits, budget publication, physical trim, and runtime policy mutation stay
// in their dedicated controller orchestration helpers.

// PartitionControllerReport describes one explicit controller tick.
type PartitionControllerReport struct {
	// Status is the lightweight retained controller-cycle status published for
	// this TickInto attempt. Full diagnostic data remains in the report
	// fields below; ControllerStatus keeps only generation and outcome counters.
	Status PoolPartitionControllerStatus

	// Generation is the partition event generation for this tick attempt. It
	// means the partition was sampled and a diagnostic report was produced; it
	// does not by itself mean Pool/class budgets were published.
	Generation Generation

	// PolicyGeneration is the partition runtime-policy generation used by the tick.
	PolicyGeneration Generation

	// Lifecycle is the observed partition lifecycle state.
	Lifecycle LifecycleState

	// Sample is the detailed aggregate sample captured by the tick.
	Sample PoolPartitionSample

	// SamplingFullScan reports whether controller sampling inspected every Pool.
	SamplingFullScan bool

	// SamplingReason is a stable diagnostic reason for the selected sample set.
	SamplingReason string

	// ActivePoolCount is the active marker count observed at sampling decision time.
	ActivePoolCount int

	// DirtyPoolCount is the dirty marker count observed at sampling decision time.
	DirtyPoolCount int

	// Metrics is the lifetime-derived metrics projection from Sample.
	Metrics PoolPartitionMetrics

	// Window contains counter movement from the previous controller sample to
	// Sample.
	Window PoolPartitionWindow

	// Rates contains ratio and throughput projections derived from Window.
	Rates PoolPartitionWindowRates

	// EWMA contains the updated partition-level smoothed signals.
	EWMA PoolPartitionEWMAState

	// Scores contains partition-level score projections derived from window and
	// smoothed signals.
	Scores PoolPartitionScores

	// PoolScores are compact diagnostics for the typed Pool scores consumed by
	// budget allocation. The controller allocators use only Score.Value; the
	// components explain the value and do not cause additional decisions.
	PoolScores []PoolBudgetScoreReport

	// ClassScores are compact diagnostics for the typed class scores consumed by
	// class budget allocation. They are copied report values, not internal maps.
	ClassScores []PoolClassScoreReport

	// Budget is the partition budget projection from Sample.
	Budget PartitionBudgetSnapshot

	// Pressure is the pressure interpretation from Sample.
	Pressure PartitionPressureSnapshot

	// TrimPlan is the non-mutating trim decision for this tick.
	TrimPlan PartitionTrimPlan

	// TrimResult reports bounded physical trim executed during this applied tick.
	// It remains zero when budget publication is not published and controller
	// state is not committed.
	TrimResult PartitionTrimResult

	// PoolBudgetTargets are the Pool/class budget targets considered by this
	// tick. BudgetPublication.Published says whether they were applied.
	PoolBudgetTargets []PoolBudgetTarget

	// BudgetPublication reports partition-to-Pool and Pool-to-class feasibility
	// and publication status for this applied controller tick.
	BudgetPublication PoolPartitionBudgetPublicationReport
}

// finishClosedPartitionControllerCycle reports lifecycle rejection.
//
// The closed path publishes retained status even when dst is nil, matching the
// controller-status contract for lifecycle-observed TickInto calls. No
// evaluation, publication, trim, or controller state commit is possible after
// lifecycle admission fails.
func (p *PoolPartition) finishClosedPartitionControllerCycle(dst *PartitionControllerReport) {
	status := p.controller.status.publish(ControllerCycleStatusClosed, NoGeneration, NoGeneration, controllerCycleReasonClosed)
	if dst != nil {
		*dst = PartitionControllerReport{Status: status, Lifecycle: p.lifecycle.Load()}
	}
}

// finishAlreadyRunningPartitionControllerCycle reports explicit overlap
// rejection.
//
// The cycle gate rejects a second foreground controller cycle before it can
// block on controller.mu. This path must not advance generations, publish
// budgets, execute trim, or update the controller's computation counters.
func (p *PoolPartition) finishAlreadyRunningPartitionControllerCycle(dst *PartitionControllerReport) {
	status := p.controller.status.publish(
		ControllerCycleStatusAlreadyRunning,
		NoGeneration,
		NoGeneration,
		controllerCycleReasonAlreadyRunning,
	)
	*dst = PartitionControllerReport{Status: status, Lifecycle: p.lifecycle.Load()}
}

// finishFailedPartitionControllerCycle reports a budget-publication failure.
//
// The failed branch is diagnostic-only. It preserves the evaluation and budget
// diagnostics produced before publication failed, but it does not commit
// controller state or execute trim.
func (p *PoolPartition) finishFailedPartitionControllerCycle(
	dst *PartitionControllerReport,
	cycle *partitionControllerCycleEvaluation,
	err error,
) {
	statusReason := controllerCycleBudgetPublicationFailureReasonForError(err, controllerCycleReasonFailed)
	cycle.budgetPublication.FailureReason = statusReason

	status := p.controller.status.publish(ControllerCycleStatusFailed, cycle.generation, NoGeneration, statusReason)
	*dst = cycle.report(status, p.lifecycle.Load(), PartitionTrimResult{})
}

// finishUnpublishedPartitionControllerCycle reports non-error non-publication.
//
// The unpublished branch keeps the full diagnostics from evaluation and budget
// planning. It intentionally does not commit EWMA, previous sample, dirty
// indexes, trim, or controller generation.
func (p *PoolPartition) finishUnpublishedPartitionControllerCycle(
	dst *PartitionControllerReport,
	cycle *partitionControllerCycleEvaluation,
) {
	statusReason := controllerCycleUnpublishedFailureReason(cycle.budgetPublication.FailureReason)
	status := p.controller.status.publish(ControllerCycleStatusUnpublished, cycle.generation, NoGeneration, statusReason)
	*dst = cycle.report(status, p.lifecycle.Load(), PartitionTrimResult{})
}

// finishFailedPartitionControllerCommit reports a normally fallible commit
// guard failure.
//
// Applied commit performs active-registry observation before physical trim, so
// this failure report cannot hide already-executed trim side effects. It keeps
// the same minimal diagnostic surface as the existing implementation and does
// not commit controller sample or EWMA state.
func (p *PoolPartition) finishFailedPartitionControllerCommit(
	dst *PartitionControllerReport,
	cycle *partitionControllerCycleEvaluation,
	err error,
) {
	status := p.controller.status.publish(
		ControllerCycleStatusFailed,
		cycle.generation,
		NoGeneration,
		controllerCycleFailureReasonForError(err, controllerCycleReasonFailed),
	)
	*dst = PartitionControllerReport{Status: status, Generation: cycle.generation, Lifecycle: p.lifecycle.Load()}
}

// finishAppliedPartitionControllerCycle reports a fully applied controller tick.
//
// Applied report assembly runs after commitAppliedPartitionControllerCycle has
// completed all physical trim and controller state mutation. This helper only
// publishes the retained Applied status and copies report diagnostics.
func (p *PoolPartition) finishAppliedPartitionControllerCycle(
	dst *PartitionControllerReport,
	cycle *partitionControllerCycleEvaluation,
	trimResult PartitionTrimResult,
) {
	status := p.controller.status.publish(ControllerCycleStatusApplied, cycle.generation, cycle.generation, "")
	*dst = cycle.report(status, p.lifecycle.Load(), trimResult)
}

// report builds the full partition controller report for branches that preserve
// evaluation diagnostics. It copies score diagnostics out of publication
// reports so callers receive stable report slices without retaining controller
// internals.
func (c *partitionControllerCycleEvaluation) report(
	status PoolPartitionControllerStatus,
	lifecycle LifecycleState,
	trimResult PartitionTrimResult,
) PartitionControllerReport {
	return PartitionControllerReport{
		Status:           status,
		Generation:       c.generation,
		PolicyGeneration: c.sample.PolicyGeneration,
		Lifecycle:        lifecycle,

		Sample:           c.sample,
		SamplingFullScan: c.sampling.FullScan,
		SamplingReason:   c.sampling.Reason,
		ActivePoolCount:  c.sampling.ActivePoolCount,
		DirtyPoolCount:   c.sampling.DirtyPoolCount,
		Metrics:          c.metrics,
		Window:           c.window,
		Rates:            c.rates,

		EWMA:        c.ewma,
		Scores:      c.scores,
		PoolScores:  copyPoolBudgetScoreReports(c.budgetPublication.PoolScores),
		ClassScores: partitionControllerClassScoreReports(c.budgetPublication),

		Budget:     c.budget,
		Pressure:   c.pressure,
		TrimPlan:   c.trimPlan,
		TrimResult: trimResult,

		PoolBudgetTargets: c.poolBudgetTargets,
		BudgetPublication: c.budgetPublication,
	}
}

func partitionControllerClassScoreReports(report PoolPartitionBudgetPublicationReport) []PoolClassScoreReport {
	var total int
	for _, classReport := range report.ClassReports {
		total += len(classReport.ClassScores)
	}

	if total == 0 {
		return nil
	}

	scores := make([]PoolClassScoreReport, 0, total)
	for _, classReport := range report.ClassReports {
		scores = append(scores, copyPoolClassScoreReports(classReport.ClassScores)...)
	}

	return scores
}

func markControllerClassReportsPublished(report *PoolPartitionBudgetPublicationReport, applied PoolPartitionBudgetPublicationReport) {
	for index := range report.ClassReports {
		for _, appliedClassReport := range applied.ClassReports {
			if report.ClassReports[index].PoolName != appliedClassReport.PoolName {
				continue
			}

			report.ClassReports[index].Published = appliedClassReport.Published
			if report.ClassReports[index].FailureReason == "" {
				report.ClassReports[index].FailureReason = appliedClassReport.FailureReason
			}

			break
		}
	}
}
