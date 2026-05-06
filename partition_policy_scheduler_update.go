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

// partition_policy_scheduler_update.go owns partition policy-publication
// diagnostics for owner-local scheduler reconfiguration. Runtime dispatch
// remains in partition_scheduler.go, and the main publication flow remains in
// partition_policy_update.go.

func (r *PoolPartitionPolicyPublicationResult) setSchedulerPolicyChangeDiagnostics(change schedulerPolicyChange) {
	r.SchedulerChange = change.label()
	r.SchedulerPreviousEnabled = change.PreviousEnabled
	r.SchedulerPreviousInterval = change.PreviousInterval
	r.SchedulerNextEnabled = change.NextEnabled
	r.SchedulerNextInterval = change.NextInterval
}

func (r *PoolPartitionPolicyPublicationResult) markSchedulerPolicyChangeApplied(change schedulerPolicyChange) {
	r.setSchedulerPolicyChangeDiagnostics(change)
	r.SchedulerFailureReason = ""
	r.SchedulerApplied = change.Kind != schedulerPolicyChangeNone
}

func (r *PoolPartitionPolicyPublicationResult) markSchedulerPolicyChangeFailed(
	change schedulerPolicyChange,
	reason string,
) {
	r.setSchedulerPolicyChangeDiagnostics(change)
	r.SchedulerApplied = false
	r.SchedulerFailureReason = reason
	r.FailureReason = reason
}

// applyPublishedControllerSchedulerPolicyChange runs after partition policy
// publication releases locks that scheduled TickInto may need.
//
// Scheduler start/retime is prepared before runtime publication. Normal apply
// should therefore be no-fail after serialized reconfiguration. If an internal
// mismatch still appears here, the report keeps RuntimePublished as observed and
// records scheduler failure diagnostics instead of hiding the partial state.
func (p *PoolPartition) applyPublishedControllerSchedulerPolicyChange(
	result *PoolPartitionPolicyPublicationResult,
	change schedulerPolicyChange,
	prepared controllerSchedulerPreparedStart,
) error {
	if err := p.applyControllerSchedulerPolicyChange(change, prepared); err != nil {
		reason := policyUpdateFailureReasonForSchedulerChange(change)
		result.markSchedulerPolicyChangeFailed(change, reason)
		return err
	}

	result.markSchedulerPolicyChangeApplied(change)
	return nil
}
