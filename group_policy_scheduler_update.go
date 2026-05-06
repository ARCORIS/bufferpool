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

// group_policy_scheduler_update.go owns group policy-publication diagnostics
// for owner-local scheduler reconfiguration. Runtime dispatch remains in
// group_scheduler.go, and the main publication flow remains in
// group_policy_update.go.

func (r *PoolGroupPolicyPublicationResult) setSchedulerPolicyChangeDiagnostics(change schedulerPolicyChange) {
	r.SchedulerChange = change.label()
	r.SchedulerPreviousEnabled = change.PreviousEnabled
	r.SchedulerPreviousInterval = change.PreviousInterval
	r.SchedulerNextEnabled = change.NextEnabled
	r.SchedulerNextInterval = change.NextInterval
}

func (r *PoolGroupPolicyPublicationResult) markSchedulerPolicyChangeApplied(change schedulerPolicyChange) {
	r.setSchedulerPolicyChangeDiagnostics(change)
	r.SchedulerFailureReason = ""
	r.SchedulerApplied = change.Kind != schedulerPolicyChangeNone
}

func (r *PoolGroupPolicyPublicationResult) markSchedulerPolicyChangeFailed(
	change schedulerPolicyChange,
	reason string,
) {
	r.setSchedulerPolicyChangeDiagnostics(change)
	r.SchedulerApplied = false
	r.SchedulerFailureReason = reason
	r.FailureReason = reason
}

// applyPublishedCoordinatorSchedulerPolicyChange runs after group policy
// publication releases runtimeMu.
//
// Scheduler start/retime is prepared before runtime publication. Normal apply
// should therefore be no-fail after serialized reconfiguration. If an internal
// mismatch still appears here, the report keeps RuntimePublished as observed and
// records scheduler failure diagnostics instead of hiding the partial state.
func (g *PoolGroup) applyPublishedCoordinatorSchedulerPolicyChange(
	result *PoolGroupPolicyPublicationResult,
	change schedulerPolicyChange,
	prepared controllerSchedulerPreparedStart,
) error {
	if err := g.applyCoordinatorSchedulerPolicyChange(change, prepared); err != nil {
		reason := policyUpdateFailureReasonForSchedulerChange(change)
		result.markSchedulerPolicyChangeFailed(change, reason)
		return err
	}

	result.markSchedulerPolicyChangeApplied(change)
	return nil
}
