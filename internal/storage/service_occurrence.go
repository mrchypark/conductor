package storage

import "context"

// HasServiceOccurrence is a scoped, read-only check for rejected submissions.
// Valid submissions still use Submit's atomic reservation and replay checks.
func (s *ServiceStore) HasServiceOccurrence(ctx context.Context, in ServiceSubmission) (bool, error) {
	rows, err := s.db.Query(ctx, `SELECT 1 FROM service_occurrences
 WHERE workspace_id=? AND organization_id=? AND submitter=? AND schedule_id=? AND scheduled_at_utc=?`,
		in.WorkspaceID, in.OrganizationID, in.Submitter, in.ScheduleID, serviceTime(in.ScheduledAt))
	return len(rows) != 0, err
}
