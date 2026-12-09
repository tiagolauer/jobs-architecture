import { projectsMigration } from "./projects/infrastructure/projects-migration.js";
import { queuesMigration } from "./queues/infrastructure/queues-migration.js";
import { queueStatusMigration } from "./queues/infrastructure/queue-status-migration.js";
import { jobsMigration } from "./jobs/infrastructure/jobs-migration.js";
import { scheduledJobsDueIndexMigration } from "./scheduling/infrastructure/scheduled-jobs-due-index-migration.js";
import { pendingJobsActiveIndexMigration } from "./scheduling/infrastructure/pending-jobs-active-index-migration.js";
import { pendingJobsQueueClaimIndexMigration } from "./scheduling/infrastructure/pending-jobs-queue-claim-index-migration.js";
import { idempotencyMigration } from "./jobs/infrastructure/idempotency-migration.js";
import { executionsMigration } from "./executions/infrastructure/executions-migration.js";
import { executionStartedAtMigration } from "./executions/infrastructure/execution-started-at-migration.js";
import { executionCompletionMigration } from "./executions/infrastructure/execution-completion-migration.js";
import { executionFailureMigration } from "./executions/infrastructure/execution-failure-migration.js";
import { executionReliabilityMigration } from "./executions/infrastructure/execution-reliability-migration.js";
import { executionCancellationMigration } from "./executions/infrastructure/execution-cancellation-migration.js";
import { executionCancellationValidationMigration } from "./executions/infrastructure/execution-cancellation-validation-migration.js";
import { executionTimeoutMigration } from "./executions/infrastructure/execution-timeout-migration.js";
import { executionTimeoutValidationMigration } from "./executions/infrastructure/execution-timeout-validation-migration.js";
import { workersMigration } from "./workers/infrastructure/workers-migration.js";
import { eventsOutboxMigration } from "./shared/outbox/infrastructure/events-outbox-migration.js";
import { messagingInboxMigration } from "./shared/inbox/messaging-inbox-migration.js";
import { jobRetryLifecycleMigration } from "./jobs/infrastructure/job-retry-lifecycle-migration.js";
import { executionAttemptsMigration } from "./executions/infrastructure/execution-attempts-migration.js";
import { workerHeartbeatMigration } from "./workers/infrastructure/worker-heartbeat-migration.js";
import { jobEventsMigration } from "./jobs/infrastructure/job-events-migration.js";
import { jobEventTerminalConflictMigration } from "./jobs/infrastructure/job-event-terminal-conflict-migration.js";
import { jobEventTerminalConflictValidationMigration } from "./jobs/infrastructure/job-event-terminal-conflict-validation-migration.js";
import { jobCancellationMigration } from "./jobs/infrastructure/job-cancellation-migration.js";
import { jobCancellationValidationMigration } from "./jobs/infrastructure/job-cancellation-validation-migration.js";
import { jobEventsRetentionIndexMigration } from "./jobs/infrastructure/job-events-retention-index-migration.js";
import { jobsListingIndexesMigration } from "./jobs/infrastructure/jobs-listing-indexes-migration.js";
import { inboxRetentionIndexMigration } from "./shared/inbox/inbox-retention.js";
import { outboxRetentionIndexesMigration } from "./shared/outbox/infrastructure/outbox-retention-indexes-migration.js";
import { projectApiKeysMigration } from "./projects/infrastructure/project-api-keys-migration.js";
import { executionDispatchRequestedAtMigration } from "./executions/infrastructure/execution-dispatch-requested-at-migration.js";
import {
  jobEventExecutionRedeliveredMigration,
  jobEventExecutionRedeliveredValidationMigration,
} from "./jobs/infrastructure/job-event-execution-redelivered-migration.js";
import {
  jobEventStartRejectedMigration,
  jobEventStartRejectedValidationMigration,
} from "./jobs/infrastructure/job-event-start-rejected-migration.js";
import { jobPriorityMigration } from "./jobs/infrastructure/job-priority-migration.js";
import { jobFinishedAtMigration } from "./jobs/infrastructure/job-finished-at-migration.js";
import { schedulesMigration } from "./schedules/infrastructure/schedules-migration.js";
import { scheduleNextRunPrecisionMigration } from "./schedules/infrastructure/schedule-next-run-precision-migration.js";
import { dispatchNotificationsMigration } from "./scheduling/infrastructure/dispatch-notifications-migration.js";
import { scheduleTimeZoneAndOverlapMigration } from "./schedules/infrastructure/schedule-time-zone-and-overlap-migration.js";
import { workerKeysMigration } from "./workers/infrastructure/worker-keys-migration.js";
import { deadLettersMigration } from "./dead-letters/infrastructure/dead-letters-migration.js";
import { deadLetterReplayMigration } from "./dead-letters/infrastructure/dead-letter-replay-migration.js";
import { workerProtocolRevisionMigration } from "./workers/infrastructure/worker-protocol-revision-migration.js";
import { projectApiKeysMultipleMigration } from "./projects/infrastructure/project-api-keys-multiple-migration.js";
import type { Migration } from "./shared/database/types.js";

export const controlPlaneMigrations: readonly Migration[] = [
  projectsMigration,
  queuesMigration,
  queueStatusMigration,
  jobsMigration,
  scheduledJobsDueIndexMigration,
  pendingJobsActiveIndexMigration,
  pendingJobsQueueClaimIndexMigration,
  idempotencyMigration,
  executionsMigration,
  executionStartedAtMigration,
  executionCompletionMigration,
  executionFailureMigration,
  executionReliabilityMigration,
  workersMigration,
  workerHeartbeatMigration,
  eventsOutboxMigration,
  messagingInboxMigration,
  jobRetryLifecycleMigration,
  jobCancellationMigration,
  jobCancellationValidationMigration,
  executionCancellationMigration,
  executionCancellationValidationMigration,
  executionAttemptsMigration,
  jobEventsMigration,
  jobEventTerminalConflictMigration,
  jobEventTerminalConflictValidationMigration,
  executionTimeoutMigration,
  executionTimeoutValidationMigration,
  outboxRetentionIndexesMigration,
  inboxRetentionIndexMigration,
  jobEventsRetentionIndexMigration,
  jobsListingIndexesMigration,
  projectApiKeysMigration,
  executionDispatchRequestedAtMigration,
  jobEventExecutionRedeliveredMigration,
  jobEventExecutionRedeliveredValidationMigration,
  jobEventStartRejectedMigration,
  jobEventStartRejectedValidationMigration,
  projectApiKeysMultipleMigration,
  workerProtocolRevisionMigration,
  deadLettersMigration,
  jobPriorityMigration,
  jobFinishedAtMigration,
  schedulesMigration,
  workerKeysMigration,
  scheduleNextRunPrecisionMigration,
  dispatchNotificationsMigration,
  scheduleTimeZoneAndOverlapMigration,
  deadLetterReplayMigration,
];
