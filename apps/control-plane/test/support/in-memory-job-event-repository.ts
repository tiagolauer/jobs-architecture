import type { JobEventRepository } from "../../src/jobs/application/job-event-repository.js";
import type { JobEvent } from "../../src/jobs/domain/job-event.js";

export class InMemoryJobEventRepository implements JobEventRepository {
  readonly events: JobEvent[] = [];

  async create(event: JobEvent): Promise<void> {
    this.events.push(event);
  }

  async listByJob(projectId: string, jobId: string): Promise<readonly JobEvent[]> {
    return this.events
      .filter((event) => event.projectId === projectId && event.jobId === jobId)
      .sort((left, right) => left.occurredAt.localeCompare(right.occurredAt) || left.id.localeCompare(right.id));
  }
}
