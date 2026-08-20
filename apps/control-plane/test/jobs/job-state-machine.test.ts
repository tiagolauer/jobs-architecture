import { describe, expect, it } from "vitest";
import { INVALID_JOB_STATE_TRANSITION, InvalidJobStateTransitionError } from "../../src/jobs/domain/errors.js";
import { JOB_STATE_TRANSITIONS, canTransitionJob, transitionJob } from "../../src/jobs/domain/job-state-machine.js";
import { JobStatus, type JobStatus as JobStatusValue } from "../../src/jobs/domain/job-status.js";

describe("job state machine", () => {
  it.each([JobStatus.PENDING, JobStatus.SCHEDULED] as const)("allows cancelling %s jobs", (status) => {
    expect(transitionJob(status, JobStatus.CANCELLED)).toBe(JobStatus.CANCELLED);
  });

  it("moves a running job to cancelling", () => {
    expect(transitionJob(JobStatus.RUNNING, JobStatus.CANCELLING)).toBe(JobStatus.CANCELLING);
    expect(canTransitionJob(JobStatus.RUNNING, JobStatus.CANCELLED)).toBe(false);
  });

  it.each([
    JobStatus.SUCCEEDED,
    JobStatus.RETRYING,
    JobStatus.DEAD,
    JobStatus.CANCELLED,
  ] as const)("allows cancelling jobs to resolve as %s", (status) => {
    expect(transitionJob(JobStatus.CANCELLING, status)).toBe(status);
  });

  it("allows every transition in the explicit table", () => {
    for (const [from, destinations] of Object.entries(JOB_STATE_TRANSITIONS) as Array<[
      JobStatusValue,
      readonly JobStatusValue[],
    ]>) {
      for (const to of destinations) {
        expect(canTransitionJob(from, to)).toBe(true);
        expect(transitionJob(from, to)).toBe(to);
      }
    }
  });

  it("rejects transitions outside the table", () => {
    const invalidTransitions: Array<[JobStatusValue, JobStatusValue]> = [
      [JobStatus.PENDING, JobStatus.RUNNING],
      [JobStatus.QUEUED, JobStatus.SUCCEEDED],
      [JobStatus.RUNNING, JobStatus.QUEUED],
      [JobStatus.SUCCEEDED, JobStatus.RUNNING],
      [JobStatus.FAILED, JobStatus.QUEUED],
      [JobStatus.CANCELLED, JobStatus.PENDING],
    ];

    for (const [from, to] of invalidTransitions) {
      expect(canTransitionJob(from, to)).toBe(false);
      expect(() => transitionJob(from, to)).toThrow(InvalidJobStateTransitionError);
      expect(() => transitionJob(from, to)).toThrow(INVALID_JOB_STATE_TRANSITION);
    }
  });
});
