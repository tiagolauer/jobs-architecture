import { describe, expect, it } from "vitest";
import {
  INVALID_EXECUTION_STATE_TRANSITION,
  InvalidExecutionStateTransitionError,
} from "../../src/executions/domain/errors.js";
import {
  EXECUTION_STATE_TRANSITIONS,
  canTransitionExecution,
  transitionExecution,
} from "../../src/executions/domain/execution-state-machine.js";
import { ExecutionStatus, type ExecutionStatus as ExecutionStatusValue } from "../../src/executions/domain/execution-status.js";

describe("execution state machine", () => {
  it("allows a running execution to become cancelled", () => {
    expect(canTransitionExecution(ExecutionStatus.RUNNING, ExecutionStatus.CANCELLED)).toBe(true);
    expect(transitionExecution(ExecutionStatus.RUNNING, ExecutionStatus.CANCELLED)).toBe(ExecutionStatus.CANCELLED);
    expect(canTransitionExecution(ExecutionStatus.RUNNING, ExecutionStatus.TIMED_OUT)).toBe(true);
    expect(transitionExecution(ExecutionStatus.RUNNING, ExecutionStatus.TIMED_OUT)).toBe(ExecutionStatus.TIMED_OUT);
    expect(canTransitionExecution(ExecutionStatus.CANCELLED, ExecutionStatus.SUCCEEDED)).toBe(false);
  });

  it("allows a dispatched execution to be cancelled before any worker starts it", () => {
    expect(transitionExecution(ExecutionStatus.DISPATCHED, ExecutionStatus.CANCELLED)).toBe(ExecutionStatus.CANCELLED);
    expect(canTransitionExecution(ExecutionStatus.CREATED, ExecutionStatus.CANCELLED)).toBe(false);
    expect(canTransitionExecution(ExecutionStatus.CANCELLED, ExecutionStatus.RUNNING)).toBe(false);
  });

  it("allows every transition in the explicit table", () => {
    for (const [from, destinations] of Object.entries(EXECUTION_STATE_TRANSITIONS) as Array<[
      ExecutionStatusValue,
      readonly ExecutionStatusValue[],
    ]>) {
      for (const to of destinations) {
        expect(canTransitionExecution(from, to)).toBe(true);
        expect(transitionExecution(from, to)).toBe(to);
      }
    }
  });

  it("rejects skipping, reversing, and leaving terminal states", () => {
    const invalidTransitions: Array<[ExecutionStatusValue, ExecutionStatusValue]> = [
      [ExecutionStatus.CREATED, ExecutionStatus.RUNNING],
      [ExecutionStatus.DISPATCHED, ExecutionStatus.SUCCEEDED],
      [ExecutionStatus.RUNNING, ExecutionStatus.DISPATCHED],
      [ExecutionStatus.SUCCEEDED, ExecutionStatus.RUNNING],
      [ExecutionStatus.SUCCEEDED, ExecutionStatus.ABANDONED],
      [ExecutionStatus.FAILED, ExecutionStatus.DISPATCHED],
      [ExecutionStatus.FAILED, ExecutionStatus.RUNNING],
      [ExecutionStatus.ABANDONED, ExecutionStatus.RUNNING],
      [ExecutionStatus.CANCELLED, ExecutionStatus.SUCCEEDED],
    ];

    for (const [from, to] of invalidTransitions) {
      expect(canTransitionExecution(from, to)).toBe(false);
      expect(() => transitionExecution(from, to)).toThrow(InvalidExecutionStateTransitionError);
      expect(() => transitionExecution(from, to)).toThrow(INVALID_EXECUTION_STATE_TRANSITION);
    }
  });
});
