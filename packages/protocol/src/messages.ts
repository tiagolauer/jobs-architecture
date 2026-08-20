import type {
  ExecutionCancelRequestedPayload,
  ExecutionFailedPayload,
  ExecutionRequestedPayload,
  ExecutionStartedPayload,
  ExecutionSucceededPayload,
  MessageEnvelope,
  WorkerHeartbeatPayload,
  WorkerRegisteredPayload,
} from "./types.js";

export type ExecutionRequestedMessage = MessageEnvelope<ExecutionRequestedPayload>;
export type ExecutionCancelRequestedMessage = MessageEnvelope<ExecutionCancelRequestedPayload>;
export type ExecutionStartedMessage = MessageEnvelope<ExecutionStartedPayload>;
export type ExecutionSucceededMessage = MessageEnvelope<ExecutionSucceededPayload>;
export type ExecutionFailedMessage = MessageEnvelope<ExecutionFailedPayload>;
export type WorkerRegisteredMessage = MessageEnvelope<WorkerRegisteredPayload>;
export type WorkerHeartbeatMessage = MessageEnvelope<WorkerHeartbeatPayload>;
