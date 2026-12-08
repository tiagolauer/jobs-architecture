import { verifyMessageBody, type IncomingDelivery } from "@jobs-architecture/protocol";
import { acceptedWorkerKeyVersions, deriveWorkerKey } from "../domain/worker-key.js";
import type { WorkerKeyRepository } from "./worker-key-repository.js";

export type WorkerMessageAuthenticatorInput = Readonly<{
  signingSecret: string | undefined;
  workerKeyRepository: Pick<WorkerKeyRepository, "getVersion">;
  belongsToAnotherProject: (executionId: string, projectId: string) => Promise<boolean>;
}>;

export type WorkerMessageAuthenticator = Readonly<{
  workerIdentity: (delivery: IncomingDelivery) => Promise<boolean>;
  executionReport: (delivery: IncomingDelivery) => Promise<boolean>;
}>;

const ROUTING_KEY_PROJECT_PATTERN = /^project\.([^.]+)\./;

export const projectIdOfRoutingKey = (routingKey: string): string | undefined =>
  ROUTING_KEY_PROJECT_PATTERN.exec(routingKey)?.[1];

const readExecutionId = (payload: unknown): string | undefined =>
  typeof payload === "object" && payload !== null && "executionId" in payload && typeof payload.executionId === "string"
    ? payload.executionId
    : undefined;

export const createWorkerMessageAuthenticator = ({
  signingSecret,
  workerKeyRepository,
  belongsToAnotherProject,
}: WorkerMessageAuthenticatorInput): WorkerMessageAuthenticator => {
  const hasValidSignature = async (
    projectId: string,
    { content, signature }: IncomingDelivery,
  ): Promise<boolean> => {
    if (signingSecret === undefined) {
      return true;
    }

    const acceptedVersions = acceptedWorkerKeyVersions(await workerKeyRepository.getVersion(projectId));

    if (acceptedVersions.length === 0) {
      return true;
    }

    return signature !== undefined && acceptedVersions.some((version) =>
      verifyMessageBody(deriveWorkerKey(signingSecret, projectId, version), content, signature));
  };

  const authenticatedProjectOf = async (delivery: IncomingDelivery): Promise<string | undefined> => {
    const projectId = projectIdOfRoutingKey(delivery.routingKey);

    return projectId !== undefined && await hasValidSignature(projectId, delivery) ? projectId : undefined;
  };

  return {
    workerIdentity: async (delivery) => {
      const projectId = await authenticatedProjectOf(delivery);

      return projectId !== undefined && delivery.message.correlationId === projectId;
    },
    executionReport: async (delivery) => {
      const projectId = await authenticatedProjectOf(delivery);

      if (projectId === undefined) {
        return false;
      }

      const executionId = readExecutionId(delivery.message.payload);

      return executionId === undefined || !await belongsToAnotherProject(executionId, projectId);
    },
  };
};
