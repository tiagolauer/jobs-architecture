import { joinSignatures, signMessageBody } from "@jobs-architecture/protocol";
import { acceptedWorkerKeyVersions, deriveWorkerKey } from "../domain/worker-key.js";
import { projectIdOfRoutingKey } from "./authenticate-worker-message.js";
import type { WorkerKeyRepository } from "./worker-key-repository.js";

export type ControlPlaneMessageSignerInput = Readonly<{
  signingSecret: string | undefined;
  previousSigningSecret: string | undefined;
  workerKeyRepository: Pick<WorkerKeyRepository, "getVersion">;
}>;

export type ControlPlaneMessageSigner = (routingKey: string, body: Buffer) => Promise<string | undefined>;

export const createControlPlaneMessageSigner = ({
  signingSecret,
  previousSigningSecret,
  workerKeyRepository,
}: ControlPlaneMessageSignerInput): ControlPlaneMessageSigner => async (routingKey, body) => {
  const projectId = projectIdOfRoutingKey(routingKey);

  if (signingSecret === undefined || projectId === undefined) {
    return undefined;
  }

  const versions = acceptedWorkerKeyVersions(await workerKeyRepository.getVersion(projectId));
  const secrets = previousSigningSecret === undefined ? [signingSecret] : [signingSecret, previousSigningSecret];

  return versions.length === 0
    ? undefined
    : joinSignatures(secrets.flatMap((secret) =>
      versions.map((version) => signMessageBody(deriveWorkerKey(secret, projectId, version), body))));
};
