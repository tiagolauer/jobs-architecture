import { describe, expect, it } from "vitest";
import { verifyAnySignature } from "@jobs-architecture/protocol";
import { createControlPlaneMessageSigner } from "../../src/workers/application/sign-control-plane-message.js";
import { deriveWorkerKey } from "../../src/workers/domain/worker-key.js";

const SECRET = "test-worker-key-secret-0123456789abcdef";
const PREVIOUS_SECRET = "test-previous-worker-key-secret-01234567";
const PROJECT = "prj_550e8400-e29b-41d4-a716-446655440000";
const ROUTING_KEY = `project.${PROJECT}.queue.default`;
const BODY = Buffer.from(JSON.stringify({ messageId: "msg_1" }));

const signerWith = (version: number, previousSigningSecret?: string) => createControlPlaneMessageSigner({
  signingSecret: SECRET,
  previousSigningSecret,
  workerKeyRepository: { getVersion: async () => version },
});

describe("control plane message signing", () => {
  it("signs with every key a worker of the project may hold", async () => {
    const header = await signerWith(3, PREVIOUS_SECRET)(ROUTING_KEY, BODY);

    expect(header?.split(",")).toHaveLength(4);
    for (const key of [
      deriveWorkerKey(SECRET, PROJECT, 3),
      deriveWorkerKey(SECRET, PROJECT, 2),
      deriveWorkerKey(PREVIOUS_SECRET, PROJECT, 3),
      deriveWorkerKey(PREVIOUS_SECRET, PROJECT, 2),
    ]) {
      expect(verifyAnySignature(key, BODY, header)).toBe(true);
    }
    expect(verifyAnySignature(deriveWorkerKey(SECRET, PROJECT, 1), BODY, header)).toBe(false);
    expect(verifyAnySignature(deriveWorkerKey(SECRET, PROJECT, 3), Buffer.from(`${BODY.toString()} `), header)).toBe(false);
  });

  it("does not sign for a project without a key, a routing key without a project, or when signing is off", async () => {
    await expect(signerWith(0)(ROUTING_KEY, BODY)).resolves.toBeUndefined();
    await expect(signerWith(1)("runner.broadcast", BODY)).resolves.toBeUndefined();
    await expect(createControlPlaneMessageSigner({
      signingSecret: undefined,
      previousSigningSecret: undefined,
      workerKeyRepository: { getVersion: async () => 1 },
    })(ROUTING_KEY, BODY)).resolves.toBeUndefined();
    expect(verifyAnySignature(deriveWorkerKey(SECRET, PROJECT, 1), BODY, undefined)).toBe(false);
  });
});
