import { describe, expect, it } from "vitest";
import { signMessageBody, type IncomingDelivery } from "@jobs-architecture/protocol";
import { createWorkerMessageAuthenticator } from "../../src/workers/application/authenticate-worker-message.js";
import { acceptedWorkerKeyVersions, deriveWorkerKey } from "../../src/workers/domain/worker-key.js";

const SECRET = "test-worker-key-secret-0123456789abcdef";
const PROJECT = "prj_550e8400-e29b-41d4-a716-446655440000";
const OTHER_PROJECT = "prj_550e8400-e29b-41d4-a716-446655440001";

const deliveryFor = (
  projectId: string,
  key: string | undefined,
  message: Partial<IncomingDelivery["message"]> = {},
): IncomingDelivery => {
  const envelope: IncomingDelivery["message"] = {
    messageId: "msg_1",
    messageType: "worker.heartbeat",
    version: 1,
    occurredAt: "2026-12-08T12:00:00.000Z",
    correlationId: projectId,
    payload: {},
    ...message,
  };
  const content = Buffer.from(JSON.stringify(envelope));

  return {
    routingKey: `project.${projectId}.worker.heartbeat`,
    content,
    signature: key === undefined ? undefined : signMessageBody(key, content),
    message: envelope,
  };
};

const authenticatorWith = (
  versions: Readonly<Record<string, number>>,
  options: Readonly<{
    signingSecret?: string | undefined;
    previousSigningSecret?: string;
    foreignExecutions?: readonly string[];
  }> = {},
) => createWorkerMessageAuthenticator({
  signingSecret: "signingSecret" in options ? options.signingSecret : SECRET,
  previousSigningSecret: options.previousSigningSecret,
  workerKeyRepository: { getVersion: async (projectId) => versions[projectId] ?? 0 },
  belongsToAnotherProject: async (executionId) => (options.foreignExecutions ?? []).includes(executionId),
});

describe("worker keys", () => {
  it("derives a different key per project and per version, and the same one every time", () => {
    const key = deriveWorkerKey(SECRET, PROJECT, 1);

    expect(key).toMatch(/^wk_[A-Za-z0-9_-]{43}$/);
    expect(deriveWorkerKey(SECRET, PROJECT, 1)).toBe(key);
    expect(deriveWorkerKey(SECRET, PROJECT, 2)).not.toBe(key);
    expect(deriveWorkerKey(SECRET, OTHER_PROJECT, 1)).not.toBe(key);
    expect(deriveWorkerKey(`${SECRET}x`, PROJECT, 1)).not.toBe(key);
  });

  it("accepts the current version and the one before it", () => {
    expect(acceptedWorkerKeyVersions(0)).toEqual([]);
    expect(acceptedWorkerKeyVersions(1)).toEqual([1]);
    expect(acceptedWorkerKeyVersions(5)).toEqual([5, 4]);
  });
});

describe("worker message authentication", () => {
  it("requires a valid signature once the project has a worker key", async () => {
    const { workerIdentity } = authenticatorWith({ [PROJECT]: 3 });

    await expect(workerIdentity(deliveryFor(PROJECT, deriveWorkerKey(SECRET, PROJECT, 3)))).resolves.toBe(true);
    await expect(workerIdentity(deliveryFor(PROJECT, deriveWorkerKey(SECRET, PROJECT, 2)))).resolves.toBe(true);
    await expect(workerIdentity(deliveryFor(PROJECT, deriveWorkerKey(SECRET, PROJECT, 1)))).resolves.toBe(false);
    await expect(workerIdentity(deliveryFor(PROJECT, deriveWorkerKey(SECRET, OTHER_PROJECT, 3)))).resolves.toBe(false);
    await expect(workerIdentity(deliveryFor(PROJECT, undefined))).resolves.toBe(false);
  });

  it("accepts keys derived from the previous master secret while it is configured", async () => {
    const newSecret = "rotated-worker-key-secret-0123456789abcdef";
    const oldKey = deriveWorkerKey(SECRET, PROJECT, 2);
    const rotating = authenticatorWith({ [PROJECT]: 2 }, { signingSecret: newSecret, previousSigningSecret: SECRET });
    const rotated = authenticatorWith({ [PROJECT]: 2 }, { signingSecret: newSecret });

    await expect(rotating.workerIdentity(deliveryFor(PROJECT, oldKey))).resolves.toBe(true);
    await expect(rotating.workerIdentity(deliveryFor(PROJECT, deriveWorkerKey(newSecret, PROJECT, 2)))).resolves.toBe(true);
    await expect(rotating.workerIdentity(deliveryFor(PROJECT, deriveWorkerKey(SECRET, PROJECT, 1)))).resolves.toBe(true);
    await expect(rotating.workerIdentity(deliveryFor(PROJECT, deriveWorkerKey(SECRET, PROJECT, 3)))).resolves.toBe(false);
    await expect(rotated.workerIdentity(deliveryFor(PROJECT, oldKey))).resolves.toBe(false);
  });

  it("rejects a body changed after it was signed", async () => {
    const { workerIdentity } = authenticatorWith({ [PROJECT]: 1 });
    const delivery = deliveryFor(PROJECT, deriveWorkerKey(SECRET, PROJECT, 1));

    await expect(workerIdentity({ ...delivery, content: Buffer.from(`${delivery.content.toString()} `) }))
      .resolves.toBe(false);
  });

  it("accepts unsigned messages for a project without a key, and for every project when signing is off", async () => {
    await expect(authenticatorWith({}).workerIdentity(deliveryFor(PROJECT, undefined))).resolves.toBe(true);
    await expect(
      authenticatorWith({ [PROJECT]: 2 }, { signingSecret: undefined }).workerIdentity(deliveryFor(PROJECT, undefined)),
    ).resolves.toBe(true);
  });

  it("ties a worker message to the project of its routing key", async () => {
    const { workerIdentity } = authenticatorWith({ [PROJECT]: 1 });
    const key = deriveWorkerKey(SECRET, PROJECT, 1);

    await expect(workerIdentity(deliveryFor(PROJECT, key, { correlationId: OTHER_PROJECT }))).resolves.toBe(false);
    await expect(workerIdentity({ ...deliveryFor(PROJECT, key), routingKey: "worker.heartbeat" })).resolves.toBe(false);
  });

  it("refuses a report about an execution of another project, signed or not", async () => {
    const signed = authenticatorWith({ [PROJECT]: 1 }, { foreignExecutions: ["exe_foreign"] });
    const unsigned = authenticatorWith({}, { foreignExecutions: ["exe_foreign"] });
    const key = deriveWorkerKey(SECRET, PROJECT, 1);
    const reportFor = (executionId: string, signingKey: string | undefined) =>
      deliveryFor(PROJECT, signingKey, { messageType: "execution.succeeded", correlationId: "job_1", payload: { executionId } });

    await expect(signed.executionReport(reportFor("exe_own", key))).resolves.toBe(true);
    await expect(signed.executionReport(reportFor("exe_foreign", key))).resolves.toBe(false);
    await expect(signed.executionReport(reportFor("exe_own", undefined))).resolves.toBe(false);
    await expect(unsigned.executionReport(reportFor("exe_own", undefined))).resolves.toBe(true);
    await expect(unsigned.executionReport(reportFor("exe_foreign", undefined))).resolves.toBe(false);
  });
});
