import { describe, expect, it } from "vitest";
import { signMessageBody, verifyMessageBody } from "../src/index.js";

const KEY = "wk_test-key";
const BODY = Buffer.from(JSON.stringify({ messageId: "msg_1", payload: { value: 1 } }));

describe("message body signature", () => {
  it("verifies a body signed with the same key", () => {
    const signature = signMessageBody(KEY, BODY);

    expect(signature).toMatch(/^[0-9a-f]{64}$/);
    expect(verifyMessageBody(KEY, BODY, signature)).toBe(true);
  });

  it("rejects another key, a changed body and a malformed signature", () => {
    const signature = signMessageBody(KEY, BODY);

    expect(verifyMessageBody("wk_other-key", BODY, signature)).toBe(false);
    expect(verifyMessageBody(KEY, Buffer.from(`${BODY.toString()} `), signature)).toBe(false);
    expect(verifyMessageBody(KEY, BODY, signature.slice(2))).toBe(false);
    expect(verifyMessageBody(KEY, BODY, "not hex")).toBe(false);
    expect(verifyMessageBody(KEY, BODY, "")).toBe(false);
  });
});
