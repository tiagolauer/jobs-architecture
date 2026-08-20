import { describe, expect, it } from "vitest";
import { HandlerRegistry, UNSUPPORTED_JOB_TYPE, UnsupportedJobTypeError } from "../src/handler-registry.js";

describe("HandlerRegistry", () => {
  it("exposes the registered job types as capabilities", () => {
    const registry = new HandlerRegistry();
    const handler = async () => ({ delivered: true });

    registry.register("email.send", handler);

    expect(registry.capabilities).toEqual(["email.send"]);
    expect(registry.get("email.send")).toBe(handler);
  });

  it("throws UNSUPPORTED_JOB_TYPE for an unknown job type", () => {
    const registry = new HandlerRegistry();

    expect(() => registry.get("missing.job")).toThrow(UnsupportedJobTypeError);
    expect(() => registry.get("missing.job")).toThrow(expect.objectContaining({ code: UNSUPPORTED_JOB_TYPE }));
  });
});
