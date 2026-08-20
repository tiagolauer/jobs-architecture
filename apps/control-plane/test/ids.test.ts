import { describe, expect, it } from "vitest";
import { createId, isResourceId } from "../src/shared/ids/id.js";

describe("resource IDs", () => {
  it("creates a valid ID for each resource prefix", () => {
    for (const prefix of ["prj", "que", "job", "exe"] as const) {
      const id = createId(prefix);

      expect(id.startsWith(`${prefix}_`)).toBe(true);
      expect(isResourceId(id, prefix)).toBe(true);
    }
  });

  it("rejects wrong prefixes and invalid identifiers", () => {
    expect(isResourceId("prj_550e8400-e29b-41d4-a716-446655440000", "que")).toBe(false);
    expect(isResourceId("prj_not-an-identifier", "prj")).toBe(false);
    expect(isResourceId("prj_550e8400-e29b-41d4-a716-446655440000-extra", "prj")).toBe(false);
  });
});
