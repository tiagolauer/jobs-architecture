import { randomUUID } from "node:crypto";

export type ResourcePrefix = "prj" | "que" | "job" | "exe" | "wrk" | "lease" | "out" | "evt" | "key" | "dlq" | "sch";

const UUID_PATTERN = /^[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;
const ULID_PATTERN = /^[0-9A-HJKMNP-TV-Z]{26}$/i;

export const createId = (prefix: ResourcePrefix): string => `${prefix}_${randomUUID()}`;

export const isResourceId = (value: string, prefix: ResourcePrefix): boolean => {
  const identifier = value.slice(prefix.length + 1);

  return value.startsWith(`${prefix}_`) && (UUID_PATTERN.test(identifier) || ULID_PATTERN.test(identifier));
};
