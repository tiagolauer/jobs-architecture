import { createHash, timingSafeEqual } from "node:crypto";

const BEARER_PATTERN = /^Bearer ([^\s]+)$/i;
const HASH_ALGORITHM = "sha256";

const digest = (value: string): Buffer => createHash(HASH_ALGORITHM).update(value).digest();

export const BEARER_CHALLENGE = "Bearer";

export const readBearerToken = (authorizationHeader: string): string | undefined =>
  BEARER_PATTERN.exec(authorizationHeader)?.[1];

export const isSameSecret = (left: string, right: string): boolean => timingSafeEqual(digest(left), digest(right));
