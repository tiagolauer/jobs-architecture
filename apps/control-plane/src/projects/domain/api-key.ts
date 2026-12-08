import { createHash, randomBytes } from "node:crypto";

export const API_KEY_PREFIX = "rk_";

const API_KEY_RANDOM_BYTES = 32;
const HASH_ALGORITHM = "sha256";

export type GeneratedApiKey = Readonly<{
  plaintext: string;
  hash: string;
}>;

export const hashApiKey = (plaintext: string): string =>
  createHash(HASH_ALGORITHM).update(plaintext).digest("hex");

export const generateApiKey = (): GeneratedApiKey => {
  const plaintext = `${API_KEY_PREFIX}${randomBytes(API_KEY_RANDOM_BYTES).toString("base64url")}`;

  return { plaintext, hash: hashApiKey(plaintext) };
};
