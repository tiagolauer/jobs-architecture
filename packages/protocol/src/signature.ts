import { createHmac, timingSafeEqual } from "node:crypto";

export const SIGNATURE_HEADER = "x-runner-signature";

const SIGNATURE_ALGORITHM = "sha256";
const SIGNATURE_ENCODING = "hex";

export const signMessageBody = (key: string, body: Buffer): string =>
  createHmac(SIGNATURE_ALGORITHM, key).update(body).digest(SIGNATURE_ENCODING);

export const verifyMessageBody = (key: string, body: Buffer, signature: string): boolean => {
  const expected = Buffer.from(signMessageBody(key, body), SIGNATURE_ENCODING);
  const presented = Buffer.from(signature, SIGNATURE_ENCODING);

  return presented.length === expected.length && timingSafeEqual(presented, expected);
};
