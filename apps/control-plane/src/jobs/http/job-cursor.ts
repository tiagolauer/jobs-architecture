import { isResourceId } from "../../shared/ids/id.js";
import type { JobListCursor } from "../application/job-repository.js";

export type DecodeJobCursorResult = Readonly<{ ok: true; cursor: JobListCursor }> | Readonly<{ ok: false }>;

const CURSOR_ENCODING = "base64url";
const CURSOR_SEPARATOR = "|";

export const encodeJobCursor = ({ createdAt, id }: JobListCursor): string =>
  Buffer.from(`${createdAt}${CURSOR_SEPARATOR}${id}`).toString(CURSOR_ENCODING);

export const decodeJobCursor = (encoded: string): DecodeJobCursorResult => {
  const [createdAt, id, ...rest] = Buffer.from(encoded, CURSOR_ENCODING).toString().split(CURSOR_SEPARATOR);

  if (
    createdAt === undefined
    || id === undefined
    || rest.length > 0
    || Number.isNaN(Date.parse(createdAt))
    || !isResourceId(id, "job")
  ) {
    return { ok: false };
  }

  return { ok: true, cursor: { createdAt, id } };
};
