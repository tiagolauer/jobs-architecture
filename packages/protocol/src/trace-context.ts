const TRACEPARENT_PATTERN = /^[0-9a-f]{2}-([0-9a-f]{32})-([0-9a-f]{16})-[0-9a-f]{2}$/;
const UNSET_ID_PATTERN = /^0+$/;
const UNSUPPORTED_VERSION_PREFIX = "ff-";

export const isTraceparent = (value: string): boolean => {
  const match = TRACEPARENT_PATTERN.exec(value);

  if (!match || value.startsWith(UNSUPPORTED_VERSION_PREFIX)) {
    return false;
  }

  const [, traceId, parentId] = match;

  return !UNSET_ID_PATTERN.test(traceId ?? "") && !UNSET_ID_PATTERN.test(parentId ?? "");
};
