export const DEFAULT_PAGE_SIZE = 50;
export const MAX_PAGE_SIZE = 200;

const PAGE_SIZE_PATTERN = "^[1-9][0-9]{0,2}$";

export const pageSizeQuerySchema = { type: "string", pattern: PAGE_SIZE_PATTERN } as const;

export type ParsePageSizeResult = Readonly<{ ok: true; limit: number }> | Readonly<{ ok: false }>;

export const parsePageSize = (raw: string | undefined): ParsePageSizeResult => {
  if (raw === undefined) {
    return { ok: true, limit: DEFAULT_PAGE_SIZE };
  }

  const limit = Number(raw);

  return Number.isInteger(limit) && limit >= 1 && limit <= MAX_PAGE_SIZE ? { ok: true, limit } : { ok: false };
};
