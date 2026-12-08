export type OutputField = readonly [label: string, value: string];

const MINIMUM_LABEL_WIDTH = 8;
const COLUMN_SEPARATOR = "  ";
const EMPTY_LIST = "None";

export const formatFields = (title: string, fields: readonly OutputField[]): string =>
  [
    title,
    ...fields.map(([label, value]) =>
      `${label.length >= MINIMUM_LABEL_WIDTH ? `${label} ` : label.padEnd(MINIMUM_LABEL_WIDTH)}${value}`),
  ].join("\n");

export const formatTable = (headers: readonly string[], rows: readonly (readonly string[])[]): string => {
  if (rows.length === 0) {
    return EMPTY_LIST;
  }

  const widths = headers.map((header, column) =>
    Math.max(header.length, ...rows.map((row) => (row[column] ?? "").length)));
  const formatRow = (row: readonly string[]): string =>
    row.map((cell, column) => cell.padEnd(widths[column] ?? cell.length)).join(COLUMN_SEPARATOR).trimEnd();

  return [formatRow(headers), ...rows.map(formatRow)].join("\n");
};
