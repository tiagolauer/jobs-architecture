import type { DatabaseSession } from "../../database/types.js";

export interface OutboxService {
  transaction<T>(operation: (database: DatabaseSession) => Promise<T>): Promise<T>;
}
