import type { DatabaseSession } from "../../shared/database/types.js";
import type { DeadLetter } from "../domain/dead-letter.js";

export interface DeadLetterRepository {
  add(deadLetter: DeadLetter, database?: DatabaseSession): Promise<void>;
  listRecent(limit: number): Promise<readonly DeadLetter[]>;
  deleteReceivedBefore(cutoff: Date, limit: number): Promise<number>;
}
