import type { DatabaseSession } from "../../shared/database/types.js";
import type { DeadLetter, DeadLetterFilter } from "../domain/dead-letter.js";

export interface DeadLetterRepository {
  add(deadLetter: DeadLetter, database?: DatabaseSession): Promise<void>;
  list(filter: DeadLetterFilter): Promise<readonly DeadLetter[]>;
  findById(id: string): Promise<DeadLetter | undefined>;
  markReplayed(id: string, replayedAt: string): Promise<DeadLetter | undefined>;
  deleteReceivedBefore(cutoff: Date, limit: number): Promise<number>;
}
