import type { OutboxService } from "../application/outbox-service.js";
import type { Database, DatabaseSession } from "../../database/types.js";

export class PostgresOutboxService implements OutboxService {
  constructor(private readonly database: Database) {}

  async transaction<T>(operation: (database: DatabaseSession) => Promise<T>): Promise<T> {
    const client = await this.database.connect();

    try {
      await client.query("BEGIN");
      const result = await operation(client);
      await client.query("COMMIT");

      return result;
    } catch (error) {
      await client.query("ROLLBACK");
      throw error;
    } finally {
      client.release();
    }
  }
}
