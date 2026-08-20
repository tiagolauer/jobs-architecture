import type { Migration } from "../../shared/database/types.js";

export const PROJECTS_TABLE = "projects_projects";
export const PROJECTS_SLUG_UNIQUE_CONSTRAINT = "projects_projects_slug_key";

export const projectsMigration: Migration = {
  name: "create_projects_projects",
  up: async (database) => {
    await database.query(`
      CREATE TABLE ${PROJECTS_TABLE} (
        id text PRIMARY KEY,
        slug text NOT NULL,
        CONSTRAINT ${PROJECTS_SLUG_UNIQUE_CONSTRAINT} UNIQUE (slug)
      )
    `);
  },
};
