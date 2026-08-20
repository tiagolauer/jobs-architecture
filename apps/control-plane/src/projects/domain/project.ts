import { createId } from "../../shared/ids/id.js";

export type Project = Readonly<{
  id: string;
  slug: string;
}>;

export type CreateProjectInput = Readonly<{
  slug: string;
}>;

export const createProject = ({ slug }: CreateProjectInput): Project => ({
  id: createId("prj"),
  slug,
});
