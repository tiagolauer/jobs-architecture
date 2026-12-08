export const executionStartDecisionRoutingKey = (projectId: string, workerId: string): string =>
  `project.${projectId}.worker.${workerId}.execution.start.decided`;
