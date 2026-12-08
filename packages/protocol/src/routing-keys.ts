export const workQueueName = (projectId: string, queue: string): string => `work.${projectId}.${queue}`;

export const executionStartDecisionRoutingKey = (projectId: string, workerId: string): string =>
  `project.${projectId}.worker.${workerId}.execution.start.decided`;
