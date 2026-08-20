import type { JsonValue } from "./command.js";

export type Project = Readonly<{
  id: string;
  slug: string;
}>;

export type Queue = Readonly<{
  id: string;
  name: string;
  projectId: string;
}>;

export type Job = Readonly<{
  id: string;
  type: string;
  queue: string;
  status: string;
  scheduledAt: string | null;
  createdAt: string;
}>;

export type JobDetails = Job & Readonly<{
  nextAttemptAt: string | null;
  maxAttempts: number;
}>;

export type Execution = Readonly<{
  id: string;
  jobId: string;
  workerId: string | null;
  attempt: number;
  status: string;
  startedAt: string | null;
  finishedAt: string | null;
  leaseExpiresAt: string | null;
  result: JsonValue;
}>;

type QueueInput = Readonly<{
  name: string;
  concurrency: number;
  maxAttempts: number;
  timeoutMs: number;
  retryPolicy: Readonly<{
    strategy: "fixed";
    baseDelayMs: number;
  }>;
  enabled: boolean;
}>;

type ApiError = Readonly<{
  error: Readonly<{
    code: string;
    message: string;
  }>;
}>;

const DEFAULT_BASE_URL = "http://localhost:3000";
const DEFAULT_QUEUE_INPUT: QueueInput = {
  concurrency: 1,
  maxAttempts: 3,
  timeoutMs: 30_000,
  retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
  enabled: true,
  name: "",
};

const isApiError = (value: unknown): value is ApiError => {
  if (typeof value !== "object" || value === null || !("error" in value)) {
    return false;
  }

  const error = value.error;

  return (
    typeof error === "object" &&
    error !== null &&
    "code" in error &&
    typeof error.code === "string" &&
    "message" in error &&
    typeof error.message === "string"
  );
};

export class ControlPlaneClient {
  private readonly baseUrl: string;

  constructor(baseUrl = process.env.RUNNER_API_URL ?? DEFAULT_BASE_URL) {
    this.baseUrl = baseUrl.replace(/\/$/, "");
  }

  createProject(name: string): Promise<Project> {
    return this.request("POST", "/api/v1/projects", { slug: name });
  }

  createQueue(projectId: string, name: string): Promise<Queue> {
    return this.request("POST", `/api/v1/projects/${projectId}/queues`, { ...DEFAULT_QUEUE_INPUT, name });
  }

  submitJob(projectId: string, type: string, queue: string, data: JsonValue): Promise<Job> {
    return this.request("POST", `/api/v1/projects/${projectId}/jobs`, { type, queue, payload: data });
  }

  getJob(projectId: string, jobId: string): Promise<JobDetails> {
    return this.request("GET", `/api/v1/projects/${projectId}/jobs/${jobId}`);
  }

  listJobExecutions(projectId: string, jobId: string): Promise<readonly Execution[]> {
    return this.request("GET", `/api/v1/projects/${projectId}/jobs/${jobId}/executions`);
  }

  private async request<Response>(method: string, path: string, body?: JsonValue | Readonly<Record<string, unknown>>): Promise<Response> {
    const response = await fetch(`${this.baseUrl}${path}`, {
      method,
      headers: body === undefined ? undefined : { "content-type": "application/json" },
      body: body === undefined ? undefined : JSON.stringify(body),
    });
    const payload: unknown = await response.json();

    if (!response.ok) {
      throw new Error(isApiError(payload) ? `${payload.error.code}: ${payload.error.message}` : `Request failed with ${response.status}`);
    }

    return payload as Response;
  }
}
