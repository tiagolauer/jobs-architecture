import type { JobOptions, JsonValue, OverlapPolicy, QueueChanges, ScheduleChanges } from "./command.ts";

export type Project = Readonly<{
  id: string;
  slug: string;
}>;

export type CreatedProject = Project & Readonly<{
  apiKey?: string;
}>;

export type Queue = Readonly<{
  id: string;
  name: string;
  projectId: string;
  concurrency: number;
  maxAttempts: number;
  timeoutMs: number;
  status: string;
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

export type JobPage = Readonly<{
  items: readonly Job[];
  nextCursor: string | null;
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

export type Worker = Readonly<{
  id: string;
  name: string;
  queues: readonly string[];
  capabilities: readonly string[];
  runtimeVersion: string;
  registeredAt: string;
  lastHeartbeat: string | null;
  status: string;
}>;

export type ApiKey = Readonly<{
  id: string;
  name: string;
  createdAt: string;
}>;

export type IssuedApiKey = ApiKey & Readonly<{
  apiKey: string;
}>;

export type IssuedWorkerKey = Readonly<{
  workerKey: string;
  version: number;
  rotatedAt: string;
}>;

export type WorkerKeyStatus = Readonly<{
  configured: boolean;
  required: boolean;
  version: number;
}>;

export type Schedule = Readonly<{
  id: string;
  name: string;
  queue: string;
  cron: string;
  timeZone: string;
  overlapPolicy: string;
  type: string;
  payload: JsonValue;
  options: JobOptions;
  enabled: boolean;
  nextRunAt: string | null;
  lastRunAt: string | null;
  lastJobId: string | null;
  lastSkippedAt: string | null;
  createdAt: string;
}>;

export type CreateScheduleInput = Readonly<{
  name: string;
  queue: string;
  cron: string;
  type: string;
  data: JsonValue;
  timeZone?: string;
  overlapPolicy?: OverlapPolicy;
  options?: JobOptions;
}>;

export type DeadLetter = Readonly<{
  id: string;
  routingKey: string;
  messageType: string | null;
  messageId: string | null;
  reason: string | null;
  sourceQueue: string | null;
  deadLetteredAt: string | null;
  receivedAt: string;
  body: string;
  bodyTruncated: boolean;
  signed: boolean;
  replayedAt: string | null;
}>;

export type DeadLetterFilter = Readonly<{
  reason?: string;
  messageType?: string;
  projectId?: string;
  since?: string;
  limit?: number;
}>;

export type Credentials = Readonly<{
  adminToken?: string;
  apiKey?: string;
}>;

export type QueueSettings = Readonly<{
  concurrency?: number;
  maxAttempts?: number;
  timeoutMs?: number;
}>;

export type SubmitJobInput = Readonly<{
  type: string;
  queue: string;
  data: JsonValue;
  scheduledAt?: string;
  idempotencyKey?: string;
  priority?: number;
}>;

export type ListJobsFilter = Readonly<{
  status?: string;
  queue?: string;
  limit?: number;
  cursor?: string;
}>;

type Scope = "admin" | "project";

type RequestOptions = Readonly<{
  scope: Scope;
  body?: JsonValue | Readonly<Record<string, unknown>>;
  headers?: Readonly<Record<string, string>>;
}>;

type ApiError = Readonly<{
  error: Readonly<{
    code: string;
    message: string;
  }>;
}>;

const DEFAULT_BASE_URL = "http://localhost:3000";
const DEFAULT_QUEUE_SETTINGS = {
  concurrency: 1,
  maxAttempts: 3,
  timeoutMs: 30_000,
  retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
  enabled: true,
} as const;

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

const toQueryString = (parameters: Readonly<Record<string, string | number | undefined>>): string => {
  const query = new URLSearchParams();

  for (const [name, value] of Object.entries(parameters)) {
    if (value !== undefined) {
      query.set(name, String(value));
    }
  }

  const encoded = query.toString();

  return encoded.length > 0 ? `?${encoded}` : "";
};

export const credentialsFromEnvironment = (
  environment: Readonly<Record<string, string | undefined>>,
): Credentials => ({
  adminToken: environment.RUNNER_ADMIN_TOKEN || undefined,
  apiKey: environment.RUNNER_API_KEY || undefined,
});

export class ControlPlaneClient {
  private readonly baseUrl: string;
  private readonly credentials: Credentials;

  constructor(
    baseUrl = process.env.RUNNER_API_URL ?? DEFAULT_BASE_URL,
    credentials: Credentials = credentialsFromEnvironment(process.env),
  ) {
    this.baseUrl = baseUrl.replace(/\/$/, "");
    this.credentials = credentials;
  }

  createProject(name: string): Promise<CreatedProject> {
    return this.request("POST", "/api/v1/projects", { scope: "admin", body: { slug: name } });
  }

  async listProjects(): Promise<readonly Project[]> {
    const page = await this.request<Readonly<{ items: readonly Project[] }>>("GET", "/api/v1/projects", {
      scope: "admin",
    });

    return page.items;
  }

  rotateProjectKey(projectId: string): Promise<Readonly<{ apiKey: string }>> {
    return this.request("POST", `/api/v1/projects/${projectId}/api-key`, { scope: "project" });
  }

  createQueue(projectId: string, name: string, settings: QueueSettings = {}): Promise<Queue> {
    return this.request("POST", `/api/v1/projects/${projectId}/queues`, {
      scope: "project",
      body: {
        ...DEFAULT_QUEUE_SETTINGS,
        concurrency: settings.concurrency ?? DEFAULT_QUEUE_SETTINGS.concurrency,
        maxAttempts: settings.maxAttempts ?? DEFAULT_QUEUE_SETTINGS.maxAttempts,
        timeoutMs: settings.timeoutMs ?? DEFAULT_QUEUE_SETTINGS.timeoutMs,
        name,
      },
    });
  }

  async listQueues(projectId: string): Promise<readonly Queue[]> {
    const page = await this.request<Readonly<{ items: readonly Queue[] }>>(
      "GET",
      `/api/v1/projects/${projectId}/queues`,
      { scope: "project" },
    );

    return page.items;
  }

  pauseQueue(projectId: string, queueId: string): Promise<Queue> {
    return this.request("POST", `/api/v1/projects/${projectId}/queues/${queueId}/pause`, { scope: "project" });
  }

  resumeQueue(projectId: string, queueId: string): Promise<Queue> {
    return this.request("POST", `/api/v1/projects/${projectId}/queues/${queueId}/resume`, { scope: "project" });
  }

  submitJob(projectId: string, input: SubmitJobInput): Promise<Job> {
    return this.request("POST", `/api/v1/projects/${projectId}/jobs`, {
      scope: "project",
      body: {
        type: input.type,
        queue: input.queue,
        payload: input.data,
        ...(input.scheduledAt === undefined ? {} : { scheduledAt: input.scheduledAt }),
        ...(input.priority === undefined ? {} : { options: { priority: input.priority } }),
      },
      headers: input.idempotencyKey === undefined ? undefined : { "idempotency-key": input.idempotencyKey },
    });
  }

  getJob(projectId: string, jobId: string): Promise<JobDetails> {
    return this.request("GET", `/api/v1/projects/${projectId}/jobs/${jobId}`, { scope: "project" });
  }

  listJobs(projectId: string, filter: ListJobsFilter = {}): Promise<JobPage> {
    return this.request("GET", `/api/v1/projects/${projectId}/jobs${toQueryString(filter)}`, { scope: "project" });
  }

  cancelJob(projectId: string, jobId: string): Promise<Readonly<{ id: string; status: string }>> {
    return this.request("POST", `/api/v1/projects/${projectId}/jobs/${jobId}/cancel`, { scope: "project" });
  }

  listJobExecutions(projectId: string, jobId: string): Promise<readonly Execution[]> {
    return this.request("GET", `/api/v1/projects/${projectId}/jobs/${jobId}/executions`, { scope: "project" });
  }

  async listWorkers(projectId: string, status?: string): Promise<readonly Worker[]> {
    const page = await this.request<Readonly<{ items: readonly Worker[] }>>(
      "GET",
      `/api/v1/projects/${projectId}/workers${toQueryString({ status })}`,
      { scope: "project" },
    );

    return page.items;
  }

  drainWorker(projectId: string, workerId: string): Promise<Readonly<{ id: string }>> {
    return this.request("POST", `/api/v1/projects/${projectId}/workers/${workerId}/drain`, { scope: "project" });
  }

  createApiKey(projectId: string, name: string): Promise<IssuedApiKey> {
    return this.request("POST", `/api/v1/projects/${projectId}/api-keys`, { scope: "project", body: { name } });
  }

  async listApiKeys(projectId: string): Promise<readonly ApiKey[]> {
    const page = await this.request<Readonly<{ items: readonly ApiKey[] }>>(
      "GET",
      `/api/v1/projects/${projectId}/api-keys`,
      { scope: "project" },
    );

    return page.items;
  }

  revokeApiKey(projectId: string, keyId: string): Promise<void> {
    return this.request("DELETE", `/api/v1/projects/${projectId}/api-keys/${keyId}`, { scope: "project" });
  }

  issueWorkerKey(projectId: string): Promise<IssuedWorkerKey> {
    return this.request("POST", `/api/v1/projects/${projectId}/worker-key`, { scope: "project" });
  }

  getWorkerKeyStatus(projectId: string): Promise<WorkerKeyStatus> {
    return this.request("GET", `/api/v1/projects/${projectId}/worker-key`, { scope: "project" });
  }

  updateQueue(projectId: string, queueId: string, changes: QueueChanges): Promise<Queue> {
    return this.request("PATCH", `/api/v1/projects/${projectId}/queues/${queueId}`, { scope: "project", body: changes });
  }

  createSchedule(projectId: string, input: CreateScheduleInput): Promise<Schedule> {
    return this.request("POST", `/api/v1/projects/${projectId}/schedules`, {
      scope: "project",
      body: {
        name: input.name,
        queue: input.queue,
        cron: input.cron,
        type: input.type,
        payload: input.data,
        ...(input.timeZone === undefined ? {} : { timeZone: input.timeZone }),
        ...(input.overlapPolicy === undefined ? {} : { overlapPolicy: input.overlapPolicy }),
        ...(input.options === undefined ? {} : { options: input.options }),
      },
    });
  }

  async listSchedules(projectId: string): Promise<readonly Schedule[]> {
    const page = await this.request<Readonly<{ items: readonly Schedule[] }>>(
      "GET",
      `/api/v1/projects/${projectId}/schedules`,
      { scope: "project" },
    );

    return page.items;
  }

  getSchedule(projectId: string, scheduleId: string): Promise<Schedule> {
    return this.request("GET", this.schedulePath(projectId, scheduleId), { scope: "project" });
  }

  updateSchedule(projectId: string, scheduleId: string, changes: ScheduleChanges): Promise<Schedule> {
    return this.request("PATCH", this.schedulePath(projectId, scheduleId), { scope: "project", body: changes });
  }

  setScheduleEnabled(projectId: string, scheduleId: string, enabled: boolean): Promise<Schedule> {
    const action = enabled ? "resume" : "pause";

    return this.request("POST", `${this.schedulePath(projectId, scheduleId)}/${action}`, { scope: "project" });
  }

  deleteSchedule(projectId: string, scheduleId: string): Promise<void> {
    return this.request("DELETE", this.schedulePath(projectId, scheduleId), { scope: "project" });
  }

  async listDeadLetters(filter: DeadLetterFilter = {}): Promise<readonly DeadLetter[]> {
    const page = await this.request<Readonly<{ deadLetters: readonly DeadLetter[] }>>(
      "GET",
      `/api/v1/dead-letters${toQueryString(filter)}`,
      { scope: "admin" },
    );

    return page.deadLetters;
  }

  replayDeadLetter(deadLetterId: string): Promise<DeadLetter> {
    return this.request("POST", `/api/v1/dead-letters/${deadLetterId}/replay`, { scope: "admin" });
  }

  private schedulePath(projectId: string, scheduleId: string): string {
    return `/api/v1/projects/${projectId}/schedules/${scheduleId}`;
  }

  private tokenFor(scope: Scope): string | undefined {
    return scope === "admin"
      ? this.credentials.adminToken
      : this.credentials.apiKey ?? this.credentials.adminToken;
  }

  private async request<Response>(method: string, path: string, { scope, body, headers }: RequestOptions): Promise<Response> {
    const token = this.tokenFor(scope);
    const response = await fetch(`${this.baseUrl}${path}`, {
      method,
      headers: {
        ...(body === undefined ? {} : { "content-type": "application/json" }),
        ...(token === undefined ? {} : { authorization: `Bearer ${token}` }),
        ...headers,
      },
      body: body === undefined ? undefined : JSON.stringify(body),
    });
    const text = await response.text();
    const payload: unknown = text.length === 0 ? undefined : JSON.parse(text);

    if (!response.ok) {
      throw new Error(isApiError(payload) ? `${payload.error.code}: ${payload.error.message}` : `Request failed with ${response.status}`);
    }

    return payload as Response;
  }
}
