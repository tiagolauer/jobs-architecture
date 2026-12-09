import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createTestPostgres, isDockerAvailable } from "@jobs-architecture/testing";
import { buildApp } from "../../src/app.js";
import { JobStatus } from "../../src/jobs/domain/job-status.js";
import { PostgresJobRepository } from "../../src/jobs/infrastructure/postgres-job-repository.js";
import { controlPlaneMigrations } from "../../src/migrations.js";
import { createProject } from "../../src/projects/domain/project.js";
import { PostgresProjectRepository } from "../../src/projects/infrastructure/postgres-project-repository.js";
import { createQueueLookup } from "../../src/queues/application/queue-lookup.js";
import { createQueue } from "../../src/queues/domain/queue.js";
import { PostgresQueueRepository } from "../../src/queues/infrastructure/postgres-queue-repository.js";
import { ScheduleCoordinator } from "../../src/schedules/application/schedule-coordinator.js";
import { PostgresScheduleRepository } from "../../src/schedules/infrastructure/postgres-schedule-repository.js";
import { createDatabase } from "../../src/shared/database/factory.js";
import { migrate } from "../../src/shared/database/migrate.js";
import type { Database } from "../../src/shared/database/types.js";

const TEST_TIMEOUT = 120_000;
const FIVE_MINUTES_MS = 300_000;
const describeDocker = isDockerAvailable() ? describe : describe.skip;

type ScheduleResponse = Readonly<{
  id: string;
  name: string;
  queue: string;
  cron: string;
  enabled: boolean;
  nextRunAt: string | null;
  lastRunAt: string | null;
}>;

describeDocker("recurring schedules", () => {
  let database: Database | undefined;
  let postgres: Awaited<ReturnType<typeof createTestPostgres>> | undefined;
  let app: ReturnType<typeof buildApp>;
  let jobRepository: PostgresJobRepository;
  let queueRepository: PostgresQueueRepository;
  let scheduleRepository: PostgresScheduleRepository;
  let projectId: string;
  let otherProjectId: string;

  beforeAll(async () => {
    postgres = await createTestPostgres();
    database = createDatabase({ connectionString: postgres.connectionString });
    await migrate(database, controlPlaneMigrations);
    const projectRepository = new PostgresProjectRepository(database);
    queueRepository = new PostgresQueueRepository(database);
    jobRepository = new PostgresJobRepository(database);
    scheduleRepository = new PostgresScheduleRepository(database);
    const project = createProject({ slug: "schedules" });
    const otherProject = createProject({ slug: "schedules-other" });
    projectId = project.id;
    otherProjectId = otherProject.id;
    await projectRepository.create(project);
    await projectRepository.create(otherProject);
    await queueRepository.create(createQueue({
      projectId,
      name: "reports",
      concurrency: 1,
      maxAttempts: 3,
      timeoutMs: 1_000,
      retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
      enabled: true,
    }));
    app = buildApp({ projectRepository, queueRepository, jobRepository, scheduleRepository });
  }, TEST_TIMEOUT);

  afterAll(async () => {
    await app?.close();
    await database?.end();
    await postgres?.stop();
  }, TEST_TIMEOUT);

  const coordinatorAt = (now: Date): ScheduleCoordinator => new ScheduleCoordinator({
    scheduleRepository,
    jobRepository,
    queueLookup: createQueueLookup(queueRepository),
    clock: () => now,
  });

  const createSchedule = (body: Record<string, unknown>, project = projectId) => app.inject({
    method: "POST",
    url: `/api/v1/projects/${project}/schedules`,
    payload: { name: "nightly", queue: "reports", cron: "*/5 * * * *", type: "report.build", payload: { kind: "daily" }, ...body },
  });

  const jobsOf = () => jobRepository.list({ projectId, limit: 50 });

  it("validates the definition and keeps names unique inside a project", async () => {
    const created = await createSchedule({ options: { priority: 7, maxAttempts: 2 } });
    const schedule = created.json<ScheduleResponse>();

    expect(created.statusCode).toBe(201);
    expect(schedule).toMatchObject({ name: "nightly", queue: "reports", cron: "*/5 * * * *", enabled: true, lastRunAt: null });
    expect(Date.parse(schedule.nextRunAt!) % FIVE_MINUTES_MS).toBe(0);
    expect(Date.parse(schedule.nextRunAt!)).toBeGreaterThan(Date.now());
    await expect(createSchedule({})).resolves.toMatchObject({ statusCode: 409 });
    expect((await createSchedule({ name: "broken", cron: "61 * * * *" })).json())
      .toMatchObject({ error: { code: "INVALID_CRON_EXPRESSION" } });
    expect((await createSchedule({ name: "nowhere", queue: "missing" })).json())
      .toMatchObject({ error: { code: "QUEUE_NOT_FOUND" } });
    await expect(createSchedule({ name: "  " })).resolves.toMatchObject({ statusCode: 400 });
    await expect(createSchedule({ name: "bad-options", options: { priority: 101 } }))
      .resolves.toMatchObject({ statusCode: 400 });

    const listed = await app.inject({ method: "GET", url: `/api/v1/projects/${projectId}/schedules` });
    const foreign = await app.inject({
      method: "GET",
      url: `/api/v1/projects/${otherProjectId}/schedules/${schedule.id}`,
    });

    expect(listed.json<{ items: readonly ScheduleResponse[] }>().items.map(({ id }) => id)).toEqual([schedule.id]);
    expect(foreign.statusCode).toBe(404);
  }, TEST_TIMEOUT);

  it("creates one job per due run, even when the same run is processed twice", async () => {
    const [schedule] = await scheduleRepository.listByProject(projectId);
    const dueAt = new Date(Date.parse(schedule!.nextRunAt) + 1_000);

    await expect(coordinatorAt(new Date(Date.parse(schedule!.nextRunAt) - 1_000)).runOnce()).resolves.toBe(0);
    await expect(coordinatorAt(dueAt).runOnce()).resolves.toBe(1);
    await expect(coordinatorAt(dueAt).runOnce()).resolves.toBe(0);

    const advanced = await scheduleRepository.findById(projectId, schedule!.id);
    expect(advanced).toMatchObject({
      lastRunAt: dueAt.toISOString(),
      nextRunAt: new Date(Date.parse(schedule!.nextRunAt) + FIVE_MINUTES_MS).toISOString(),
    });
    await expect(jobsOf()).resolves.toEqual([
      expect.objectContaining({
        type: "report.build",
        status: JobStatus.PENDING,
        payload: { kind: "daily" },
        options: { priority: 7, maxAttempts: 2 },
      }),
    ]);

    await database!.query("UPDATE job_schedules SET next_run_at = $2 WHERE id = $1", [schedule!.id, schedule!.nextRunAt]);
    await expect(coordinatorAt(dueAt).runOnce()).resolves.toBe(0);
    await expect(jobsOf()).resolves.toHaveLength(1);
    await expect(scheduleRepository.findById(projectId, schedule!.id)).resolves.toMatchObject({
      nextRunAt: advanced!.nextRunAt,
    });
  }, TEST_TIMEOUT);

  it("fires once after a long outage instead of once per missed run", async () => {
    const [schedule] = await scheduleRepository.listByProject(projectId);
    const afterOutage = new Date(Date.parse(schedule!.nextRunAt) + 3 * FIVE_MINUTES_MS + 1_000);

    await expect(coordinatorAt(afterOutage).runOnce()).resolves.toBe(1);
    await expect(coordinatorAt(afterOutage).runOnce()).resolves.toBe(0);

    await expect(jobsOf()).resolves.toHaveLength(2);
    await expect(scheduleRepository.findById(projectId, schedule!.id)).resolves.toMatchObject({
      nextRunAt: new Date(Date.parse(schedule!.nextRunAt) + 4 * FIVE_MINUTES_MS).toISOString(),
    });
  }, TEST_TIMEOUT);

  it("stops firing while paused and starts from the present when resumed", async () => {
    const [schedule] = await scheduleRepository.listByProject(projectId);
    const url = `/api/v1/projects/${projectId}/schedules/${schedule!.id}`;
    const farFuture = new Date(Date.now() + 365 * 86_400_000);

    const paused = await app.inject({ method: "POST", url: `${url}/pause` });
    expect(paused.json<ScheduleResponse>()).toMatchObject({ enabled: false, nextRunAt: null });
    await expect(coordinatorAt(farFuture).runOnce()).resolves.toBe(0);

    const resumed = await app.inject({ method: "POST", url: `${url}/resume` });
    const nextRunAt = Date.parse(resumed.json<ScheduleResponse>().nextRunAt!);
    expect(resumed.json<ScheduleResponse>()).toMatchObject({ enabled: true });
    expect(nextRunAt).toBeGreaterThan(Date.now());
    expect(nextRunAt).toBeLessThanOrEqual(Date.now() + FIVE_MINUTES_MS);

    await expect(app.inject({ method: "DELETE", url })).resolves.toMatchObject({ statusCode: 204 });
    await expect(app.inject({ method: "GET", url })).resolves.toMatchObject({ statusCode: 404 });
    await expect(app.inject({ method: "DELETE", url })).resolves.toMatchObject({ statusCode: 404 });
    await expect(jobsOf()).resolves.toHaveLength(2);
  }, TEST_TIMEOUT);

  it("advances a schedule whose due time was written with more precision than the application reads", async () => {
    const created = await createSchedule({ name: "precise" });
    const schedule = created.json<ScheduleResponse>();
    const jobsBefore = (await jobsOf()).length;
    await database!.query(
      "UPDATE job_schedules SET next_run_at = '2026-12-09 12:00:00.123456+00' WHERE id = $1",
      [schedule.id],
    );
    const stored = await scheduleRepository.findById(projectId, schedule.id);
    const dueAt = new Date("2026-12-09T12:00:30.000Z");

    expect(stored?.nextRunAt).toBe("2026-12-09T12:00:00.123Z");
    await expect(coordinatorAt(dueAt).runOnce()).resolves.toBe(1);
    await expect(coordinatorAt(dueAt).runOnce()).resolves.toBe(0);
    await expect(scheduleRepository.findById(projectId, schedule.id)).resolves.toMatchObject({
      lastRunAt: dueAt.toISOString(),
      nextRunAt: "2026-12-09T12:05:00.000Z",
    });
    await expect(jobsOf()).resolves.toHaveLength(jobsBefore + 1);
  }, TEST_TIMEOUT);

  it("evaluates the cron in the schedule's time zone and refuses an unknown zone", async () => {
    const created = await createSchedule({ name: "sao-paulo-midnight", cron: "0 0 * * *", timeZone: "America/Sao_Paulo" });
    const schedule = created.json<ScheduleResponse & { timeZone: string }>();

    expect(created.statusCode).toBe(201);
    expect(schedule.timeZone).toBe("America/Sao_Paulo");
    expect(new Date(schedule.nextRunAt!).getUTCHours()).toBe(3);
    expect((await createSchedule({ name: "nowhere-zone", timeZone: "Mars/Olympus_Mons" })).json())
      .toMatchObject({ error: { code: "INVALID_TIME_ZONE" } });
  }, TEST_TIMEOUT);

  it("edits a schedule in place and recomputes the next run only when the timing changes", async () => {
    const created = await createSchedule({ name: "editable", cron: "0 6 * * *" });
    const schedule = created.json<ScheduleResponse>();
    const url = `/api/v1/projects/${projectId}/schedules/${schedule.id}`;

    const renamed = await app.inject({ method: "PATCH", url, payload: { name: "edited", payload: { kind: "weekly" } } });
    expect(renamed.statusCode).toBe(200);
    expect(renamed.json()).toMatchObject({ id: schedule.id, name: "edited", payload: { kind: "weekly" }, nextRunAt: schedule.nextRunAt });

    const retimed = await app.inject({ method: "PATCH", url, payload: { cron: "0 6 * * *", timeZone: "Asia/Tokyo" } });
    expect(retimed.statusCode).toBe(200);
    expect(new Date(retimed.json<ScheduleResponse>().nextRunAt!).getUTCHours()).toBe(21);

    await expect(app.inject({ method: "PATCH", url, payload: { name: "precise" } })).resolves.toMatchObject({ statusCode: 409 });
    expect((await app.inject({ method: "PATCH", url, payload: { queue: "missing" } })).json())
      .toMatchObject({ error: { code: "QUEUE_NOT_FOUND" } });
    expect((await app.inject({ method: "PATCH", url, payload: { cron: "0 0 31 2 *" } })).json())
      .toMatchObject({ error: { code: "INVALID_CRON_EXPRESSION" } });
    await expect(app.inject({ method: "PATCH", url, payload: {} })).resolves.toMatchObject({ statusCode: 400 });
    await expect(app.inject({
      method: "PATCH",
      url: `/api/v1/projects/${otherProjectId}/schedules/${schedule.id}`,
      payload: { name: "stolen" },
    })).resolves.toMatchObject({ statusCode: 404 });
    await expect(scheduleRepository.findById(projectId, schedule.id)).resolves.toMatchObject({ name: "edited" });
  }, TEST_TIMEOUT);

  it("skips a run while the job of the previous run is still active when overlap is not allowed", async () => {
    const created = await createSchedule({ name: "exclusive", cron: "*/5 * * * *", overlapPolicy: "skip" });
    const schedule = created.json<ScheduleResponse & { overlapPolicy: string }>();
    const firstDue = new Date(Date.parse(schedule.nextRunAt!) + 1_000);
    const secondDue = new Date(firstDue.getTime() + FIVE_MINUTES_MS);
    const thirdDue = new Date(secondDue.getTime() + FIVE_MINUTES_MS);
    const ownJobs = async () => (await jobsOf()).filter(({ type }) => type === "report.build");
    const jobsBefore = (await ownJobs()).length;
    await database!.query("UPDATE job_schedules SET enabled = false WHERE project_id = $1 AND id <> $2", [projectId, schedule.id]);

    expect(schedule.overlapPolicy).toBe("skip");
    await expect(coordinatorAt(firstDue).runOnce()).resolves.toBe(1);
    const fired = await scheduleRepository.findById(projectId, schedule.id);
    expect(fired?.lastJobId).toMatch(/^job_/);

    await expect(coordinatorAt(secondDue).runOnce()).resolves.toBe(0);
    await expect(scheduleRepository.findById(projectId, schedule.id)).resolves.toMatchObject({
      lastJobId: fired?.lastJobId,
      lastSkippedAt: secondDue.toISOString(),
    });
    await expect(ownJobs()).resolves.toHaveLength(jobsBefore + 1);

    await database!.query("UPDATE jobs_jobs SET status = 'succeeded' WHERE id = $1", [fired?.lastJobId]);
    await expect(coordinatorAt(thirdDue).runOnce()).resolves.toBe(1);
    await expect(ownJobs()).resolves.toHaveLength(jobsBefore + 2);
  }, TEST_TIMEOUT);
});
