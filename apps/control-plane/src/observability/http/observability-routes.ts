import type { FastifyInstance } from "fastify";
import { sendError } from "../../shared/http/error-handler.js";
import { runReadinessChecks, type ReadinessCheck } from "../application/platform-state.js";
import type { PrometheusMetrics } from "../infrastructure/prometheus-metrics.js";

export type ObservabilityConfig = Readonly<{
  metrics?: PrometheusMetrics;
  readinessChecks?: readonly ReadinessCheck[];
}>;

const QUIET_ROUTE_LOG_LEVEL = "warn";
const UNMATCHED_ROUTE = "unmatched";
const MILLISECONDS_PER_SECOND = 1_000;

export const registerObservabilityRoutes = (
  app: FastifyInstance,
  { metrics, readinessChecks = [] }: ObservabilityConfig,
): void => {
  app.get("/health/ready", { logLevel: QUIET_ROUTE_LOG_LEVEL }, async (request, reply) => {
    const report = await runReadinessChecks(readinessChecks);

    if (!report.ready) {
      request.log.warn({ checks: report.checks }, "Readiness check failed");

      return reply.code(503).send({ status: "unavailable", checks: report.checks });
    }

    return { status: "ok", checks: report.checks };
  });

  if (!metrics) {
    return;
  }

  app.addHook("onResponse", async (request, reply) => {
    metrics.observeHttpRequest({
      method: request.method,
      route: request.routeOptions.url ?? UNMATCHED_ROUTE,
      statusCode: reply.statusCode,
      durationSeconds: reply.elapsedTime / MILLISECONDS_PER_SECOND,
    });
  });

  app.get("/metrics", { logLevel: QUIET_ROUTE_LOG_LEVEL }, async (request, reply) => {
    try {
      const rendered = await metrics.render();

      return await reply.header("content-type", rendered.contentType).send(rendered.body);
    } catch (error) {
      request.log.error(error, "Metrics collection failed");

      return sendError(request, reply, 503, "NOT_READY");
    }
  });
};
