import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { readdir, readFile, rm, writeFile } from "node:fs/promises";
import { dirname, join, relative, resolve, sep } from "node:path";
import { fileURLToPath } from "node:url";
import {
  createSourceFile,
  forEachChild,
  isExportDeclaration,
  isImportDeclaration,
  isNamedImports,
  isNamespaceImport,
  isStringLiteral,
  ScriptTarget,
  type Node,
} from "typescript";

const sourceRoot = resolve(dirname(fileURLToPath(import.meta.url)), "../../src");
const fixturePath = join(sourceRoot, "projects", "architecture-invalid-fixture.ts");
const executionDomainFixturePath = join(sourceRoot, "executions", "domain", "architecture-invalid-fixture.ts");
const jobDomainFixturePath = join(sourceRoot, "jobs", "domain", "architecture-invalid-fixture.ts");
const retryPolicyFixturePath = join(
  sourceRoot,
  "jobs",
  "domain",
  "retry-policy.architecture-invalid-fixture.ts",
);
const executionLeaseFixturePath = join(
  sourceRoot,
  "executions",
  "domain",
  "execution-lease.architecture-invalid-fixture.ts",
);
const outboxDomainFixturePath = join(
  sourceRoot,
  "shared",
  "outbox",
  "domain",
  "architecture-invalid-fixture.ts",
);
const workerHandlerFixturePath = resolve(
  dirname(fileURLToPath(import.meta.url)),
  "../../../../examples/basic-worker/src/architecture-invalid-fixture.ts",
);
const executionPlaneSourceRoots = [
  { name: "control-plane", path: sourceRoot },
  { name: "worker", path: resolve(sourceRoot, "../../../packages/worker/src") },
  { name: "worker-handlers", path: resolve(sourceRoot, "../../../examples/basic-worker/src") },
] as const;

type SourceImport = Readonly<{
  specifier: string;
  importedNames: readonly string[];
}>;

const collectSourceFiles = async (directory: string): Promise<string[]> => {
  const entries = await readdir(directory, { withFileTypes: true });
  const files = await Promise.all(
    entries.map((entry) => {
      const path = join(directory, entry.name);

      if (entry.isDirectory()) {
        return collectSourceFiles(path);
      }

      return entry.isFile() && path.endsWith(".ts") ? [path] : [];
    }),
  );

  return files.flat();
};

const collectImports = (source: string, filePath: string): SourceImport[] => {
  const sourceFile = createSourceFile(filePath, source, ScriptTarget.Latest, false);
  const imports: SourceImport[] = [];

  const visit = (node: Node): void => {
    if (isImportDeclaration(node) && isStringLiteral(node.moduleSpecifier)) {
      const importedNames = node.importClause?.namedBindings;

      imports.push({
        specifier: node.moduleSpecifier.text,
        importedNames:
          importedNames && isNamedImports(importedNames)
            ? importedNames.elements.map((element) => element.name.text)
            : importedNames && isNamespaceImport(importedNames)
              ? ["*"]
              : [],
      });
    }

    if (isExportDeclaration(node) && isStringLiteral(node.moduleSpecifier)) {
      imports.push({ specifier: node.moduleSpecifier.text, importedNames: [] });
    }

    forEachChild(node, visit);
  };

  forEachChild(sourceFile, visit);
  return imports;
};

const collectModuleSpecifiers = (source: string, filePath: string): string[] =>
  collectImports(source, filePath).map(({ specifier }) => specifier);

const toProjectPath = (filePath: string): string => relative(sourceRoot, filePath).split(sep).join("/");

const isDomainDependency = (specifier: string): boolean => {
  const packageName = specifier.toLowerCase();

  return (
    packageName === "fastify" ||
    packageName.startsWith("fastify/") ||
    packageName.startsWith("@fastify/") ||
    packageName === "kysely" ||
    packageName.startsWith("kysely/") ||
    packageName === "pg" ||
    packageName.startsWith("pg/") ||
    packageName.includes("postgres") ||
    packageName === "amqplib" ||
    packageName.startsWith("amqplib/")
  );
};

const hasForbiddenTarget = (specifier: string, target: string): boolean =>
  new RegExp(`(?:^|/)${target}/infrastructure(?:/|$)`).test(specifier);

const isFeatureCode = (projectPath: string, feature: string): boolean =>
  projectPath.startsWith(`${feature}/`) && !projectPath.startsWith(`${feature}/infrastructure/`);

const findBoundaryViolations = async (): Promise<string[]> => {
  const files = await collectSourceFiles(sourceRoot);
  const violations: string[] = [];

  for (const filePath of files) {
    const projectPath = toProjectPath(filePath);
    const moduleSpecifiers = collectModuleSpecifiers(await readFile(filePath, "utf8"), filePath);

    for (const specifier of moduleSpecifiers) {
      if (projectPath.includes("/domain/") && isDomainDependency(specifier)) {
        violations.push(`${projectPath} imports forbidden domain dependency ${specifier}`);
      }

      if (isFeatureCode(projectPath, "projects") && hasForbiddenTarget(specifier, "queues")) {
        violations.push(`${projectPath} imports queues infrastructure`);
      }

      if (isFeatureCode(projectPath, "queues") && hasForbiddenTarget(specifier, "jobs")) {
        violations.push(`${projectPath} imports jobs infrastructure`);
      }

      if (isFeatureCode(projectPath, "jobs") && hasForbiddenTarget(specifier, "projects")) {
        violations.push(`${projectPath} imports projects infrastructure`);
      }
    }
  }

  return violations;
};

const isAmqpImport = (specifier: string): boolean =>
  specifier === "amqplib" || specifier.startsWith("amqplib/");

const isRabbitMqImplementationImport = ({ specifier, importedNames }: SourceImport): boolean =>
  isAmqpImport(specifier) ||
  specifier.toLowerCase().includes("rabbitmq") ||
  importedNames.some((name) => name.startsWith("RabbitMq"));

const isPostgresImport = (specifier: string): boolean => {
  const packageName = specifier.toLowerCase();

  return (
    packageName === "pg" ||
    packageName.startsWith("pg/") ||
    packageName.includes("postgres")
  );
};

const isProtocolTransportImport = ({ specifier, importedNames }: SourceImport): boolean => {
  if (specifier === "@jobs-architecture/protocol/message-bus") {
    return true;
  }

  return (
    specifier === "@jobs-architecture/protocol" &&
    (importedNames.includes("*") ||
      importedNames.some((name) => ["MessageAcknowledgement", "MessageBus", "MessageEnvelope", "Subscription"].includes(name)))
  );
};

const isRabbitMqWorkerTransportImport = ({ specifier, importedNames }: SourceImport): boolean =>
  specifier.toLowerCase().includes("rabbitmq") || importedNames.includes("RabbitMqWorkerTransport");

const findExecutionPlaneViolations = async (): Promise<string[]> => {
  const violations: string[] = [];

  for (const root of executionPlaneSourceRoots) {
    for (const filePath of await collectSourceFiles(root.path)) {
      const projectPath = `${root.name}/${relative(root.path, filePath).split(sep).join("/")}`;
      const imports = collectImports(await readFile(filePath, "utf8"), filePath);

      for (const sourceImport of imports) {
        if (
          root.name === "control-plane" &&
          projectPath.includes("/retry-policy") &&
          isRabbitMqImplementationImport(sourceImport)
        ) {
          violations.push(`${projectPath} imports RabbitMQ`);
        }

        if (
          root.name === "control-plane" &&
          projectPath.includes("/executions/domain/") &&
          projectPath.includes("lease") &&
          isPostgresImport(sourceImport.specifier)
        ) {
          violations.push(`${projectPath} imports PostgreSQL`);
        }

        if (
          root.name === "control-plane" &&
          projectPath.includes("/executions/domain/") &&
          isRabbitMqImplementationImport(sourceImport)
        ) {
          violations.push(`${projectPath} imports MessageBus implementation`);
        }

        if (
          root.name === "control-plane" &&
          projectPath.includes("/shared/outbox/") &&
          !projectPath.includes("/infrastructure/") &&
          isAmqpImport(sourceImport.specifier)
        ) {
          violations.push(`${projectPath} imports amqplib`);
        }

        if (root.name === "control-plane" && projectPath.includes("/jobs/domain/") && isProtocolTransportImport(sourceImport)) {
          violations.push(`${projectPath} imports protocol transport ${sourceImport.specifier}`);
        }

        if (root.name === "worker-handlers" && isRabbitMqWorkerTransportImport(sourceImport)) {
          violations.push(`${projectPath} imports RabbitMQ worker transport ${sourceImport.specifier}`);
        }
      }
    }
  }

  return violations;
};

describe("architecture boundaries", () => {
  const temporaryFixtures = [
    fixturePath,
    executionDomainFixturePath,
    jobDomainFixturePath,
    retryPolicyFixturePath,
    executionLeaseFixturePath,
    outboxDomainFixturePath,
    workerHandlerFixturePath,
  ];

  beforeEach(async () => {
    await Promise.all(temporaryFixtures.map((path) => rm(path, { force: true })));
  });

  afterEach(async () => {
    await Promise.all(temporaryFixtures.map((path) => rm(path, { force: true })));
  });

  it("keeps source imports within the defined boundaries", async () => {
    await expect(findBoundaryViolations()).resolves.toEqual([]);
  });

  it("detects a forbidden infrastructure import in a temporary fixture", async () => {
    await writeFile(fixturePath, 'import "../queues/infrastructure/postgres-queue-repository.js";\n');

    await expect(findBoundaryViolations()).resolves.toEqual([
      "projects/architecture-invalid-fixture.ts imports queues infrastructure",
    ]);
  });

  it("keeps the execution plane dependencies behind their allowed boundaries", async () => {
    await expect(findExecutionPlaneViolations()).resolves.toEqual([]);
  });

  it("detects reliability boundary violations in temporary fixtures", async () => {
    await writeFile(
      executionDomainFixturePath,
      'import "../../shared/messaging/rabbitmq-message-bus.js";\n',
    );
    await writeFile(jobDomainFixturePath, 'import type { MessageBus } from "@jobs-architecture/protocol";\n');
    await writeFile(retryPolicyFixturePath, 'import "amqplib";\n');
    await writeFile(executionLeaseFixturePath, 'import "pg";\n');
    await writeFile(outboxDomainFixturePath, 'import "amqplib";\n');
    await writeFile(workerHandlerFixturePath, 'import { RabbitMqWorkerTransport } from "@jobs-architecture/worker";\n');

    await expect(findExecutionPlaneViolations()).resolves.toEqual([
      "control-plane/executions/domain/architecture-invalid-fixture.ts imports MessageBus implementation",
      "control-plane/executions/domain/execution-lease.architecture-invalid-fixture.ts imports PostgreSQL",
      "control-plane/jobs/domain/architecture-invalid-fixture.ts imports protocol transport @jobs-architecture/protocol",
      "control-plane/jobs/domain/retry-policy.architecture-invalid-fixture.ts imports RabbitMQ",
      "control-plane/shared/outbox/domain/architecture-invalid-fixture.ts imports amqplib",
      "worker-handlers/architecture-invalid-fixture.ts imports RabbitMQ worker transport @jobs-architecture/worker",
    ]);

    await Promise.all(
      [
        executionDomainFixturePath,
        jobDomainFixturePath,
        retryPolicyFixturePath,
        executionLeaseFixturePath,
        outboxDomainFixturePath,
        workerHandlerFixturePath,
      ].map((path) => rm(path, { force: true })),
    );

    await expect(findExecutionPlaneViolations()).resolves.toEqual([]);
  });
});
