import { GenericContainer } from "testcontainers";

const RABBITMQ_PORT = 5672;

export type TestRabbitMq = Readonly<{
  connectionString: string;
  startBroker: () => Promise<void>;
  stopBroker: () => Promise<void>;
  stop: () => Promise<void>;
}>;

export const createTestRabbitMq = async (): Promise<TestRabbitMq> => {
  const container = await new GenericContainer("rabbitmq:4-management")
    .withEnvironment({
      RABBITMQ_DEFAULT_PASS: "test",
      RABBITMQ_DEFAULT_USER: "test",
    })
    .withExposedPorts(RABBITMQ_PORT)
    .start();

  return {
    connectionString: `amqp://test:test@${container.getHost()}:${container.getMappedPort(RABBITMQ_PORT)}`,
    startBroker: async () => {
      const result = await container.exec(["rabbitmqctl", "start_app"]);
      if (result.exitCode !== 0) {
        throw new Error(result.stderr);
      }
    },
    stopBroker: async () => {
      const result = await container.exec(["rabbitmqctl", "stop_app"]);
      if (result.exitCode !== 0) {
        throw new Error(result.stderr);
      }
    },
    stop: async () => {
      await container.stop();
    },
  };
};
