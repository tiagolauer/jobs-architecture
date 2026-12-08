import {
  failUndeliverableExecution,
  readUndeliverableExecutionRequest,
  type FailUndeliverableExecutionInput,
} from "../../executions/application/fail-undeliverable-execution.js";
import type { DeadLetterDelivery } from "../../shared/messaging/dead-letter-delivery.js";
import type { OutboxService } from "../../shared/outbox/application/outbox-service.js";
import { createDeadLetter } from "../domain/dead-letter.js";
import type { DeadLetterRepository } from "./dead-letter-repository.js";

type ExecutionFailureDependencies = Pick<
  FailUndeliverableExecutionInput,
  "executionRepository" | "jobRepository" | "jobEventRepository" | "queueLookup"
>;

export type HandleDeadLetterInput = ExecutionFailureDependencies & Readonly<{
  deadLetterRepository: DeadLetterRepository;
  outboxService: OutboxService;
  delivery: DeadLetterDelivery;
  now?: () => Date;
}>;

export const handleDeadLetter = async ({
  deadLetterRepository,
  outboxService,
  delivery,
  now = () => new Date(),
  ...executionFailureDependencies
}: HandleDeadLetterInput): Promise<void> => {
  const receivedAt = now();
  const undeliverableRequest = readUndeliverableExecutionRequest(delivery);

  await outboxService.transaction(async (database) => {
    await deadLetterRepository.add(createDeadLetter(delivery, receivedAt), database);

    if (undeliverableRequest) {
      await failUndeliverableExecution({
        ...executionFailureDependencies,
        ...undeliverableRequest,
        database,
        now: () => receivedAt,
      });
    }
  });
};
