import { isReplayable, type DeadLetter } from "../domain/dead-letter.js";
import type { DeadLetterRepository } from "./dead-letter-repository.js";

export type DeadLetterRepublication = Readonly<{
  routingKey: string;
  content: Buffer;
  messageType: string | null;
  signature: string | null;
}>;

export type ReplayDeadLetterInput = Readonly<{
  deadLetterRepository: Pick<DeadLetterRepository, "findById" | "markReplayed">;
  republish: (publication: DeadLetterRepublication) => Promise<void>;
  id: string;
  now?: () => Date;
}>;

export type ReplayDeadLetterResult =
  | Readonly<{ ok: true; deadLetter: DeadLetter }>
  | Readonly<{ ok: false; error: "DEAD_LETTER_NOT_FOUND" | "DEAD_LETTER_NOT_REPLAYABLE" }>;

export const replayDeadLetter = async ({
  deadLetterRepository,
  republish,
  id,
  now = () => new Date(),
}: ReplayDeadLetterInput): Promise<ReplayDeadLetterResult> => {
  const deadLetter = await deadLetterRepository.findById(id);

  if (!deadLetter) {
    return { ok: false, error: "DEAD_LETTER_NOT_FOUND" };
  }

  if (!isReplayable(deadLetter)) {
    return { ok: false, error: "DEAD_LETTER_NOT_REPLAYABLE" };
  }

  await republish({
    routingKey: deadLetter.routingKey,
    content: Buffer.from(deadLetter.body),
    messageType: deadLetter.messageType,
    signature: deadLetter.signature,
  });
  const replayed = await deadLetterRepository.markReplayed(id, now().toISOString());

  return replayed ? { ok: true, deadLetter: replayed } : { ok: false, error: "DEAD_LETTER_NOT_FOUND" };
};
