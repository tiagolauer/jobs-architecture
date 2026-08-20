import { z } from "zod";

export const messageEnvelopeSchema = <TPayload extends z.ZodType>(payloadSchema: TPayload) =>
  z.object({
    messageId: z.string().min(1),
    messageType: z.string().min(1),
    version: z.literal(1),
    occurredAt: z.string().datetime({ offset: true }),
    correlationId: z.string().min(1),
    payload: payloadSchema,
  }).strict();

export const unknownMessageEnvelopeSchema = messageEnvelopeSchema(z.unknown());

export const isSupportedMessageVersion = (value: unknown): value is 1 => value === 1;
