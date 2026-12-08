export type RetentionTarget = Readonly<{
  name: string;
  retentionMs: number;
  deleteExpired: (cutoff: Date, limit: number) => Promise<number>;
}>;

export type RetentionSweepResult = Readonly<Record<string, number>>;

export type RetentionSweeperInput = Readonly<{
  targets: readonly RetentionTarget[];
  sweepIntervalMs?: number;
  batchSize?: number;
  maxBatchesPerTarget?: number;
  clock?: () => Date;
  onSweep?: (result: RetentionSweepResult) => void;
}>;

const DEFAULT_SWEEP_INTERVAL_MS = 3_600_000;
const DEFAULT_BATCH_SIZE = 1_000;
const DEFAULT_MAX_BATCHES_PER_TARGET = 100;

export class RetentionSweeper {
  private readonly sweepIntervalMs: number;
  private readonly batchSize: number;
  private readonly maxBatchesPerTarget: number;
  private readonly clock: () => Date;
  private interval: ReturnType<typeof setInterval> | undefined;
  private activeRun: Promise<RetentionSweepResult | undefined> | undefined;

  constructor(private readonly input: RetentionSweeperInput) {
    if (input.targets.some(({ retentionMs }) => !(retentionMs > 0))) {
      throw new RangeError("Retention must be greater than zero");
    }

    this.sweepIntervalMs = input.sweepIntervalMs ?? DEFAULT_SWEEP_INTERVAL_MS;
    this.batchSize = input.batchSize ?? DEFAULT_BATCH_SIZE;
    this.maxBatchesPerTarget = input.maxBatchesPerTarget ?? DEFAULT_MAX_BATCHES_PER_TARGET;
    this.clock = input.clock ?? (() => new Date());
  }

  async runOnce(): Promise<RetentionSweepResult> {
    const now = this.clock().getTime();
    const result: Record<string, number> = {};

    for (const target of this.input.targets) {
      result[target.name] = await this.sweepTarget(target, new Date(now - target.retentionMs));
    }

    this.input.onSweep?.(result);

    return result;
  }

  start(): void {
    if (this.interval) {
      return;
    }

    this.scheduleRun();
    this.interval = setInterval(() => this.scheduleRun(), this.sweepIntervalMs);
  }

  async stop(): Promise<void> {
    if (this.interval) {
      clearInterval(this.interval);
      this.interval = undefined;
    }

    await this.activeRun;
  }

  private async sweepTarget(target: RetentionTarget, cutoff: Date): Promise<number> {
    let deleted = 0;

    for (let batch = 0; batch < this.maxBatchesPerTarget; batch += 1) {
      const deletedInBatch = await target.deleteExpired(cutoff, this.batchSize);
      deleted += deletedInBatch;

      if (deletedInBatch < this.batchSize) {
        break;
      }
    }

    return deleted;
  }

  private scheduleRun(): void {
    if (this.activeRun) {
      return;
    }

    const run = this.runOnce().catch((error: unknown) => {
      process.emitWarning(error instanceof Error ? error : new Error(String(error)));

      return undefined;
    });
    this.activeRun = run;
    void run.finally(() => {
      if (this.activeRun === run) {
        this.activeRun = undefined;
      }
    });
  }
}
