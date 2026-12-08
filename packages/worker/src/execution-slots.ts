export class ExecutionSlots {
  private held = 0;
  private readonly waiters: Array<(acquired: boolean) => void> = [];

  constructor(private readonly limit: number) {
    if (!(limit >= 1)) {
      throw new RangeError("Worker concurrency must be at least 1");
    }
  }

  acquire(): Promise<boolean> {
    if (this.held < this.limit) {
      this.held += 1;
      return Promise.resolve(true);
    }

    return new Promise((resolve) => {
      this.waiters.push(resolve);
    });
  }

  release(): void {
    const next = this.waiters.shift();

    if (next) {
      next(true);
      return;
    }

    this.held -= 1;
  }

  rejectWaiters(): void {
    for (const waiter of this.waiters.splice(0)) {
      waiter(false);
    }
  }
}
