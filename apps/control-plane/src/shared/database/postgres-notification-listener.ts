import { Client, type Notification } from "pg";
import { NOTIFICATION_CHANNELS, type NotificationChannel } from "./notification-channels.js";

const DEFAULT_RECONNECT_DELAY_MS = 1_000;

export type NotificationHandlers = Readonly<Record<NotificationChannel, () => void>>;

export type PostgresNotificationListenerInput = Readonly<{
  connectionString: string;
  handlers: NotificationHandlers;
  reconnectDelayMs?: number;
}>;

const isNotificationChannel = (channel: string): channel is NotificationChannel =>
  NOTIFICATION_CHANNELS.some((known) => known === channel);

const reportWarning = (error: unknown): void => {
  process.emitWarning(error instanceof Error ? error : new Error(String(error)));
};

export class PostgresNotificationListener {
  private client: Client | undefined;
  private reconnectTimer: ReturnType<typeof setTimeout> | undefined;
  private started = false;
  private closed = false;

  constructor(private readonly input: PostgresNotificationListenerInput) {}

  start(): void {
    if (this.started || this.closed) {
      return;
    }

    this.started = true;
    void this.connect();
  }

  async close(): Promise<void> {
    this.closed = true;
    clearTimeout(this.reconnectTimer);
    this.reconnectTimer = undefined;
    const client = this.client;
    this.client = undefined;
    await client?.end().catch(reportWarning);
  }

  private async connect(): Promise<void> {
    const client = new Client({ connectionString: this.input.connectionString });
    client.on("error", (error) => {
      reportWarning(error);
      this.handleDisconnect(client);
    });
    client.on("end", () => this.handleDisconnect(client));
    client.on("notification", (notification) => this.dispatch(notification));
    this.client = client;

    try {
      await client.connect();
      await Promise.all(NOTIFICATION_CHANNELS.map((channel) => client.query(`LISTEN ${channel}`)));
    } catch (error: unknown) {
      reportWarning(error);
      this.handleDisconnect(client);
      return;
    }

    if (this.closed) {
      await client.end().catch(reportWarning);
      return;
    }

    NOTIFICATION_CHANNELS.forEach((channel) => this.input.handlers[channel]());
  }

  private dispatch({ channel }: Notification): void {
    if (isNotificationChannel(channel)) {
      this.input.handlers[channel]();
    }
  }

  private handleDisconnect(client: Client): void {
    if (this.client !== client || this.closed) {
      return;
    }

    this.client = undefined;
    void client.end().catch(reportWarning);
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = undefined;
      void this.connect();
    }, this.input.reconnectDelayMs ?? DEFAULT_RECONNECT_DELAY_MS);
    this.reconnectTimer.unref();
  }
}
