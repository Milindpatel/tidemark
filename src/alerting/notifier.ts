import type { Alert } from './store.js';

export interface Notification {
  status: 'firing' | 'resolved';
  alerts: Alert[];
}

export interface Notifier {
  send(n: Notification): void;
  /** Resolves once queued deliveries have finished (used on shutdown and in tests). */
  drain(): Promise<void>;
}

export class MemoryNotifier implements Notifier {
  readonly sent: Notification[] = [];
  send(n: Notification): void {
    this.sent.push(n);
  }
  async drain(): Promise<void> {}
}

export interface WebhookOptions {
  url: string;
  timeoutMs?: number;
  retries?: number;
  backoffMs?: number;
  onError?: (err: Error) => void;
  onDelivered?: () => void;
}

/**
 * Alertmanager-style webhook. Deliveries are queued and sent sequentially so
 * notifications arrive in evaluation order; transient failures retry with
 * exponential backoff and never block rule evaluation.
 */
export class WebhookNotifier implements Notifier {
  private chain: Promise<void> = Promise.resolve();
  constructor(private readonly opts: WebhookOptions) {}

  send(n: Notification): void {
    this.chain = this.chain.then(() => this.deliver(n));
  }

  drain(): Promise<void> {
    return this.chain;
  }

  private async deliver(n: Notification): Promise<void> {
    const retries = this.opts.retries ?? 3;
    const body = JSON.stringify({
      version: '1',
      status: n.status,
      alerts: n.alerts.map((a) => ({
        status: n.status,
        labels: a.labels,
        annotations: a.annotations,
        startsAt: new Date(a.activeAt).toISOString(),
        endsAt: a.resolvedAt ? new Date(a.resolvedAt).toISOString() : null,
        value: a.value,
        fingerprint: a.fingerprint,
      })),
    });
    for (let attempt = 0; attempt <= retries; attempt++) {
      try {
        const res = await fetch(this.opts.url, {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body,
          signal: AbortSignal.timeout(this.opts.timeoutMs ?? 5000),
        });
        if (res.ok) {
          this.opts.onDelivered?.();
          return;
        }
        if (res.status < 500 && res.status !== 429)
          throw new Error(`webhook rejected with HTTP ${res.status}`);
        throw Object.assign(new Error(`webhook returned HTTP ${res.status}`), { retryable: true });
      } catch (err) {
        const e = err as Error & { retryable?: boolean };
        const retryable = e.retryable || e.name === 'TimeoutError' || e.name === 'TypeError';
        if (!retryable || attempt === retries) {
          this.opts.onError?.(e);
          return;
        }
        await new Promise((r) => setTimeout(r, (this.opts.backoffMs ?? 500) * 2 ** attempt));
      }
    }
  }
}
