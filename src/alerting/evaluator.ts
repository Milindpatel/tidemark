import { dropName, fingerprint, METRIC_NAME } from '../labels.js';
import type { QueryEngine } from '../query/engine.js';
import type { Sample } from '../tsdb/tsdb.js';
import type { Notifier } from './notifier.js';
import { renderTemplate, type AlertRule, type RuleGroup } from './rules.js';
import type { Alert, AlertStore } from './store.js';

export interface RuleHealth {
  health: 'unknown' | 'ok' | 'err';
  lastError: string | null;
  lastEvalAt: number | null;
  evalDurationMs: number;
}

export interface EvaluatorOptions {
  engine: QueryEngine;
  groups: RuleGroup[];
  store: AlertStore;
  notifier: Notifier;
  defaultIntervalMs?: number;
  /** Re-send still-firing alerts this often. */
  repeatIntervalMs?: number;
  /** Resolved alerts stay visible this long before being forgotten. */
  resolvedRetentionMs?: number;
  /** Restored pending/firing state older than this is discarded on startup. */
  outageToleranceMs?: number;
  /** Sink for the synthetic ALERTS{alertname,alertstate} series. */
  record?: (samples: Sample[]) => Promise<unknown>;
  now?: () => number;
  onError?: (err: Error) => void;
}

const key = (rule: string, fp: string) => `${rule}\u0000${fp}`;

/**
 * Evaluates alerting rules and drives each alert through
 * inactive -> pending -> firing -> resolved, Prometheus-style:
 *
 *  - an alert becomes pending the first time its expression returns the series,
 *    and fires once it has stayed active for the rule's `for` duration;
 *  - a pending alert that disappears is dropped silently;
 *  - a firing alert that disappears resolves (after `keep_firing_for`, if set);
 *  - state is persisted after every evaluation so restarts do not reset timers.
 */
export class RuleEvaluator {
  private readonly active = new Map<string, Alert>();
  private readonly lastSent = new Map<string, number>();
  private readonly health = new Map<string, RuleHealth>();
  private timers: NodeJS.Timeout[] = [];
  private running = new Set<string>();
  private readonly opts: Required<Omit<EvaluatorOptions, 'record' | 'onError'>> &
    Pick<EvaluatorOptions, 'record' | 'onError'>;

  constructor(options: EvaluatorOptions) {
    this.opts = {
      defaultIntervalMs: 15_000,
      repeatIntervalMs: 60 * 60_000,
      resolvedRetentionMs: 15 * 60_000,
      outageToleranceMs: 60 * 60_000,
      now: Date.now,
      ...options,
    };
    for (const g of this.opts.groups)
      for (const r of g.rules) this.health.set(this.ruleId(r), this.blankHealth());
  }

  private blankHealth(): RuleHealth {
    return { health: 'unknown', lastError: null, lastEvalAt: null, evalDurationMs: 0 };
  }

  private ruleId(r: AlertRule): string {
    return `${r.group}/${r.name}`;
  }

  /** Restores persisted alert state. Call once before the first evaluation. */
  async restore(now = this.opts.now()): Promise<{ restored: number; discarded: number }> {
    const known = new Set(this.opts.groups.flatMap((g) => g.rules.map((r) => this.ruleId(r))));
    let restored = 0;
    const discard: Alert[] = [];
    for (const a of await this.opts.store.load()) {
      const stale = a.state !== 'resolved' && now - a.lastEvalAt > this.opts.outageToleranceMs;
      if (!known.has(a.rule) || stale) {
        discard.push(a);
        continue;
      }
      this.active.set(key(a.rule, a.fingerprint), a);
      if (a.state === 'firing') this.lastSent.set(key(a.rule, a.fingerprint), a.lastEvalAt);
      restored++;
    }
    await this.opts.store.remove(discard);
    return { restored, discarded: discard.length };
  }

  async evaluateGroup(group: RuleGroup, now = this.opts.now()): Promise<void> {
    if (this.running.has(group.name)) return; // never overlap evaluations of one group
    this.running.add(group.name);
    try {
      const changed: Alert[] = [];
      const removed: Alert[] = [];
      const firing: Alert[] = [];
      const resolved: Alert[] = [];
      for (const rule of group.rules) {
        await this.evaluateRule(rule, now, { changed, removed, firing, resolved });
      }
      for (const [k, a] of this.active) {
        if (a.state === 'firing' && !firing.includes(a)) {
          const last = this.lastSent.get(k) ?? 0;
          if (now - last >= this.opts.repeatIntervalMs) firing.push(a);
        }
      }
      await this.opts.store.upsert(changed);
      await this.opts.store.remove(removed);
      if (firing.length > 0) {
        for (const a of firing) this.lastSent.set(key(a.rule, a.fingerprint), now);
        this.opts.notifier.send({ status: 'firing', alerts: firing.map((a) => ({ ...a })) });
      }
      if (resolved.length > 0) {
        for (const a of resolved) this.lastSent.delete(key(a.rule, a.fingerprint));
        this.opts.notifier.send({ status: 'resolved', alerts: resolved.map((a) => ({ ...a })) });
      }
      if (this.opts.record) {
        const samples: Sample[] = [];
        for (const a of this.active.values()) {
          if (a.state === 'resolved' || !group.rules.some((r) => this.ruleId(r) === a.rule)) continue;
          samples.push({
            labels: { ...a.labels, [METRIC_NAME]: 'ALERTS', alertstate: a.state },
            t: now,
            v: 1,
          });
        }
        if (samples.length > 0) await this.opts.record(samples);
      }
    } finally {
      this.running.delete(group.name);
    }
  }

  private async evaluateRule(
    rule: AlertRule,
    now: number,
    acc: { changed: Alert[]; removed: Alert[]; firing: Alert[]; resolved: Alert[] },
  ): Promise<void> {
    const id = this.ruleId(rule);
    const started = performance.now();
    const h = this.health.get(id) ?? this.blankHealth();
    let samples: Array<{ labels: Record<string, string>; v: number }>;
    try {
      const res = await this.opts.engine.instant(rule.ast, now);
      samples = res.resultType === 'vector' ? res.result : [];
      h.health = 'ok';
      h.lastError = null;
    } catch (err) {
      h.health = 'err';
      h.lastError = (err as Error).message;
      h.lastEvalAt = now;
      this.health.set(id, h);
      this.opts.onError?.(err as Error);
      return; // keep existing state untouched when the query itself fails
    }
    h.lastEvalAt = now;
    h.evalDurationMs = performance.now() - started;
    this.health.set(id, h);

    const seen = new Set<string>();
    for (const s of samples) {
      const labels = { ...dropName(s.labels), ...rule.labels, alertname: rule.name };
      const fp = fingerprint(labels);
      const k = key(id, fp);
      seen.add(k);
      const annotations: Record<string, string> = {};
      for (const [name, tpl] of Object.entries(rule.annotations))
        annotations[name] = renderTemplate(tpl, labels, s.v);
      let a = this.active.get(k);
      if (!a || a.state === 'resolved') {
        a = {
          rule: id,
          fingerprint: fp,
          labels,
          annotations,
          state: rule.forMs === 0 ? 'firing' : 'pending',
          value: s.v,
          activeAt: now,
          firedAt: rule.forMs === 0 ? now : null,
          resolvedAt: null,
          lastEvalAt: now,
          lastSeenAt: now,
        };
        this.active.set(k, a);
        if (a.state === 'firing') acc.firing.push(a);
      } else {
        a.value = s.v;
        a.annotations = annotations;
        a.lastEvalAt = now;
        a.lastSeenAt = now;
        if (a.state === 'pending' && now - a.activeAt >= rule.forMs) {
          a.state = 'firing';
          a.firedAt = now;
          acc.firing.push(a);
        }
      }
      acc.changed.push(a);
    }

    for (const [k, a] of this.active) {
      if (a.rule !== id || seen.has(k)) continue;
      if (a.state === 'pending') {
        this.active.delete(k);
        acc.removed.push(a);
      } else if (a.state === 'firing') {
        a.lastEvalAt = now;
        if (rule.keepFiringForMs > 0 && now - a.lastSeenAt < rule.keepFiringForMs) {
          acc.changed.push(a);
          continue;
        }
        a.state = 'resolved';
        a.resolvedAt = now;
        acc.resolved.push(a);
        acc.changed.push(a);
      } else if (a.resolvedAt !== null && now - a.resolvedAt >= this.opts.resolvedRetentionMs) {
        this.active.delete(k);
        acc.removed.push(a);
      }
    }
  }

  async evaluateAll(now = this.opts.now()): Promise<void> {
    for (const g of this.opts.groups) await this.evaluateGroup(g, now);
  }

  start(): void {
    for (const g of this.opts.groups) {
      const interval = g.intervalMs ?? this.opts.defaultIntervalMs;
      const timer = setInterval(() => {
        this.evaluateGroup(g).catch((err: Error) => this.opts.onError?.(err));
      }, interval);
      timer.unref();
      this.timers.push(timer);
    }
  }

  stop(): void {
    for (const t of this.timers) clearInterval(t);
    this.timers = [];
  }

  alerts(): Alert[] {
    return [...this.active.values()]
      .map((a) => ({ ...a }))
      .sort((a, b) => a.rule.localeCompare(b.rule) || a.activeAt - b.activeAt);
  }

  rules() {
    return this.opts.groups.map((g) => ({
      name: g.name,
      intervalMs: g.intervalMs ?? this.opts.defaultIntervalMs,
      rules: g.rules.map((r) => {
        const id = this.ruleId(r);
        const alerts = [...this.active.values()].filter((a) => a.rule === id);
        const state = alerts.some((a) => a.state === 'firing')
          ? 'firing'
          : alerts.some((a) => a.state === 'pending')
            ? 'pending'
            : 'inactive';
        return {
          name: r.name,
          query: r.expr,
          forMs: r.forMs,
          labels: r.labels,
          annotations: r.annotations,
          state,
          activeAlerts: alerts.filter((a) => a.state !== 'resolved').length,
          ...(this.health.get(id) ?? this.blankHealth()),
        };
      }),
    }));
  }
}
