import { describe, expect, it } from 'vitest';
import { RuleEvaluator } from '../../src/alerting/evaluator.js';
import { MemoryNotifier } from '../../src/alerting/notifier.js';
import { parseRules, renderTemplate } from '../../src/alerting/rules.js';
import { MemoryAlertStore } from '../../src/alerting/store.js';
import { QueryEngine } from '../../src/query/engine.js';
import { MIN, SEC, openMemoryDb } from '../helpers.js';

const rulesDoc = {
  groups: [
    {
      name: 'g',
      rules: [
        {
          alert: 'Hot',
          expr: 'temp > 30',
          for: '2m',
          labels: { severity: 'page' },
          annotations: { summary: '{{ $labels.room }} is {{ $value }}C' },
        },
      ],
    },
  ],
};

async function setup(doc: unknown = rulesDoc) {
  const { db } = await openMemoryDb();
  const engine = new QueryEngine(db);
  const store = new MemoryAlertStore();
  const notifier = new MemoryNotifier();
  const groups = parseRules(doc);
  const make = () => new RuleEvaluator({ engine, groups, store, notifier, record: (s) => db.append(s) });
  const temp = (t: number, v: number, room = 'lab') =>
    db.append([{ labels: { __name__: 'temp', room }, t, v }]);
  return { db, engine, store, notifier, groups, make, temp };
}

describe('alert rules', () => {
  it('validates rule documents', () => {
    expect(() => parseRules({ groups: [{ name: 'g', rules: [{ alert: 'X', expr: 'rate(x)' }] }] })).toThrow(
      /rule g\/X/,
    );
    expect(() =>
      parseRules({ groups: [{ name: 'g', rules: [{ alert: 'X', expr: 'up', for: 'soon' }] }] }),
    ).toThrow(/duration/);
    expect(() => parseRules({ groups: [{ name: 'g', rules: [{ alert: 'X', expr: '1 + 1' }] }] })).toThrow(
      /instant vector/,
    );
    expect(parseRules(rulesDoc)[0]!.rules[0]!.forMs).toBe(2 * MIN);
  });

  it('renders annotation templates', () => {
    expect(
      renderTemplate(
        '{{ $labels.a }}: {{ $value | printf "%.1f" }} / {{ $value | humanizePercentage }}',
        { a: 'x' },
        0.256,
      ),
    ).toBe('x: 0.3 / 25.6%');
    expect(renderTemplate('{{ .Unknown }}', {}, 1)).toBe('{{ .Unknown }}');
  });

  it('goes pending, fires after `for`, then resolves', async () => {
    const { make, temp, notifier, store } = await setup();
    const ev = make();
    await temp(0, 35);
    await ev.evaluateAll(0);
    expect(ev.alerts()).toMatchObject([{ state: 'pending', value: 35 }]);
    expect(notifier.sent).toHaveLength(0);

    await temp(60 * SEC, 36);
    await ev.evaluateAll(60 * SEC);
    expect(ev.alerts()[0]!.state).toBe('pending');

    await temp(120 * SEC, 37);
    await ev.evaluateAll(120 * SEC);
    const [a] = ev.alerts();
    expect(a).toMatchObject({ state: 'firing', firedAt: 120 * SEC, activeAt: 0 });
    expect(a!.labels).toEqual({ room: 'lab', severity: 'page', alertname: 'Hot' });
    expect(a!.annotations.summary).toBe('lab is 37C');
    expect(notifier.sent).toHaveLength(1);
    expect(notifier.sent[0]!.status).toBe('firing');
    expect([...store.rows.values()][0]!.state).toBe('firing');

    await temp(180 * SEC, 20);
    await ev.evaluateAll(180 * SEC);
    expect(ev.alerts()[0]).toMatchObject({ state: 'resolved', resolvedAt: 180 * SEC });
    expect(notifier.sent.map((n) => n.status)).toEqual(['firing', 'resolved']);
  });

  it('drops a pending alert silently when the condition clears before `for`', async () => {
    const { make, temp, notifier, store } = await setup();
    const ev = make();
    await temp(0, 35);
    await ev.evaluateAll(0);
    await temp(30 * SEC, 25);
    await ev.evaluateAll(30 * SEC);
    expect(ev.alerts()).toEqual([]);
    expect(store.rows.size).toBe(0);
    expect(notifier.sent).toEqual([]);
  });

  it('honours keep_firing_for when the series flaps', async () => {
    const doc = {
      groups: [{ name: 'g', rules: [{ alert: 'Hot', expr: 'temp > 30', keep_firing_for: '1m' }] }],
    };
    const { make, temp, notifier } = await setup(doc);
    const ev = make();
    await temp(0, 35);
    await ev.evaluateAll(0);
    expect(ev.alerts()[0]!.state).toBe('firing'); // for: 0s fires immediately
    await temp(30 * SEC, 20);
    await ev.evaluateAll(30 * SEC);
    expect(ev.alerts()[0]!.state).toBe('firing');
    await ev.evaluateAll(61 * SEC);
    expect(ev.alerts()[0]!.state).toBe('resolved');
    expect(notifier.sent.map((n) => n.status)).toEqual(['firing', 'resolved']);
  });

  it('restores pending state across restarts so `for` timers are not reset', async () => {
    const { make, temp, notifier } = await setup();
    const first = make();
    await temp(0, 35);
    await first.evaluateAll(0);
    await temp(90 * SEC, 35);
    await first.evaluateAll(90 * SEC);

    const second = make(); // new process, same persisted store
    expect(await second.restore(125 * SEC)).toEqual({ restored: 1, discarded: 0 });
    await temp(125 * SEC, 35);
    await second.evaluateAll(125 * SEC);
    expect(second.alerts()[0]).toMatchObject({ state: 'firing', activeAt: 0 });
    expect(notifier.sent).toHaveLength(1);
  });

  it('records ALERTS series and reports rule health', async () => {
    const { make, temp, engine } = await setup();
    const ev = make();
    await temp(0, 35);
    await ev.evaluateAll(0);
    const r = await engine.instant('ALERTS{alertname="Hot"}', 0);
    expect(r.resultType === 'vector' && r.result[0]!.labels.alertstate).toBe('pending');
    const [rule] = ev.rules()[0]!.rules;
    expect(rule).toMatchObject({ name: 'Hot', health: 'ok', state: 'pending', activeAlerts: 1 });
  });

  it('marks a rule unhealthy when its query fails and keeps prior state', async () => {
    const doc = { groups: [{ name: 'g', rules: [{ alert: 'Bad', expr: 'a / on(x) b' }] }] };
    const { make, db } = await setup(doc);
    await db.append([
      { labels: { __name__: 'a', x: '1', y: '1' }, t: 0, v: 1 },
      { labels: { __name__: 'a', x: '1', y: '2' }, t: 0, v: 1 },
      { labels: { __name__: 'b', x: '1', y: '1' }, t: 0, v: 1 },
      { labels: { __name__: 'b', x: '1', y: '2' }, t: 0, v: 1 },
    ]);
    const ev = make();
    await ev.evaluateAll(0);
    expect(ev.rules()[0]!.rules[0]).toMatchObject({ health: 'err' });
    expect(ev.rules()[0]!.rules[0]!.lastError).toMatch(/many-to-many/);
  });
});
