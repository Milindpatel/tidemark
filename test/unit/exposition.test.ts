import { describe, expect, it } from 'vitest';
import { formatExposition, parseExposition } from '../../src/ingest/exposition.js';

describe('exposition format parser', () => {
  it('parses names, labels, special values and optional timestamps', () => {
    const text = [
      '# HELP http_requests_total Total requests',
      '# TYPE http_requests_total counter',
      'http_requests_total{method="GET",code="200"} 1027 1700000000000',
      'http_requests_total{method="POST", code="500",} 3',
      'temperature_celsius -12.5e1',
      'odd{path="C:\\\\dir",msg="say \\"hi\\"\\nbye"} NaN',
      'inf_metric +Inf',
      '',
    ].join('\n');
    const samples = parseExposition(text, 42);
    expect(samples).toHaveLength(5);
    expect(samples[0]).toEqual({
      labels: { __name__: 'http_requests_total', method: 'GET', code: '200' },
      t: 1700000000000,
      v: 1027,
    });
    expect(samples[1]!.t).toBe(42);
    expect(samples[2]!.v).toBe(-125);
    expect(samples[3]!.labels).toEqual({ __name__: 'odd', path: 'C:\\dir', msg: 'say "hi"\nbye' });
    expect(Number.isNaN(samples[3]!.v)).toBe(true);
    expect(samples[4]!.v).toBe(Infinity);
  });

  it('reports the failing line number', () => {
    expect(() => parseExposition('ok 1\nbad{x=1} 2', 0)).toThrow(/line 2: expected quoted value/);
    expect(() => parseExposition('m{a="1",a="2"} 1', 0)).toThrow(/duplicate label/);
    expect(() => parseExposition('m 1 2 3', 0)).toThrow(/trailing/);
    expect(() => parseExposition('m abc', 0)).toThrow(/invalid value/);
    expect(() => parseExposition('m{a="unterminated} 1', 0)).toThrow(/unterminated/);
  });

  it('round-trips through formatExposition', () => {
    const samples: Array<{ labels: Record<string, string>; t: number; v: number }> = [
      { labels: { __name__: 'a', x: 'q"uote' }, t: 5, v: 1.25 },
      { labels: { __name__: 'b' }, t: 6, v: -Infinity },
    ];
    expect(parseExposition(formatExposition(samples), 0)).toEqual(samples);
  });
});
