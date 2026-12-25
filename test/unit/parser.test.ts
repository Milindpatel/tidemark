import { describe, expect, it } from 'vitest';
import type { Expr } from '../../src/query/ast.js';
import { parseQuery } from '../../src/query/parser.js';
import { parseDuration } from '../../src/query/duration.js';

/** Compact s-expression rendering of an AST for readable assertions. */
function show(e: Expr): string {
  switch (e.kind) {
    case 'number':
      return String(e.value);
    case 'vector':
      return (
        (e.name ?? '') +
        (e.matchers.filter((m) => m.name !== '__name__').length
          ? `{${e.matchers
              .filter((m) => m.name !== '__name__')
              .map((m) => `${m.name}${m.op}${m.value}`)
              .join(',')}}`
          : '') +
        (e.offsetMs ? ` offset ${e.offsetMs}` : '')
      );
    case 'matrix':
      return `${show(e.selector)}[${e.rangeMs}]`;
    case 'call':
      return `${e.func}(${e.args.map(show).join(', ')})`;
    case 'agg':
      return `${e.op}${e.grouping.length || e.without ? ` ${e.without ? 'without' : 'by'}(${e.grouping.join(',')})` : ''}(${e.param ? show(e.param) + ', ' : ''}${show(e.expr)})`;
    case 'binary':
      return `(${show(e.lhs)} ${e.op}${e.bool ? ' bool' : ''}${e.matching ? ` ${e.matching.on ? 'on' : 'ignoring'}(${e.matching.labels})` : ''} ${show(e.rhs)})`;
    case 'unary':
      return `-(${show(e.expr)})`;
  }
}

const p = (q: string) => show(parseQuery(q));

describe('PromQL parser', () => {
  it('respects operator precedence and associativity', () => {
    expect(p('1 + 2 * 3')).toBe('(1 + (2 * 3))');
    expect(p('a - b - c')).toBe('((a - b) - c)');
    expect(p('2 ^ 3 ^ 2')).toBe('(2 ^ (3 ^ 2))');
    expect(p('-a ^ 2')).toBe('-((a ^ 2))');
    expect(p('a > 1 and b or c')).toBe('(((a > 1) and b) or c)');
    expect(p('-2')).toBe('-2');
  });

  it('parses selectors, matchers, ranges and offsets', () => {
    expect(p('http_requests_total{code=~"5..", method!="GET"}')).toBe(
      'http_requests_total{code=~5..,method!=GET}',
    );
    expect(p('{__name__="up", job="x"}')).toBe('up{job=x}');
    expect(p('rate(x[5m] offset 1h)')).toBe(`rate(x offset ${3_600_000}[300000])`);
    expect(p('x offset 30s')).toBe('x offset 30000');
  });

  it('parses aggregations with grouping before or after the body', () => {
    expect(p('sum by (job) (rate(x[1m]))')).toBe('sum by(job)(rate(x[60000]))');
    expect(p('sum(rate(x[1m])) by (job, instance)')).toBe('sum by(job,instance)(rate(x[60000]))');
    expect(p('avg without (instance) (x)')).toBe('avg without(instance)(x)');
    expect(p('topk(3, x)')).toBe('topk(3, x)');
    expect(p('quantile(0.9, x)')).toBe('quantile(0.9, x)');
  });

  it('parses binary modifiers', () => {
    expect(p('a / on(job) b')).toBe('(a / on(job) b)');
    expect(p('a > bool ignoring(code) b')).toBe('(a > bool ignoring(code) b)');
    expect(p('1 < bool 2')).toBe('(1 < bool 2)');
  });

  it('assigns result types', () => {
    expect(parseQuery('1 + 2').type).toBe('scalar');
    expect(parseQuery('x + 2').type).toBe('vector');
    expect(parseQuery('x[5m]').type).toBe('matrix');
    expect(parseQuery('scalar(x)').type).toBe('scalar');
  });

  it.each([
    ['rate(x)', /argument 1 must be a range vector/],
    ['x[5m] + 1', /range vector operand/],
    ['1 > 2', /bool modifier/],
    ['foo(x)', /unknown function "foo"/],
    ['{job=~".*"}', /at least one matcher/],
    ['x{', /expected "ident"/],
    ['sum(x', /expected "\)"/],
    ['a * on(job) group_left b', /not supported/],
    ['x[5m:1m]', /expected "\]"/],
    ['x{a=~"("}', /invalid regex/],
    ['', /empty query/],
    ['1 and 2', /set operator/],
  ])('rejects %s', (q, msg) => {
    expect(() => parseQuery(q)).toThrow(msg);
  });

  it('reports the position of the error', () => {
    expect(() => parseQuery('sum(x) +')).toThrow(/char 9/);
  });

  it('parses durations', () => {
    expect(parseDuration('1h30m')).toBe(5_400_000);
    expect(parseDuration('500ms')).toBe(500);
    expect(() => parseDuration('5')).toThrow();
  });
});
