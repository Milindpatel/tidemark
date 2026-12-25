import type { Matcher } from '../tsdb/postings.js';

export type ValueType = 'scalar' | 'vector' | 'matrix';

export interface NumberLiteral {
  kind: 'number';
  value: number;
  type: 'scalar';
}

export interface VectorSelector {
  kind: 'vector';
  name: string | null;
  matchers: Matcher[];
  offsetMs: number;
  type: 'vector';
}

export interface MatrixSelector {
  kind: 'matrix';
  selector: VectorSelector;
  rangeMs: number;
  type: 'matrix';
}

export interface Call {
  kind: 'call';
  func: string;
  args: Expr[];
  type: ValueType;
}

export const AGGREGATIONS = [
  'sum',
  'avg',
  'min',
  'max',
  'count',
  'stddev',
  'stdvar',
  'topk',
  'bottomk',
  'quantile',
  'group',
] as const;
export type AggregationOp = (typeof AGGREGATIONS)[number];

export interface Aggregation {
  kind: 'agg';
  op: AggregationOp;
  param: Expr | null;
  expr: Expr;
  grouping: string[];
  without: boolean;
  type: 'vector';
}

export type ArithOp = '+' | '-' | '*' | '/' | '%' | '^';
export type CmpOp = '==' | '!=' | '>' | '<' | '>=' | '<=';
export type SetOp = 'and' | 'or' | 'unless';
export type BinaryOp = ArithOp | CmpOp | SetOp;

export interface VectorMatching {
  on: boolean;
  labels: string[];
}

export interface Binary {
  kind: 'binary';
  op: BinaryOp;
  lhs: Expr;
  rhs: Expr;
  bool: boolean;
  matching: VectorMatching | null;
  type: 'scalar' | 'vector';
}

export interface Unary {
  kind: 'unary';
  op: '-' | '+';
  expr: Expr;
  type: 'scalar' | 'vector';
}

export type Expr = NumberLiteral | VectorSelector | MatrixSelector | Call | Aggregation | Binary | Unary;

export function isComparison(op: BinaryOp): op is CmpOp {
  return op === '==' || op === '!=' || op === '>' || op === '<' || op === '>=' || op === '<=';
}

export function isSetOp(op: BinaryOp): op is SetOp {
  return op === 'and' || op === 'or' || op === 'unless';
}

/** Visits every node depth-first. */
export function walk(expr: Expr, fn: (e: Expr) => void): void {
  fn(expr);
  switch (expr.kind) {
    case 'matrix':
      walk(expr.selector, fn);
      break;
    case 'call':
      expr.args.forEach((a) => walk(a, fn));
      break;
    case 'agg':
      if (expr.param) walk(expr.param, fn);
      walk(expr.expr, fn);
      break;
    case 'binary':
      walk(expr.lhs, fn);
      walk(expr.rhs, fn);
      break;
    case 'unary':
      walk(expr.expr, fn);
      break;
  }
}
