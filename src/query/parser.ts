import { QueryParseError } from '../errors.js';
import { matcher, matchesEmpty, type Matcher, type MatchOp } from '../tsdb/postings.js';
import { METRIC_NAME, LABEL_NAME_RE } from '../labels.js';
import {
  AGGREGATIONS,
  isComparison,
  isSetOp,
  type AggregationOp,
  type BinaryOp,
  type Expr,
  type ValueType,
  type VectorMatching,
  type VectorSelector,
} from './ast.js';
import { parseDuration } from './duration.js';
import { tokenize, type Token } from './lexer.js';

interface FunctionSig {
  args: ValueType[];
  /** Number of trailing args that may be omitted. */
  optional?: number;
  ret: ValueType;
}

export const FUNCTIONS: Record<string, FunctionSig> = {
  rate: { args: ['matrix'], ret: 'vector' },
  irate: { args: ['matrix'], ret: 'vector' },
  increase: { args: ['matrix'], ret: 'vector' },
  delta: { args: ['matrix'], ret: 'vector' },
  avg_over_time: { args: ['matrix'], ret: 'vector' },
  min_over_time: { args: ['matrix'], ret: 'vector' },
  max_over_time: { args: ['matrix'], ret: 'vector' },
  sum_over_time: { args: ['matrix'], ret: 'vector' },
  count_over_time: { args: ['matrix'], ret: 'vector' },
  last_over_time: { args: ['matrix'], ret: 'vector' },
  stddev_over_time: { args: ['matrix'], ret: 'vector' },
  abs: { args: ['vector'], ret: 'vector' },
  ceil: { args: ['vector'], ret: 'vector' },
  floor: { args: ['vector'], ret: 'vector' },
  round: { args: ['vector'], ret: 'vector' },
  sqrt: { args: ['vector'], ret: 'vector' },
  exp: { args: ['vector'], ret: 'vector' },
  ln: { args: ['vector'], ret: 'vector' },
  log2: { args: ['vector'], ret: 'vector' },
  log10: { args: ['vector'], ret: 'vector' },
  clamp: { args: ['vector', 'scalar', 'scalar'], ret: 'vector' },
  clamp_min: { args: ['vector', 'scalar'], ret: 'vector' },
  clamp_max: { args: ['vector', 'scalar'], ret: 'vector' },
  histogram_quantile: { args: ['scalar', 'vector'], ret: 'vector' },
  absent: { args: ['vector'], ret: 'vector' },
  time: { args: [], ret: 'scalar' },
  vector: { args: ['scalar'], ret: 'vector' },
  scalar: { args: ['vector'], ret: 'scalar' },
  timestamp: { args: ['vector'], ret: 'vector' },
};

const PRECEDENCE: Record<string, number> = {
  or: 1,
  and: 2,
  unless: 2,
  '==': 3,
  '!=': 3,
  '<=': 3,
  '<': 3,
  '>=': 3,
  '>': 3,
  '+': 4,
  '-': 4,
  '*': 5,
  '/': 5,
  '%': 5,
  '^': 6,
};

const MATCH_OPS = new Set(['=', '!=', '=~', '!~']);
const KEYWORDS = new Set([
  'by',
  'without',
  'on',
  'ignoring',
  'group_left',
  'group_right',
  'bool',
  'offset',
  'and',
  'or',
  'unless',
]);

class Parser {
  private pos = 0;
  constructor(private readonly tokens: Token[]) {}

  private peek(offset = 0): Token {
    return this.tokens[Math.min(this.pos + offset, this.tokens.length - 1)]!;
  }

  private next(): Token {
    const t = this.peek();
    if (t.type !== 'eof') this.pos++;
    return t;
  }

  private fail(message: string, tok: Token = this.peek()): never {
    throw new QueryParseError(message, tok.pos);
  }

  private expect(type: Token['type'], value?: string): Token {
    const t = this.peek();
    if (t.type !== type || (value !== undefined && t.value !== value)) {
      const want = value ?? type;
      this.fail(`expected "${want}" but found ${t.type === 'eof' ? 'end of input' : `"${t.value}"`}`);
    }
    return this.next();
  }

  private isIdent(value: string): boolean {
    const t = this.peek();
    return t.type === 'ident' && t.value.toLowerCase() === value;
  }

  parse(): Expr {
    const expr = this.parseBinary(0);
    if (this.peek().type !== 'eof') this.fail(`unexpected "${this.peek().value}"`);
    return expr;
  }

  private binaryOperator(): string | null {
    const t = this.peek();
    if (t.type === 'op' && t.value in PRECEDENCE) return t.value;
    if (t.type === 'ident' && ['and', 'or', 'unless'].includes(t.value.toLowerCase()))
      return t.value.toLowerCase();
    return null;
  }

  /** Precedence climbing. `^` is right-associative; everything else is left-associative. */
  private parseBinary(minPrec: number): Expr {
    let lhs = this.parseUnary();
    while (true) {
      const op = this.binaryOperator();
      if (op === null) break;
      const prec = PRECEDENCE[op]!;
      if (prec < minPrec) break;
      const opTok = this.next();
      let bool = false;
      if (this.isIdent('bool')) {
        if (!isComparison(op as BinaryOp))
          this.fail('bool modifier can only be used on comparison operators');
        this.next();
        bool = true;
      }
      const matching = this.parseMatching();
      const rhs = op === '^' ? this.parseBinary(prec) : this.parseBinary(prec + 1);
      lhs = this.makeBinary(op as BinaryOp, lhs, rhs, bool, matching, opTok);
    }
    return lhs;
  }

  private parseMatching(): VectorMatching | null {
    if (!this.isIdent('on') && !this.isIdent('ignoring')) return null;
    const on = this.next().value.toLowerCase() === 'on';
    const labels = this.parseLabelList();
    if (this.isIdent('group_left') || this.isIdent('group_right')) {
      this.fail('group_left/group_right (many-to-one matching) is not supported yet');
    }
    return { on, labels };
  }

  private makeBinary(
    op: BinaryOp,
    lhs: Expr,
    rhs: Expr,
    bool: boolean,
    matching: VectorMatching | null,
    tok: Token,
  ): Expr {
    for (const side of [lhs, rhs]) {
      if (side.type === 'matrix')
        this.fail(`binary operator "${op}" cannot take a range vector operand`, tok);
    }
    const bothScalar = lhs.type === 'scalar' && rhs.type === 'scalar';
    if (isSetOp(op) && (lhs.type !== 'vector' || rhs.type !== 'vector')) {
      this.fail(`set operator "${op}" requires instant vectors on both sides`, tok);
    }
    if (isComparison(op) && bothScalar && !bool) {
      this.fail('comparisons between scalars must use the bool modifier', tok);
    }
    if (matching && (lhs.type !== 'vector' || rhs.type !== 'vector')) {
      this.fail('vector matching (on/ignoring) is only allowed between instant vectors', tok);
    }
    return {
      kind: 'binary',
      op,
      lhs,
      rhs,
      bool,
      matching,
      type: bothScalar ? 'scalar' : 'vector',
    };
  }

  private parseUnary(): Expr {
    const t = this.peek();
    if (t.type === 'op' && (t.value === '-' || t.value === '+')) {
      this.next();
      // Unary binds looser than ^ (so -2^2 == -4) but tighter than * and +.
      const operand = this.parseBinary(PRECEDENCE['^']!);
      if (operand.type === 'matrix') this.fail('unary operator cannot take a range vector', t);
      if (operand.kind === 'number')
        return { ...operand, value: t.value === '-' ? -operand.value : operand.value };
      if (t.value === '+') return operand;
      return { kind: 'unary', op: '-', expr: operand, type: operand.type as 'scalar' | 'vector' };
    }
    return this.parsePostfix();
  }

  private parsePostfix(): Expr {
    let expr = this.parsePrimary();
    if (this.peek().type === '[') {
      const open = this.next();
      if (expr.kind !== 'vector') this.fail('range selector [..] can only follow a vector selector', open);
      const d = this.expect('duration');
      if (this.peek().type === 'op' && this.peek().value === ':')
        this.fail('subqueries are not supported yet');
      this.expect(']');
      expr = { kind: 'matrix', selector: expr, rangeMs: parseDuration(d.value), type: 'matrix' };
    }
    if (this.isIdent('offset')) {
      const tok = this.next();
      let sign = 1;
      if (this.peek().type === 'op' && this.peek().value === '-') {
        this.next();
        sign = -1;
      }
      const d = this.expect('duration');
      const ms = sign * parseDuration(d.value);
      if (expr.kind === 'vector') expr = { ...expr, offsetMs: ms };
      else if (expr.kind === 'matrix') expr = { ...expr, selector: { ...expr.selector, offsetMs: ms } };
      else this.fail('offset modifier must follow a selector', tok);
    }
    return expr;
  }

  private parsePrimary(): Expr {
    const t = this.peek();
    switch (t.type) {
      case 'number': {
        this.next();
        return { kind: 'number', value: Number(t.value), type: 'scalar' };
      }
      case 'duration':
        this.fail(`unexpected duration "${t.value}"`);
        break;
      case 'string':
        this.fail('string literals are not supported in this position');
        break;
      case '(': {
        this.next();
        const inner = this.parseBinary(0);
        this.expect(')');
        return inner;
      }
      case '{':
        return this.parseSelector(null, t);
      case 'ident': {
        const lower = t.value.toLowerCase();
        if (lower === 'inf' || lower === 'nan') {
          this.next();
          return { kind: 'number', value: lower === 'inf' ? Infinity : NaN, type: 'scalar' };
        }
        if ((AGGREGATIONS as readonly string[]).includes(lower) && this.isAggregationStart()) {
          return this.parseAggregation();
        }
        if (this.peek(1).type === '(') return this.parseCall();
        if (KEYWORDS.has(lower)) this.fail(`unexpected keyword "${t.value}"`);
        this.next();
        return this.parseSelector(t.value, t);
      }
    }
    return this.fail(t.type === 'eof' ? 'unexpected end of input' : `unexpected "${t.value}"`);
  }

  private isAggregationStart(): boolean {
    const n = this.peek(1);
    return n.type === '(' || (n.type === 'ident' && ['by', 'without'].includes(n.value.toLowerCase()));
  }

  private parseSelector(name: string | null, start: Token): VectorSelector {
    const matchers: Matcher[] = [];
    if (name !== null) matchers.push(matcher(METRIC_NAME, '=', name));
    if (this.peek().type === '{') {
      this.next();
      while (this.peek().type !== '}') {
        const labelTok = this.expect('ident');
        const opTok = this.expect('op');
        if (!MATCH_OPS.has(opTok.value)) this.fail(`invalid label matcher operator "${opTok.value}"`, opTok);
        const value = this.expect('string').value;
        if (labelTok.value === METRIC_NAME && name !== null) {
          this.fail('metric name specified twice', labelTok);
        }
        try {
          matchers.push(matcher(labelTok.value, opTok.value as MatchOp, value));
        } catch (err) {
          this.fail((err as Error).message, labelTok);
        }
        if (this.peek().type === ',') this.next();
        else if (this.peek().type !== '}') this.fail('expected "," or "}" in label matchers');
      }
      this.next();
    }
    if (matchers.length === 0 || matchers.every(matchesEmpty)) {
      this.fail(
        'vector selector must contain at least one matcher that does not match the empty string',
        start,
      );
    }
    const metricName = matchers.find((m) => m.name === METRIC_NAME && m.op === '=')?.value ?? null;
    return { kind: 'vector', name: metricName, matchers, offsetMs: 0, type: 'vector' };
  }

  private parseLabelList(): string[] {
    this.expect('(');
    const labels: string[] = [];
    while (this.peek().type !== ')') {
      const tok = this.expect('ident');
      if (!LABEL_NAME_RE.test(tok.value)) this.fail(`invalid label name "${tok.value}"`, tok);
      labels.push(tok.value);
      if (this.peek().type === ',') this.next();
      else if (this.peek().type !== ')') this.fail('expected "," or ")" in label list');
    }
    this.next();
    return labels;
  }

  private parseAggregation(): Expr {
    const opTok = this.next();
    const op = opTok.value.toLowerCase() as AggregationOp;
    let grouping: string[] = [];
    let without = false;
    let modifierSeen = false;
    const readModifier = () => {
      if (this.isIdent('by') || this.isIdent('without')) {
        if (modifierSeen) this.fail('aggregation modifier specified twice');
        without = this.next().value.toLowerCase() === 'without';
        grouping = this.parseLabelList();
        modifierSeen = true;
      }
    };
    readModifier();
    this.expect('(');
    let param: Expr | null = null;
    const needsParam = op === 'topk' || op === 'bottomk' || op === 'quantile';
    if (needsParam) {
      param = this.parseBinary(0);
      if (param.type !== 'scalar') this.fail(`${op} parameter must be a scalar`, opTok);
      this.expect(',');
    }
    const expr = this.parseBinary(0);
    this.expect(')');
    readModifier();
    if (expr.type !== 'vector') this.fail(`aggregation ${op} expects an instant vector`, opTok);
    return { kind: 'agg', op, param, expr, grouping, without, type: 'vector' };
  }

  private parseCall(): Expr {
    const nameTok = this.next();
    const sig = FUNCTIONS[nameTok.value];
    if (!sig) this.fail(`unknown function "${nameTok.value}"`, nameTok);
    this.expect('(');
    const args: Expr[] = [];
    while (this.peek().type !== ')') {
      args.push(this.parseBinary(0));
      if (this.peek().type === ',') this.next();
      else if (this.peek().type !== ')') this.fail('expected "," or ")" in function call');
    }
    this.next();
    const min = sig.args.length - (sig.optional ?? 0);
    if (args.length < min || args.length > sig.args.length) {
      this.fail(
        `function "${nameTok.value}" expects ${sig.args.length} argument(s), got ${args.length}`,
        nameTok,
      );
    }
    args.forEach((arg, i) => {
      const want = sig.args[i]!;
      if (arg.type !== want) {
        this.fail(
          `function "${nameTok.value}" argument ${i + 1} must be ${article(want)}, got ${article(arg.type)}`,
          nameTok,
        );
      }
    });
    return { kind: 'call', func: nameTok.value, args, type: sig.ret };
  }
}

function article(t: ValueType): string {
  return t === 'matrix' ? 'a range vector' : t === 'vector' ? 'an instant vector' : 'a scalar';
}

export function parseQuery(input: string): Expr {
  if (input.trim() === '') throw new QueryParseError('empty query', 0);
  if (input.length > 10_000) throw new QueryParseError('query too long', 10_000);
  return new Parser(tokenize(input)).parse();
}
