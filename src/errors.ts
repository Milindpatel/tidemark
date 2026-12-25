/** Base class for errors that map onto a client-facing HTTP status. */
export class TidemarkError extends Error {
  constructor(
    message: string,
    readonly status: number,
    readonly errorType: string,
  ) {
    super(message);
    this.name = new.target.name;
  }
}

/** Malformed input: bad labels, unparsable exposition text, invalid parameters. */
export class ValidationError extends TidemarkError {
  constructor(message: string) {
    super(message, 400, 'bad_data');
  }
}

/** A query that fails to lex, parse or type-check. Carries the character offset of the problem. */
export class QueryParseError extends TidemarkError {
  constructor(
    message: string,
    readonly position: number,
  ) {
    super(`parse error at char ${position + 1}: ${message}`, 400, 'bad_data');
  }
}

/** A well-formed query that cannot be executed (limits, many-to-many matching, ...). */
export class QueryExecutionError extends TidemarkError {
  constructor(message: string) {
    super(message, 422, 'execution');
  }
}

/** Sample rejected because it is older than the newest sample already stored for its series. */
export class OutOfOrderError extends TidemarkError {
  constructor(message: string) {
    super(message, 400, 'out_of_order');
  }
}
