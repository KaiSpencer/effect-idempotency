import { ByteSize, Duration, Formatter, Option, Result, Schema } from "effect";

/**
 * The settings one level of configuration can give: an endpoint's
 * annotations, its group's, or the options of `Idempotency.layer`. A setting
 * a level leaves out is `undefined`.
 */
export interface Inputs {
  readonly requireKey?: boolean | undefined;
  readonly fingerprintBody?: boolean | undefined;
  readonly fingerprintHeaders?: ReadonlyArray<string> | undefined;
  readonly retention?: Duration.Input | undefined;
  readonly lockExpiry?: Duration.Input | undefined;
  readonly maxStoredBytes?: ByteSize.Input | undefined;
  readonly storeStatus?: ((status: number) => boolean) | undefined;
  readonly unstorableResponse?: "release" | "retain" | undefined;
}

/** What the middleware does for one endpoint, every setting decided. */
export interface Settings {
  /** Whether a request without a key is refused, or runs as it is. */
  readonly requireKey: boolean;
  /** Whether the body's bytes are part of the fingerprint. */
  readonly fingerprintBody: boolean;
  /** Header names, lower case, unique and sorted, whose values are hashed into the fingerprint. */
  readonly fingerprintHeaders: ReadonlyArray<string>;
  /** Nothing is stored when it is zero or less. */
  readonly retention: Duration.Duration;
  readonly lockExpiry: Duration.Duration;
  readonly maxStoredBytes: number;
  /** Whether a response the handler returned with this status is stored. */
  readonly storeStatus: (status: number) => boolean;
  /** What happens to the key of a success whose response is not stored. */
  readonly unstorableResponse: "release" | "retain";
}

/** A status the handler returned, below 400, is stored unless told otherwise. */
const storeSuccessful = (status: number): boolean => status < 400;

/**
 * Statuses below 500 that are never stored, whatever `storeStatus` says. Each
 * says the request was not carried out and may be sent again: `HttpApi`
 * itself answers 413, 415 and 426 before the handler runs, and 408, 409, 425
 * and 429 ask the client to retry, which a stored response would defeat.
 */
export const neverStored: ReadonlySet<number> = new Set([
  408, 409, 413, 415, 425, 426, 429,
]);

/** Whether a status may be stored at all: below 500 and not {@link neverStored}. */
export const isStorableStatus = (status: number): boolean =>
  status < 500 && !neverStored.has(status);

/** The settings when no level gives any. */
export const defaults: Settings = {
  requireKey: true,
  fingerprintBody: true,
  fingerprintHeaders: [],
  retention: Duration.hours(24),
  lockExpiry: Duration.minutes(5),
  maxStoredBytes: ByteSize.toNumberUnsafe(ByteSize.mebibytes(1)),
  storeStatus: storeSuccessful,
  unstorableResponse: "release",
};

/** A header name as RFC 9110 defines a field name: a token. */
const HeaderName = Schema.String.pipe(
  Schema.check(Schema.isPattern(/^[!#$%&'*+\-.^_`|~0-9a-z]+$/i)),
);
const isHeaderName = Schema.is(HeaderName);

type Check<A> = Result.Result<A, string>;

const duration = (
  name: string,
  input: Duration.Input,
): Check<Duration.Duration> => {
  const parsed = Option.getOrUndefined(Duration.fromInput(input));
  return parsed === undefined
    ? Result.fail(`${name} must be a duration, got ${Formatter.format(input)}`)
    : Result.succeed(parsed);
};

const byteSize = (name: string, input: ByteSize.Input): Check<number> => {
  const parsed = Option.getOrUndefined(
    Option.flatMap(ByteSize.fromInput(input), ByteSize.toNumber),
  );
  return parsed === undefined
    ? Result.fail(
        `${name} must be a size of zero bytes or more, got ${Formatter.format(input)}`,
      )
    : Result.succeed(parsed);
};

const headerNames = (
  names: ReadonlyArray<string>,
): Check<ReadonlyArray<string>> => {
  const invalid = names.filter((name) => !isHeaderName(name));
  if (invalid.length > 0) {
    return Result.fail(
      `fingerprintHeaders must hold header names, got ${JSON.stringify(invalid)}`,
    );
  }
  return Result.succeed(
    [...new Set(names.map((name) => name.toLowerCase()))].sort(),
  );
};

/** The first level that gives the setting, if any does. */
const first = <K extends keyof Inputs>(
  levels: ReadonlyArray<Inputs>,
  key: K,
): Exclude<Inputs[K], undefined> | undefined => {
  for (const level of levels) {
    const value = level[key];
    if (value !== undefined) return value as Exclude<Inputs[K], undefined>;
  }
  return undefined;
};

/**
 * Decides every setting from `levels`, the most specific first: for each
 * setting the first level that gives it wins, and {@link defaults} fills in
 * the rest. Only the value that wins is checked, so a group's value an
 * endpoint replaces does not matter.
 *
 * Fails with what is wrong when a value cannot be used: a duration or size
 * that does not parse, or a header name that is not a token. Any duration
 * that parses is accepted, as `Idempotency.layer` always has: an infinite
 * one included, which every store supports.
 *
 * A status that is not {@link isStorableStatus} is never stored, whatever
 * `storeStatus` says.
 */
export const resolve = (levels: ReadonlyArray<Inputs>): Check<Settings> => {
  const retention = first(levels, "retention");
  const lockExpiry = first(levels, "lockExpiry");
  const maxStoredBytes = first(levels, "maxStoredBytes");
  const fingerprintHeaders = first(levels, "fingerprintHeaders");
  const storeStatus = first(levels, "storeStatus");

  const checks = Result.all({
    retention:
      retention === undefined
        ? Result.succeed(defaults.retention)
        : duration("retention", retention),
    lockExpiry:
      lockExpiry === undefined
        ? Result.succeed(defaults.lockExpiry)
        : duration("lockExpiry", lockExpiry),
    maxStoredBytes:
      maxStoredBytes === undefined
        ? Result.succeed(defaults.maxStoredBytes)
        : byteSize("maxStoredBytes", maxStoredBytes),
    fingerprintHeaders:
      fingerprintHeaders === undefined
        ? Result.succeed(defaults.fingerprintHeaders)
        : headerNames(fingerprintHeaders),
  });
  return Result.map(checks, (checked) => ({
    requireKey: first(levels, "requireKey") ?? defaults.requireKey,
    unstorableResponse:
      first(levels, "unstorableResponse") ?? defaults.unstorableResponse,
    fingerprintBody:
      first(levels, "fingerprintBody") ?? defaults.fingerprintBody,
    storeStatus:
      storeStatus === undefined
        ? defaults.storeStatus
        : (status: number) => isStorableStatus(status) && storeStatus(status),
    ...checked,
  }));
};
