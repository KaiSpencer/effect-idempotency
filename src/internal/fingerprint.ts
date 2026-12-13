import { Effect } from "effect";
import { Digest } from "effect/crypto";
import type { HttpServerRequest } from "effect/http";
import { Fingerprint } from "../IdempotencyStore.ts";

/**
 * What makes two requests the same request: the method, the path with its
 * query string, and the SHA-256 of the body's bytes.
 *
 * The body is compared byte for byte. The same JSON with its keys in another
 * order is a different request, which a retry never produces because it sends
 * the bytes it sent before.
 *
 * An endpoint can leave the body out, so that its body is never read ahead
 * of the handler. Its requests are then the same when their method, path,
 * query string and digest headers are: see {@link digestHeaders}.
 */
const origin = /^[a-z][a-z\d+.-]*:\/\/[^/?#]*/i;

/**
 * The path and query of the URL the client asked for. `originalUrl` is used
 * and not `url`, which a router that mounts the API under a prefix rewrites.
 * Some servers put the scheme and host in it, and those are dropped: a retry
 * through another host name is still the same request.
 */
const pathAndQuery = (originalUrl: string): string =>
  originalUrl.replace(origin, "");

/**
 * The headers that stand in for a body the fingerprint leaves out. They are
 * the digests of RFC 9530, which a client computes over the bytes it sends,
 * so two requests that carry the same one carry the same body. A request
 * without them is told apart by its method, path and query only.
 *
 * `content-type` and `content-length` are not among them: a client that
 * builds a multipart body again for a retry draws a new boundary, which
 * changes both, and would be refused as a different request.
 */
export const digestHeaders = ["content-digest", "repr-digest"] as const;

/**
 * The bytes of `text` with every character past ASCII escaped as JSON
 * escapes it, so that each character is one byte. `TextEncoder` is not
 * ES2022, and the text is hashed, not read back.
 */
const asciiBytes = (text: string): Uint8Array =>
  Uint8Array.from(
    text.replace(
      /[\u0080-\uffff]/g,
      (char) => `\\u${char.charCodeAt(0).toString(16).padStart(4, "0")}`,
    ),
    (char) => char.charCodeAt(0),
  );

/**
 * Makes the fingerprint of `request`. With `body`, the bytes of the body are
 * part of it. Without, the request's {@link digestHeaders} are, and the body
 * is not read.
 *
 * `extra.headers`, lower case, are header names whose values are part of it
 * too. Their values are hashed with their names and `extra.salt`, the scope
 * and key the fingerprint is compared under, so the store never holds a
 * value as it was sent, and one table of hashes cannot be matched against
 * every key. Without any header, the fingerprint is what it was before the
 * option existed, so keys stored by an earlier version still match.
 */
export const make = Effect.fnUntraced(function* (
  request: HttpServerRequest.HttpServerRequest,
  body: ArrayBuffer | undefined,
  extra: {
    readonly headers: ReadonlyArray<string>;
    readonly salt: ReadonlyArray<string>;
  } = { headers: [], salt: [] },
): Effect.fn.Return<Fingerprint, never, Digest.Digest> {
  const digest = yield* Digest.Digest;
  const target = `${request.method} ${pathAndQuery(request.originalUrl)}`;
  let fingerprint: string;
  if (body !== undefined) {
    const hash = yield* digest.digestHex(Digest.sha256, new Uint8Array(body));
    fingerprint = `${target} ${hash}`;
  } else {
    // The values are kept as they are, in JSON so that none can run into the
    // next. `headers` marks the kind, so this can never equal the fingerprint
    // of a body, which is a hash.
    const headers = JSON.stringify(
      digestHeaders.map((name) => request.headers[name] ?? null),
    );
    fingerprint = `${target} headers ${headers}`;
  }
  if (extra.headers.length === 0) return Fingerprint.make(fingerprint);
  // The salt, names and values in JSON, so that a missing header, an empty
  // one, and a value that runs into the next are all told apart.
  const hash = yield* digest.digestHex(
    Digest.sha256,
    asciiBytes(
      JSON.stringify([
        extra.salt,
        extra.headers.map((name) => [name, request.headers[name] ?? null]),
      ]),
    ),
  );
  return Fingerprint.make(`${fingerprint} extra-headers ${hash}`);
});
