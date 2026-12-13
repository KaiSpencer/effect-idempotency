import { Duration, Result } from "effect";
import * as EndpointOptions from "../../src/internal/endpointOptions.ts";
import { describe, expect, test } from "../support/EffectTest.ts";

const resolve = (...levels: ReadonlyArray<EndpointOptions.Inputs>) => {
  const result = EndpointOptions.resolve(levels);
  if (Result.isFailure(result)) throw new Error(result.failure);
  return result.success;
};

const failure = (...levels: ReadonlyArray<EndpointOptions.Inputs>) => {
  const result = EndpointOptions.resolve(levels);
  if (Result.isSuccess(result)) throw new Error("expected a failure");
  return result.failure;
};

describe("EndpointOptions.resolve", () => {
  test("gives the defaults when no level sets anything", () => {
    const settings = resolve({}, {}, {});
    expect(settings).toMatchObject({
      requireKey: true,
      fingerprintBody: true,
      fingerprintHeaders: [],
      maxStoredBytes: 1024 * 1024,
    });
    expect(Duration.toMillis(settings.retention)).toBe(24 * 60 * 60 * 1000);
    expect(Duration.toMillis(settings.lockExpiry)).toBe(5 * 60 * 1000);
    expect(settings.storeStatus(201)).toBe(true);
    expect(settings.storeStatus(399)).toBe(true);
    expect(settings.storeStatus(400)).toBe(false);
  });

  describe("precedence", () => {
    // Endpoint, group, layer: the first level that sets a value wins.
    const endpoint = { retention: "1 minute" } as const;
    const group = { retention: "1 hour", lockExpiry: "30 seconds" } as const;
    const layer = {
      retention: "2 hours",
      lockExpiry: "10 seconds",
      maxStoredBytes: "2 KiB",
    } as const;

    test("the endpoint over the group and the layer", () => {
      const settings = resolve(endpoint, group, layer);
      expect(Duration.toMillis(settings.retention)).toBe(60_000);
    });

    test("the group over the layer", () => {
      const settings = resolve(endpoint, group, layer);
      expect(Duration.toMillis(settings.lockExpiry)).toBe(30_000);
    });

    test("the layer over the default", () => {
      expect(resolve(endpoint, group, layer).maxStoredBytes).toBe(2048);
    });

    test("an undefined value is not set, and does not hide a later level", () => {
      const settings = resolve({ retention: undefined }, group);
      expect(Duration.toMillis(settings.retention)).toBe(60 * 60 * 1000);
    });

    test("only the winning value is checked", () => {
      expect(
        Duration.toMillis(
          resolve({ retention: "1 minute" }, { retention: "soon" as "1 hour" })
            .retention,
        ),
      ).toBe(60_000);
    });
  });

  describe("false and zero are values, not unset", () => {
    test("requireKey false over a layer's true", () => {
      expect(
        resolve({ requireKey: false }, {}, { requireKey: true }).requireKey,
      ).toBe(false);
    });

    test("an endpoint's true over a group's false", () => {
      expect(
        resolve({ requireKey: true }, { requireKey: false }).requireKey,
      ).toBe(true);
    });

    test("fingerprintBody false", () => {
      expect(resolve({}, { fingerprintBody: false }).fingerprintBody).toBe(
        false,
      );
    });

    test("a retention of zero", () => {
      expect(
        Duration.isZero(
          resolve({ retention: 0 }, { retention: "1 hour" }).retention,
        ),
      ).toBe(true);
    });

    test("a lockExpiry of zero, which the layer has always accepted", () => {
      expect(
        Duration.isZero(resolve({}, {}, { lockExpiry: 0 }).lockExpiry),
      ).toBe(true);
    });

    test("a maxStoredBytes of zero", () => {
      expect(
        resolve({ maxStoredBytes: 0 }, { maxStoredBytes: "1 MiB" })
          .maxStoredBytes,
      ).toBe(0);
    });

    test("an empty fingerprintHeaders clears the group's", () => {
      expect(
        resolve(
          { fingerprintHeaders: [] },
          { fingerprintHeaders: ["x-tenant"] },
        ).fingerprintHeaders,
      ).toEqual([]);
    });
  });

  test("keeps an infinite retention and lock expiry", () => {
    const settings = resolve(
      { retention: Duration.infinity },
      { lockExpiry: "Infinity" },
    );
    expect(Duration.isFinite(settings.retention)).toBe(false);
    expect(Duration.isFinite(settings.lockExpiry)).toBe(false);
  });

  test("lower-cases, deduplicates and sorts the header names", () => {
    expect(
      resolve({ fingerprintHeaders: ["X-Tenant", "api-version", "x-tenant"] })
        .fingerprintHeaders,
    ).toEqual(["api-version", "x-tenant"]);
  });

  describe("refuses a value it cannot use", () => {
    test.each([
      ["retention", { retention: "soon" as "1 hour" }],
      ["lockExpiry", { lockExpiry: "later" as "1 hour" }],
      ["maxStoredBytes", { maxStoredBytes: -1 }],
      ["maxStoredBytes", { maxStoredBytes: 1.5 }],
      ["fingerprintHeaders", { fingerprintHeaders: ["x tenant"] }],
      ["fingerprintHeaders", { fingerprintHeaders: [""] }],
      ["fingerprintHeaders", { fingerprintHeaders: ["x-tenant:"] }],
    ] as const)("%s", (name, inputs) => {
      expect(failure(inputs)).toStartWith(name);
    });

    test("and names the value", () => {
      expect(failure({ fingerprintHeaders: ["ok", "not ok"] })).toContain(
        '"not ok"',
      );
    });
  });

  describe("storeStatus", () => {
    test("replaces the default", () => {
      const { storeStatus } = resolve({
        storeStatus: (status) => status === 422,
      });
      expect(storeStatus(422)).toBe(true);
      expect(storeStatus(200)).toBe(false);
    });

    test.each([500, 502, 503, 599, 408, 409, 413, 415, 425, 426, 429])(
      "never stores %d, whatever it says",
      (status) => {
        expect(resolve({ storeStatus: () => true }).storeStatus(status)).toBe(
          false,
        );
      },
    );

    test("stores the other client errors it allows", () => {
      const { storeStatus } = resolve({ storeStatus: () => true });
      expect([400, 402, 403, 404, 410, 422].map(storeStatus)).toEqual([
        true,
        true,
        true,
        true,
        true,
        true,
      ]);
    });
  });
});
