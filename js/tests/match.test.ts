import { readFile } from "node:fs/promises";
import path from "node:path";

import { beforeEach, describe, expect, it } from "vitest";

import { matchAdm } from "../src/match.js";
import { clearIndexCache } from "../src/find.js";

const repoRoot = path.resolve(__dirname, "..", "..");
const baseUrl = "file:///local-data";

const localFetch: typeof fetch = async (input) => {
  const url = typeof input === "string" ? input : (input as URL).toString();
  if (!url.startsWith(baseUrl)) throw new Error(`local-only fetch; got ${url}`);
  const filename = url.slice(baseUrl.length + 1);
  const buf = await readFile(
    path.join(repoRoot, "lib", "src", "admdongkor", "data", filename),
  );
  return new Response(buf, { status: 200, statusText: "OK" });
};

beforeEach(() => {
  clearIndexCache();
});

describe("matchAdm()", () => {
  it("matches same-version region with weight 1", async () => {
    const r = await matchAdm({
      base: "20260401",
      region: "11", // 서울특별시
      target: "20260401",
      baseUrl,
      fetch: localFetch,
    });
    expect(r.emd.length).toBeGreaterThan(0);
    for (const row of r.emd) {
      expect(row.version_key).toBe("20260401");
      expect(row.sidocd).toBe("11");
      expect(row.weight).toBeCloseTo(1.0, 5);
    }
  });

  it("projects to sgg level", async () => {
    const r = await matchAdm({
      base: "20260401",
      region: "11",
      target: "20260401",
      baseUrl,
      fetch: localFetch,
    });
    const sggs = await r.sgg();
    expect(sggs.length).toBeGreaterThan(10);
    for (const row of sggs) {
      expect(row.sidocd).toBe("11");
      expect(row.weight).toBeLessThanOrEqual(1);
    }
  });

  it("projects to sido level", async () => {
    const r = await matchAdm({
      base: "20260401",
      region: "11",
      target: "20260401",
      baseUrl,
      fetch: localFetch,
    });
    const sidos = await r.sido();
    expect(sidos.length).toBe(1);
    expect(sidos[0]!.sidocd).toBe("11");
    expect(sidos[0]!.weight).toBeCloseTo(1, 5);
  });

  it("cross-version region matching (2015 sgg → 2025)", async () => {
    const r = await matchAdm({
      base: "20151231",
      region: "11110", // 종로구
      target: "20251231",
      baseUrl,
      fetch: localFetch,
    });
    expect(r.emd.length).toBeGreaterThan(0);
    for (const row of r.emd) {
      expect(row.version_key).toBe("20251231");
      expect(row.weight).toBeGreaterThan(0);
      expect(row.weight).toBeLessThanOrEqual(1);
    }
  });

  it("multi-target returns rows for each version", async () => {
    const r = await matchAdm({
      base: "20260401",
      region: "11",
      target: ["20101231", "20201001", "20260401"],
      baseUrl,
      fetch: localFetch,
    });
    const vs = new Set(r.emd.map((e) => e.version_key));
    expect(vs.size).toBe(3);
  });

  it("unknown region returns empty", async () => {
    const r = await matchAdm({
      base: "20260401",
      region: "99", // 존재하지 않는 sidocd
      target: "20260401",
      baseUrl,
      fetch: localFetch,
    });
    expect(r.emd.length).toBe(0);
  });

  // minWeight 는 쌍별 weight 가 아니라 합산 weight 에 적용돼야 한다.
  // 2025-04-01 전주 덕진구 금암동(5211357500)은 2025-01-01 금암1동·금암2동이
  // 합쳐진 동이라, shape 쌍마다의 weight 는 작아도 합산하면 1.0 이다.
  it("minWeight applies to summed weight (덕진구 금암동)", async () => {
    const opts = {
      base: "20250101",
      region: "52113",
      target: "20250401",
      baseUrl,
      fetch: localFetch,
    };
    const all = await matchAdm(opts);
    const geumam = all.emd.filter((e) => e.emdcd === "5211357500");
    expect(geumam.length).toBe(1);
    expect(geumam[0]!.weight).toBeGreaterThan(0.99);

    for (const mw of [0.5, 0.6, 0.9]) {
      const r = await matchAdm({ ...opts, minWeight: mw });
      expect(r.emd).toEqual(all.emd.filter((e) => e.weight >= mw));
      expect(r.emd.some((e) => e.emdcd === "5211357500")).toBe(true);
    }
  });

  it("rejects invalid region length", async () => {
    await expect(
      matchAdm({
        base: "20260401",
        region: "123",
        target: "20260401",
        baseUrl,
        fetch: localFetch,
      }),
    ).rejects.toThrow(/2\/5\/7\/10 digit code/);
  });
});
