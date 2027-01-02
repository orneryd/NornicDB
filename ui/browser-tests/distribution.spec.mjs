import { expect, test } from "@playwright/test";
import { fixture } from "./fixture.mjs";
import { checkAccessibility } from "./accessibility.mjs";

test("standby records verified power-off without offering unsafe promotion", async ({ page }, testInfo) => {
  await fixture(page);
  const writes = [];
  await page.route("**/admin/replication", (route) => route.fulfill({ json: {
    mode: "ha_standby", ack_mode: "quorum", node_id: "standby-1", role: "standby",
    state: "ready", healthy: true, sampled_at: "2027-01-01T12:00:00Z", can_record_fence: true,
    peers: [{ id: "peer", address: "primary:7000", healthy: false }],
  } }));
  await page.route("**/admin/replication/fence-observations", (route) => {
    writes.push(route.request().postDataJSON());
    return route.fulfill(writes.length === 1
      ? { status: 503, json: { reason: "audit_log_required" } }
      : { status: 201, json: { recorded_at: "2027-01-01T12:01:00Z" } });
  });

  await page.goto("/operations/replication");
  await expect(page.getByText("Durable standby acknowledgement")).toBeVisible();
  await expect(page.getByRole("heading", { name: "Promotion blocked" })).toBeVisible();
  await page.getByRole("button", { name: "Record power-off observation" }).click();
  await expect(page.getByRole("button", { name: "Save observation to audit log" })).toBeDisabled();
  await page.getByLabel("Infrastructure resource ID").fill("vm-primary-42");
  await page.getByLabel("Shutdown event or incident reference").fill("INC-51");
  await page.getByRole("checkbox", { name: /verified that this machine is powered off/ }).check();
  await page.getByRole("button", { name: "Save observation to audit log" }).click();
  await expect(page.getByRole("alert")).toContainText("file-backed audit log is required");
  await expect(page.getByLabel("Infrastructure resource ID")).toHaveValue("vm-primary-42");
  await page.getByRole("button", { name: "Save observation to audit log" }).click();
  await expect(page.getByText(/Observation recorded at.*Promotion is still blocked/)).toBeVisible();
  expect(writes.at(-1)).toEqual({
    peer: "primary:7000", resource: "vm-primary-42", reference: "INC-51", powered_off: true,
  });
  await checkAccessibility(page, testInfo);
});

test("sharding distinguishes a missing sample from a zero on mobile", async ({ page }, testInfo) => {
  const state = await fixture(page);
  state.databases.push({
    name: "fabric", type: "composite", statsPartial: true,
    constituents: [
      { alias: "local", databaseName: "catalog", type: "local", accessMode: "read_write" },
      { alias: "remote", databaseName: "research", type: "remote", accessMode: "read", uri: "https://example.test" },
    ],
    statsProvenance: [
      { alias: "local", reachable: true, nodeCount: 0, edgeCount: 0 },
      { alias: "remote", reachable: false, nodeCount: 0, edgeCount: 0 },
    ],
  });
  await page.route("**/db/system/tx/commit", (route) => {
    if (route.request().postDataJSON()?.statements?.[0]?.statement !== "SHOW DATABASES") return route.fallback();
    return route.fulfill({ json: {
      results: [{ columns: ["name", "type"], data: [{ row: ["fabric", "composite"] }] }],
      errors: [],
    } });
  });

  await page.setViewportSize({ width: 390, height: 844 });
  await page.goto("/operations/sharding?composite=fabric");
  const cards = page.getByRole("region", { name: "Constituents" }).getByRole("listitem");
  await expect(cards.filter({ hasText: "USE `fabric`.`local`" })).toContainText("Nodes0");
  const remote = cards.filter({ hasText: "USE `fabric`.`remote`" });
  await expect(remote).toContainText("Unavailable");
  await expect(remote.getByText("Nodes")).toHaveCount(0);
  await expect(page.getByRole("link", { name: "Open database details" })).toHaveAttribute("href", "/databases/fabric");
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth)).toBe(true);
  await checkAccessibility(page, testInfo);
});
