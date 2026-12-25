import assert from "node:assert/strict";
import {test} from "node:test";
import {fileURLToPath} from "node:url";
import {createServer} from "vite";

test("both search helpers use one optional guided object and preserve response mapping", async (t) => {
  const server = await createServer({
    root: fileURLToPath(new URL("..", import.meta.url)),
    appType: "custom",
    logLevel: "error",
    server: {middlewareMode: true},
  });
  t.after(() => server.close());
  const {api} = await server.ssrLoadModule("/src/utils/api.ts");
  const requests = [];
  const result = {node: {id: "n1", labels: ["Step"], properties: {}, created_at: "original"}, score: 0.5};
  t.mock.method(globalThis, "fetch", async (url, init) => {
    assert.match(url, /\/nornicdb\/search$/);
    assert.equal(init.method, "POST");
    requests.push(JSON.parse(init.body));
    return Response.json([result]);
  });
  const guided = {startId: "n0", type: "NEXT", maxDepth: 2};
  assert.deepEqual(await api.search("inventory", 1, ["Step"], "demo", guided), [result]);
  const normalized = await api.searchNodes("inventory", 1, "demo", guided);
  assert.equal(normalized[0].node.id, "n1");
  assert.equal(normalized[0].node.created_at, "");
  await api.searchNodes("inventory");
  assert.deepEqual(requests, [
    {query: "inventory", limit: 1, labels: ["Step"], database: "demo", guided},
    {query: "inventory", limit: 1, database: "demo", guided},
    {query: "inventory", limit: 10},
  ]);
});
