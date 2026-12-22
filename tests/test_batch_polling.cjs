const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const test = require("node:test");
const vm = require("node:vm");

// Exercise the page's actual polling with a fake clock; no browser or backend calls.
const html = fs.readFileSync(path.join(__dirname, "../webui/index.html"), "utf8");
const script = html.match(/<script>([\s\S]*?)<\/script>/)[1].replace(/\n\s*initialize\(\);\s*$/, "\n");

function page(respond) {
  const timers = new Map();
  const calls = [];
  const elements = new Map();
  let nextTimer = 0;
  const context = vm.createContext({
    console,
    document: {
      querySelectorAll: () => [],
      getElementById(id) {
        if (!elements.has(id)) elements.set(id, {value: "", textContent: "", innerHTML: ""});
        return elements.get(id);
      }
    },
    localStorage: {getItem: () => null, setItem() {}},
    setTimeout(callback, delay) {
      timers.set(++nextTimer, {callback, delay});
      return nextTimer;
    },
    clearTimeout(id) { timers.delete(id); }
  });
  vm.runInContext(script, context);
  // Rendering and unrelated initialization have no role in the polling lifecycle.
  for (const name of ["renderBatches", "renderBatchDetail", "setStatusPill", "setBox", "appendLogLines",
    "loadSheets", "loadHistory", "loadMeta", "wireEvents", "syncTestCaseRequestPreview", "setTestCaseView",
    "syncDateInputs", "syncBuilderValueMode", "rebuildBuilderPreview", "syncGroupingControlsState",
    "syncSearchFields", "syncLookupFieldOptions", "syncDownloadState", "renderCaseComboGrid", "openJob"]) {
    context[name] = async () => {};
  }
  context.api = async (url, options = {}) => {
    calls.push(url);
    return respond(url, options);
  };
  return {
    context, timers, calls, elements,
    state: vm.runInContext("state", context),
    async tick() {
      assert.equal(timers.size, 1, "exactly one next poll should be scheduled");
      const [id, timer] = timers.entries().next().value;
      timers.delete(id);
      await timer.callback();
    }
  };
}

test("idle startup loads once and schedules no repeated API calls", async () => {
  const app = page(() => ({items: [], summary: {}}));
  await app.context.initialize();
  assert.deepEqual(app.calls, ["/api/v1/jobs"]);
  assert.equal(app.timers.size, 0);
  assert.match(app.elements.get("batch-refresh-time").textContent, /đã dừng tự cập nhật/);
});

test("terminal history does not keep the list polling", async () => {
  const app = page(() => ({items: ["succeeded", "failed", "canceled"].map(status => ({job_id: status, status}))}));
  await app.context.loadBatches();
  assert.equal(app.timers.size, 0);
});

test("each active state polls until the last active batch finishes", async () => {
  for (const status of ["queued", "pending", "running", "canceling"]) {
    let current = status;
    const app = page(() => ({items: [{job_id: "batch", status: current}]}));
    await app.context.loadBatches();
    assert.equal(app.timers.size, 1, status);
    current = "succeeded";
    await app.tick();
    assert.equal(app.timers.size, 0, status);
    assert.equal(app.calls.length, 2, status);
  }
});

test("manual refresh discovers a new batch and reactivates polling", async () => {
  let items = [];
  const app = page(() => ({items}));
  await app.context.loadBatches();
  assert.equal(app.timers.size, 0);
  items = [{job_id: "new-batch", status: "pending"}];
  await app.context.loadBatches();
  assert.equal(app.timers.size, 1);
  await app.context.loadBatches();
  assert.equal(app.timers.size, 1, "manual refresh must not duplicate timers");
});

test("retry starts polling even if the following list request fails", async () => {
  const app = page((url) => {
    if (url.endsWith("/retry")) return {job_id: "retry", status: "queued"};
    throw new Error("temporary network failure");
  });
  await app.context.batchAction("failed", "retry");
  assert.deepEqual(app.calls, ["/api/v1/jobs/failed/retry", "/api/v1/jobs"]);
  assert.equal(app.timers.size, 1);
  assert.equal(app.state.batches[0].job_id, "retry");
});

test("submitting a batch restarts polling from idle", async () => {
  const app = page((url) => {
    if (url === "/api/v1/jobs") return {job_id: "submitted", status: "queued"};
    throw new Error(`Unexpected request: ${url}`);
  });
  for (const name of ["syncDateInputs", "setInputValidity", "resetTestCaseSearch", "resetFilterState",
    "resetResultCaches", "clearUtilityLookup", "clearLogs", "activateTab", "pollJob"]) {
    app.context[name] = () => {};
  }
  app.context.selectedSources = () => ["FRT"];
  app.context.document.getElementById("from-date").value = "2026-01-01";
  app.context.document.getElementById("to-date").value = "2026-01-31";
  app.context.document.getElementById("sheet").value = "__ALL_SHEETS__";
  await app.context.startJob({preventDefault() {}});
  assert.equal(app.state.activeJobId, "submitted");
  assert.equal(app.timers.size, 1);
  assert.equal(app.context.document.getElementById("sheet").value, "");
});

test("all_cases is selected by default and sheet reload preserves an explicit choice", () => {
  const app = page(() => ({}));
  app.state.sheetItems = [
    {name: "__ALL_SHEETS__", label: "All Sheets (bao gồm dòng trùng)", is_virtual: true, total_rows: 7},
    {name: "group_case", label: "group_case", total_rows: 2},
    {name: "all_cases", label: "all_cases", total_rows: 3, columns: ["CASE_GROUP", "CASE_SPLIT_MANUAL"]},
  ];
  const select = app.context.document.getElementById("sheet");
  app.context.renderSheetOptions();
  assert.equal(select.value, "all_cases");
  assert.equal(app.context.currentSheetValue(), "all_cases");
  assert.match(select.innerHTML, /All Sheets \(bao gồm dòng trùng\)/);
  select.value = "__ALL_SHEETS__";
  app.context.renderSheetOptions();
  assert.equal(select.value, "__ALL_SHEETS__");
  app.state.sheetItems = [{name: "group_case"}];
  app.context.renderSheetOptions();
  assert.equal(select.value, "group_case");
});

test("an older list response cannot stop polling a newly submitted batch", async () => {
  let finishOldRequest;
  const app = page(() => new Promise(resolve => { finishOldRequest = resolve; }));
  const loading = app.context.loadBatches();
  app.context.trackBatch({job_id: "new-batch", status: "queued"});
  app.context.api = async () => { throw new Error("temporary network failure"); };
  finishOldRequest({items: []});
  await loading;
  assert.equal(app.state.batches[0].job_id, "new-batch");
  assert.equal(app.timers.size, 1);
});

test("idle network errors do not start an endless retry loop", async () => {
  const app = page(() => { throw new Error("offline"); });
  await app.context.loadBatches();
  assert.equal(app.timers.size, 0);
  app.state.activeJobId = "missing";
  await app.context.pollJob();
  assert.equal(app.timers.size, 0);
});

test("terminal logs drain without repeatedly calling the status API", async () => {
  let logPages = 0;
  const app = page((url) => {
    if (url.includes("/logs?")) return {logs: [], next_offset: ++logPages, has_more: logPages === 1};
    return {job_id: "finished", status: "succeeded", progress: {}};
  });
  app.state.activeJobId = "finished";
  await app.context.pollJob();
  await app.tick();
  assert.equal(app.calls.filter(url => url === "/api/v1/jobs/finished").length, 1);
  assert.equal(logPages, 2);
  assert.equal(app.timers.size, 0);
});
