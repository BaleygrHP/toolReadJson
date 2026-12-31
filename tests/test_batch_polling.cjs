const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const test = require("node:test");
const vm = require("node:vm");

// Exercise the page's actual polling with a fake clock; no browser or backend calls.
const html = fs.readFileSync(path.join(__dirname, "../webui/index.html"), "utf8");
const script = html.match(/<script>([\s\S]*?)<\/script>/)[1].replace(/\n\s*initialize\(\);\s*$/, "\n");

function page(respond, {withMeta = false} = {}) {
  const timers = new Map();
  const calls = [];
  const elements = new Map();
  let nextTimer = 0;
  const context = vm.createContext({
    console,
    structuredClone,
    URLSearchParams,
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
    if (withMeta && name === "loadMeta") continue;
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

async function officeForm(offices, submit, customerFiles) {
  const app = page((url, options) => {
    if (url === "/api/v1/meta/options") return {envs: ["TEST", "STG"], offices, customer_files: structuredClone(customerFiles)};
    if (url === "/api/v1/jobs" && options.method === "POST") return submit(JSON.parse(options.body));
    throw new Error(`Unexpected request: ${url}`);
  }, {withMeta: true});
  const env = app.context.document.getElementById("env");
  const office = app.context.document.getElementById("office");
  env.value = "TEST";
  env.addEventListener = (type, handler) => { env[type] = handler; };
  office.addEventListener = (type, handler) => { office[type] = handler; };
  // Native selects pick the first option whenever their HTML is replaced.
  Object.defineProperty(office, "innerHTML", {
    set(html) { this.value = html.match(/<option value="([^"]*)"/)?.[1] || ""; }
  });
  app.context.setInputValidity = () => {};
  app.context.document.getElementById("from-date").value = "2026-01-01";
  app.context.document.getElementById("to-date").value = "2026-01-31";
  await app.context.loadMeta();
  return {app, office, switchTo(value) { env.value = value; env.change(); }};
}

test("a tagged file shows its count, refreshes and submits only the base office", async () => {
  const files = {
    TEST: [
      {filename: "ANRBB.txt", office_code: "ANRBB", customer_count: 1},
      {filename: "ANRBB_ALL_3.txt", office_code: "ANRBB", customer_count: 4446, duplicate_count: 1}
    ],
    STG: [{filename: "ANRBB.txt", office_code: "ANRBB", customer_count: 5}]
  };
  let payload;
  const {app, office, switchTo} = await officeForm({}, body => {
    payload = body;
    return {job_id: "file-job", status: "queued"};
  }, files);
  const summary = app.context.document.getElementById("customer-summary");
  assert.match(summary.textContent, /ANRBB\.txt · 1 customer/);
  switchTo("STG");
  assert.match(summary.textContent, /5 customer/);
  switchTo("TEST");
  office.value = "ANRBB_ALL_3.txt";
  office.change();
  assert.match(summary.textContent, /4,446 customer · Bỏ qua 1 dòng trùng/);
  files.TEST[1].customer_count = 3;
  await app.context.document.getElementById("refresh-customers").onclick();
  assert.match(summary.textContent, /3 customer/);
  await app.context.startJob({preventDefault() {}});
  assert.equal(payload.office_code, "ANRBB");
  assert.equal(payload.customer_file, "ANRBB_ALL_3.txt");
  assert.equal(payload.customer_count, 3);
  switchTo("STG");
  assert.equal(office.value, "", "missing suffix must not select ANRBB.txt");
});

test("empty files do not submit a job", async () => {
  const {app} = await officeForm({}, null, {
    TEST: [{filename: "ANRBB_empty.txt", office_code: "ANRBB", customer_count: 0, error: "Empty"}]
  });
  await app.context.startJob({preventDefault() {}});
  assert.deepEqual(app.calls, ["/api/v1/meta/options"]);
});

test("ANRBB survives environment switches and is submitted instead of AKLBB", async () => {
  let payload;
  const {app, office, switchTo} = await officeForm(
    {TEST: ["AKLBB", "ANRBB"], STG: ["AKLBB", "ANRBB", "ANRBB2"]},
    body => { payload = body; return {job_id: "submitted", status: "queued"}; }
  );
  office.value = "ANRBB";
  for (const env of ["STG", "TEST", "STG"]) {
    switchTo(env);
    assert.equal(office.value, "ANRBB");
  }
  await app.context.startJob({preventDefault() {}});
  assert.equal(payload.env, "STG");
  assert.equal(payload.office_code, "ANRBB");
});

test("a missing office or empty environment requires a fresh choice before submission", async () => {
  for (const target of [["AKLBB", "ANRBB2"], []]) {
    const {app, office, switchTo} = await officeForm({TEST: ["ANRBB"], STG: target});
    office.value = "ANRBB";
    switchTo("STG");
    assert.equal(office.value, "");
    await app.context.startJob({preventDefault() {}});
    assert.deepEqual(app.calls, ["/api/v1/meta/options"]);
  }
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
  app.context.document.getElementById("env").value = "TEST";
  app.context.document.getElementById("office").value = "ANRBB";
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
  assert.equal(app.context.filterSheetValue(), "all_cases");
  assert.equal(app.context.currentSheetValue(), "all_cases");
  assert.match(select.innerHTML, /All Sheets \(bao gồm dòng trùng\)/);
  select.value = "__ALL_SHEETS__";
  app.context.renderSheetOptions();
  assert.equal(select.value, "__ALL_SHEETS__");
  assert.equal(app.context.filterSheetValue(), "all_cases");
  app.state.sheetItems = [{name: "group_case"}];
  app.context.renderSheetOptions();
  assert.equal(select.value, "group_case");
});

test("tab 07 copies applied case flags and sends them unchanged to pool search", async () => {
  let request;
  const app = page((url, options) => {
    request = {url, body: JSON.parse(options.body)};
    return {cases: [], rows: [], columns: [], found_cases: 0, requested_cases: 3, row_count: 0,
      shortfall: 3, matched_row_count: 14, matched_types: ["FRT"], pool_jobs: 2, searched_jobs: 2};
  });
  app.context.syncTestCaseFields = () => {};
  app.context.clearTestCaseResult = () => {};
  app.state.activeJobId = "sample";
  app.state.sheetItems = [{name: "all_cases"}];
  app.context.document.getElementById("sheet").value = "all_cases";
  app.context.document.getElementById("test-case-scope").value = "TEST";
  const expression = "CASE_GROUP = 'Y' AND CASE_SPLIT_MANUAL = 'Y'";
  app.state.filter.appliedExpression = expression;
  app.state.grouping.applied = null;
  app.context.copyTestCaseFilter();
  app.state.testCases.typesStatus = "ready";
  app.state.testCases.selectedTypes = ["FRT"];
  app.context.document.getElementById("test-case-type-field").value = "SUBPROCESS";
  app.context.document.getElementById("test-case-count").value = "3";
  await app.context.searchTestCases();
  assert.equal(request.url, "/api/v1/test-cases/pool/search?env=TEST");
  assert.equal(request.body.sheet, "all_cases");
  assert.equal(request.body.filter_expr, expression);
  assert.deepEqual(request.body.required_types, ["FRT"]);
  // Pool remains accessible when no job is selected.
  app.state.activeJobId = null;
  assert.equal(app.context.testCaseSource().key, "pool-TEST");
});

test("tab 03 pool filters without an open job and copies the selected environment to tab 07", async () => {
  const app = page((url, options) => {
    if (url.endsWith("/sheets")) return {items: [
      {name: "all_cases", columns: ["CASE_GROUP", "CASE_SPLIT_MANUAL"], total_rows: 4, pool_jobs: 2, pool_offices: ["A", "B"]},
      {name: "group_case", columns: ["INV_NO"], total_rows: 2, pool_jobs: 1, pool_offices: ["B"]},
    ]};
    if (url.includes("/filter/validate")) return {valid: true, normalized_expression: JSON.parse(options.body).expression};
    if (url.includes("/results?")) return {page: 1, rows: [], columns: [], pool_env: "TEST"};
    throw new Error(`Unexpected request: ${url}`);
  });
  for (const name of ["resetUtilityLookupView", "reconcileAppliedContextForCurrentSheet", "setResultsView", "reloadCurrentResultsView", "renderResultsPayload", "clearTestCaseResult", "syncTestCaseFields"]) {
    app.context[name] = () => {};
  }
  await app.context.changeFilterScope("TEST");
  assert.equal(app.state.activeJobId, null);
  assert.equal(app.context.currentSheetValue(), "all_cases");
  const expression = "CASE_GROUP = 'Y' AND CASE_SPLIT_MANUAL = 'Y'";
  const validation = await app.context.validateExpressionForSheet(expression, "all_cases");
  assert.equal(validation.normalized_expression, expression);
  app.state.filter.appliedExpression = expression;
  app.state.filter.appliedSheet = "all_cases";
  await app.context.loadResults();
  assert.ok(app.calls.some(url => url.startsWith("/api/v1/jobs/pool-TEST/results?") && new URLSearchParams(url.split("?")[1]).get("filter_expr") === expression));
  app.context.copyTestCaseFilter();
  assert.equal(app.context.document.getElementById("test-case-scope").value, "TEST");
  assert.equal(app.context.document.getElementById("test-case-expression").value, expression);
  assert.equal(app.context.getCurrentExportContext().sheet, "all_cases");
  app.context.document.getElementById("filter-sheet").value = "group_case";
  app.state.filter.appliedSheet = "group_case";
  app.state.filter.appliedExpression = "INV_NO = 'I1'";
  app.context.copyTestCaseFilter();
  assert.equal(app.context.document.getElementById("test-case-sheet").value, "group_case");
  assert.match(app.context.document.getElementById("test-case-sheet").innerHTML, /group_case/);
});

test("tab 03 chooses its own sheet and applies it only when requested", async () => {
  let validatedSheet;
  const app = page((url, options) => {
    if (url.includes("/filter/validate")) {
      const payload = JSON.parse(options.body);
      validatedSheet = payload.sheet;
      return {valid: true, normalized_expression: payload.expression};
    }
    if (url.includes("/results?")) return {page: 1, rows: [], columns: []};
    throw new Error(`Unexpected request: ${url}`);
  });
  const expression = "CASE_GROUP = 'Y'";
  Object.assign(app.context, {
    getCurrentDraftExpression: () => expression,
    validateGroupingOptions: () => ({valid: true, config: null}),
    updateAppliedFilterUi() {}, resetUtilityLookupView() {}, setResultsView() {}, activateTab() {},
    renderResultsPayload() {}, syncLookupFieldOptions() {}, syncTestCaseFields() {}, clearTestCaseResult() {},
  });
  app.state.activeJobId = "sample";
  app.state.sheetItems = [
    {name: "all_cases", columns: ["INV_NO", "CASE_GROUP"]},
    {name: "single_case", columns: ["INV_NO"]},
  ];
  app.context.renderSheetOptions();
  app.context.document.getElementById("sheet").value = "single_case";
  assert.equal(app.context.filterSheetValue(), "all_cases");
  assert.equal(app.context.filterSheetColumns().includes("CASE_GROUP"), true);
  await app.context.applyFilter();
  assert.equal(validatedSheet, "all_cases");
  assert.equal(app.context.currentSheetValue(), "all_cases");
  assert.equal(app.state.filter.appliedSheet, "all_cases");
  assert.equal(app.context.resultFilterExpression(), expression);
  app.context.document.getElementById("filter-sheet").value = "single_case";
  assert.equal(app.context.currentSheetValue(), "all_cases");
  app.context.document.getElementById("sheet").value = "single_case";
  assert.equal(app.context.resultFilterExpression(), "");
  assert.equal(app.context.getCurrentExportContext(), null);
  await app.context.loadResults();
  assert.equal(app.context.getCurrentExportContext().filter_expr, "");
  app.context.copyTestCaseFilter();
  assert.equal(app.context.document.getElementById("test-case-sheet").value, "all_cases");
  assert.equal(app.context.document.getElementById("test-case-expression").value, expression);
  app.context.document.getElementById("sheet").value = "all_cases";
  assert.equal(app.context.resultFilterExpression(), expression);
});

test("Excel export uses the last displayed result search and view, without the pagination limit", async () => {
  const app = page(() => ({page: 2, page_size: 100, columns: ["INV_NO"], rows: [{INV_NO: "I1"}], filtered_total: 1000, pool_job_ids: ["jobA", "jobB"]}));
  app.context.renderResultsPayload = () => {};
  app.context.renderGroupedPayload = () => {};
  app.state.filterScope = "TEST";
  app.state.poolSheetItems = [{name: "all_cases"}, {name: "group_case"}];
  app.context.renderSheetOptions();
  app.state.filter.appliedSheet = "all_cases";
  app.state.filter.appliedExpression = "CASE_GROUP = 'Y'";
  app.state.page = 2;
  app.context.document.getElementById("search-field").value = "INV_NO";
  app.context.document.getElementById("search-text").value = "I1";
  await app.context.loadResults();
  app.context.document.getElementById("search-text").value = "unsubmitted";
  let context = app.context.getCurrentExportContext();
  assert.equal(context.sheet, "all_cases");
  assert.equal(context.filter_expr, "CASE_GROUP = 'Y'");
  assert.equal(context.view_mode, "rows");
  assert.equal(context.search, "I1");
  assert.equal(context.search_field, "INV_NO");
  assert.deepEqual(Array.from(context.pool_job_ids), ["jobA", "jobB"]);
  assert.equal(Object.hasOwn(context, "page"), false);
  assert.equal(Object.hasOwn(context, "page_size"), false);
  app.context.document.getElementById("sheet").value = "group_case";
  assert.equal(app.context.getCurrentExportContext(), null);
  app.context.document.getElementById("sheet").value = "all_cases";
  app.state.resultsView = "grouped";
  app.state.grouping.applied = {groupFields: ["INV_NO"], distinctFields: ["SUBPROCESS"], minDistinct: 2};
  app.context.document.getElementById("group-search-text").value = "FRT";
  await app.context.loadGroupedResults();
  context = app.context.getCurrentExportContext();
  assert.equal(context.view_mode, "grouped");
  assert.equal(context.search, "FRT");
  assert.deepEqual(Array.from(context.group_fields), ["INV_NO"]);
  assert.deepEqual(Array.from(context.distinct_fields), ["SUBPROCESS"]);
});

test("tab 07 CSV keeps identifying data and source office but excludes CASE flags", () => {
  const app = page(() => ({}));
  let csv;
  app.context.Blob = class {
    constructor(parts) { csv = parts.join(""); }
  };
  app.context.URL = {createObjectURL: () => "blob:test", revokeObjectURL() {}};
  app.context.document.createElement = () => ({click() {}});
  app.context.document.getElementById("test-case-scope").value = "TEST";
  app.state.testCases.result = {
    columns: ["TEST_CASE_NO", "BL_SRC_NO", "CASE_GROUP", "CASE_SPLIT_MANUAL", "CASE_TAGS", "TEST_SOURCE_OFFICE"],
    rows: [{TEST_CASE_NO: 1, BL_SRC_NO: "BL1", CASE_GROUP: "Y", CASE_SPLIT_MANUAL: "Y", CASE_TAGS: "group", TEST_SOURCE_OFFICE: "SINBB"}],
    cases: [{case_no: 1}],
  };
  app.context.downloadTestCases();
  assert.equal(csv.replace(/^\ufeff/, ""), '"TEST_CASE_NO","BL_SRC_NO","TEST_SOURCE_OFFICE"\r\n"1","BL1","SINBB"');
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

test("deleting a history job leaves the running batch and its polling alone", async () => {
  const app = page((url, options) => {
    assert.equal(url, "/api/v1/jobs/finished");
    assert.equal(options.method, "DELETE");
    return {status: "deleted", released_bytes: 1024, cleanup_pending: false};
  });
  app.context.window = {confirm: () => true};
  app.context.loadHistory = async () => {};
  app.context.loadBatches = async () => {};
  app.state.activeJobId = "running";
  app.state.activeJob = {job_id: "running", status: "running"};
  app.state.batches = [app.state.activeJob, {job_id: "finished", status: "succeeded"}, {job_id: "queued", status: "pending"}];
  app.state.pollVersion = 12;
  app.state.pollHandle = 42;
  app.state.testCases.runs.set("finished", {caseCount: 2, usedBls: new Set(["B1"])});
  const button = {disabled: false};
  await app.context.deleteHistoryJob("finished", "TEST", button);
  assert.equal(app.state.activeJobId, "running");
  assert.equal(app.state.activeJob.status, "running");
  assert.equal(app.state.pollVersion, 12);
  assert.equal(app.state.pollHandle, 42);
  assert.deepEqual(Array.from(app.state.batches, job => job.job_id), ["running", "queued"]);
  assert.equal(app.state.testCases.runs.has("finished"), false);
  assert.equal(button.disabled, false);
});
