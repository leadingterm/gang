// Exercise the real fixture-backed overview at each supported viewport.
import assert from "node:assert/strict";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { launch, traceFonts, tracePage } from "../tools/chromium.mjs";
import { previewServer } from "../tools/preview-server.mjs";
import { FOCUSED_WIDTHS, FULL_WIDTHS } from "./layout-widths.mjs";
import { load } from "./sse.ts";

process.env.FONTCONFIG_FILE = join(process.env.JS_BINARY__RUNFILES, process.env.FONTCONFIG_FILE);

const probe = async (scenario) => {
  if (!document.querySelector(".readouts")) await new Promise((resolve) => {
    const observer = new MutationObserver(() => {
      if (document.querySelector(".readouts")) {
        observer.disconnect();
        resolve();
      }
    });
    observer.observe(document, { subtree: true, childList: true });
  });
  await document.fonts.ready;
  const families = ["Atkinson Hyperlegible Next", "Atkinson Hyperlegible Mono"];
  const sample = "The quick brown fox 0123456789";
  const loaded = await Promise.all(families.map((family) => document.fonts.load(`16px "${family}"`, sample)));
  await Promise.all(document.getAnimations().filter((a) => a.effect?.getComputedTiming().iterations !== Infinity).map((a) => a.finished.catch(() => {})));
  await new Promise((resolve) => requestAnimationFrame(() => requestAnimationFrame(resolve)));
  const violations = [];
  const add = (message) => violations.push(message);
  const EPS = 0.5;
  const equal = (a, b) => Math.abs(a - b) <= EPS;
  const rect = (element) => {
    if (!element) return null;
    const { left, right, top, bottom, width, height } = element.getBoundingClientRect();
    return { left, right, top, bottom, width, height };
  };
  for (const [index, family] of families.entries()) {
    if (!loaded[index].length || !document.fonts.check(`16px "${family}"`, sample)) add(`font ${family} is not loaded`);
  }
  const container = document.querySelector(".readouts");
  const elements = [...container.querySelectorAll(":scope > .readout")];
  const expected = ["Queue", "Executing", "Instances", "Done / min", "Action cache"];
  if (elements.length !== expected.length) add(`expected five tiles, got ${elements.length}`);
  if (container.style.getPropertyValue("--tile-columns").trim() !== "5" ||
      container.style.getPropertyValue("--tile-last-span").trim() !== "1") add("Overview Tiles did not set the expected column and last-span properties");
  const checkGrid = (group, description) => {
    const style = getComputedStyle(group);
    const box = rect(group);
    const hair = parseFloat(style.columnGap);
    const rule = style.backgroundColor;
    const border = (node, side, expectedWidth, color) => {
      const s = getComputedStyle(node);
      return equal(parseFloat(s[`border${side}Width`]), expectedWidth) &&
        s[`border${side}Style`] === "solid" && s[`border${side}Color`] === color;
    };
    if (!(hair > 0)) add(`${description}: missing column hairline`);
    if (!border(group, "Left", hair, rule) || !border(group, "Right", hair, rule) ||
        !border(group, "Bottom", hair, rule)) add(`${description}: outer borders are not continuous rule-colored hairlines`);
    const items = [...group.querySelectorAll(":scope > .readout")].map((node) => ({ node, box: rect(node) }));
    const rows = [];
    for (const item of items) {
      let row = rows.find((entries) => equal(entries[0].box.top, item.box.top));
      if (!row) rows.push(row = []);
      row.push(item);
      const s = getComputedStyle(item.node);
      if (!border(item.node, "Top", hair, rule)) add(`${description}: tile has no visible top/row separator`);
      if (s.backgroundColor === rule || s.backgroundColor === "rgba(0, 0, 0, 0)") add(`${description}: tile does not cover the rule background`);
    }
    rows.sort((a, b) => a[0].box.top - b[0].box.top);
    for (const [index, row] of rows.entries()) {
      row.sort((a, b) => a.box.left - b.box.left);
      if (!equal(row[0].box.left, box.left + hair) || !equal(row.at(-1).box.right, box.right - hair)) add(`${description}: row ${index} does not fill its inner edges`);
      if (row.some((item) => !equal(item.box.top, row[0].box.top) || !equal(item.box.bottom, row[0].box.bottom))) add(`${description}: row ${index} has discontinuous top or bottom`);
      for (let i = 1; i < row.length; i++) {
        if (!equal(row[i].box.left - row[i - 1].box.right, hair)) add(`${description}: row ${index} divider is not one hairline`);
      }
      if (index && !equal(rows[index - 1][0].box.bottom, row[0].box.top)) add(`${description}: row ${index} does not meet the preceding row`);
    }
    if (rows.length && (!equal(rows[0][0].box.top, box.top) || !equal(rows.at(-1)[0].box.bottom, box.bottom - hair))) add(`${description}: top or bottom edge is incomplete`);
  };
  checkGrid(container, "Overview");
  let isolatedMarkers = 0;
  const tiles = elements.map((element, index) => {
    const label = element.querySelector(".label");
    const name = label?.textContent.trim() ?? "(missing label)";
    if (name !== expected[index]) add(`tile ${index}: expected ${expected[index]}, got ${name}`);
    const value = element.querySelector(".readout__big");
    const meterSlot = element.querySelector(".readout__meter");
    const meter = element.querySelector(".meter");
    const caption = element.querySelector(".readout__sub");
    const chart = element.querySelector(".readout__chart");
    for (const [role, node] of [["label", label], ["value", value], ["meter", meterSlot], ["caption", caption], ["chart", chart]]) {
      if (!node) add(`${name}: missing ${role}`);
    }
    const bounds = rect(element);
    const labelRect = rect(label);
    const chartRect = rect(chart);
    const meterRect = rect(meter);
    const meterSlotRect = rect(meterSlot);
    const captionRect = rect(caption);
    const svgs = [...element.querySelectorAll("svg")];
    const chartSvgs = chart ? [...chart.querySelectorAll("svg")] : [];
    if (meterSlotRect && meterSlotRect.height <= EPS) add(`${name}: meter slot has no height`);
    if (captionRect && captionRect.height <= EPS) add(`${name}: caption slot has no height`);
    if (chartRect && chartRect.height <= 0) add(`${name}: chart slot has no height`);
    if (chart && chartSvgs.length !== 1) add(`${name}: expected one chart SVG, got ${chartSvgs.length}`);
    if (name === "Instances" && chartSvgs.length === 1) {
      const svg = chartSvgs[0];
      const runs = svg.querySelectorAll("path.spark__run");
      if (runs.length !== 1) add(`Instances: expected one aggregate data path, got ${runs.length}`);
      if (svg.querySelectorAll("[data-series]").length) add("Instances: unexpected fleet series");
      if (svg.getAttribute("aria-label") !== "Instances in service") add("Instances: incorrect chart label");
      if (svg.querySelector(".spark__area, .spark__run--secondary")) add("Instances: unexpected additional series");
      if (scenario === "instances" && runs.length === 1) {
        const points = [...(runs[0].getAttribute("d") ?? "").matchAll(/[ML]\s*(-?(?:\d+\.?\d*|\.\d+))[\s,]+(-?(?:\d+\.?\d*|\.\d+))/g)].map((match) => Number(match[2]));
        const last = points.slice(-3);
        if (last.length !== 3 || Math.abs((42 - last[0]) / (42 - last[2]) - 16 / 22) > 0.01 ||
            Math.abs((42 - last[1]) / (42 - last[2]) - 19 / 22) > 0.01) add("Instances: last observations do not sum in-service counts across fleets");
      }
    }
    if (name === "Action cache" && chartSvgs.length === 1) {
      const svg = chartSvgs[0];
      if (svg.getAttribute("aria-label") !== "Action-cache lookups as area and hits as line per complete step") add("Action cache: incorrect chart label");
      if (scenario === "isolated") {
        const runs = [...svg.querySelectorAll("path.spark__run")];
        const areas = [...svg.querySelectorAll("path.spark__area")];
        if (runs.length !== 1 || areas.length !== 1) add(`Action cache: expected one hit path and one lookup area, got ${runs.length} and ${areas.length}`);
        if (svg.querySelectorAll("circle.spark__point").length) add("Action cache: unexpected isolated hit points");
        if (runs.length === 1 && areas.length === 1) {
          const [run] = runs;
          const [area] = areas;
          if (!(area.compareDocumentPosition(run) & Node.DOCUMENT_POSITION_FOLLOWING)) add("Action cache: lookup area must precede hit path");
          const vertices = (path) => {
            const d = path.getAttribute("d") ?? "";
            if (!d.trim() || (d.match(/M/g) ?? []).length !== 1) add(`Action cache: ${path.getAttribute("class")} must have one nonempty run`);
            return [...d.matchAll(/[ML]\s*(-?(?:\d+\.?\d*|\.\d+))[\s,]+(-?(?:\d+\.?\d*|\.\d+))/g)].map((match) => new DOMPoint(Number(match[1]), Number(match[2])).matrixTransform(path.getScreenCTM()));
          };
          const hits = vertices(run);
          const lookups = vertices(area);
          if (hits.length !== 2 || lookups.length !== 4) add(`Action cache: expected two complete hit vertices and four area vertices, got ${hits.length} and ${lookups.length}`);
          for (let i = 0; i < Math.min(hits.length, lookups.length); i++) {
            if (!equal(hits[i].x, lookups[i].x) || hits[i].y < lookups[i].y - EPS) add(`Action cache: hit vertex ${i} is not aligned below its lookup vertex`);
          }
          const areaBox = rect(area);
          if (getComputedStyle(area).fill === "none" || areaBox.width <= EPS || areaBox.height <= EPS) add("Action cache: lookup area has no visible fill");
        }
      }
    }
    if (labelRect && bounds) {
      const left = labelRect.left - bounds.left;
      const right = bounds.right - labelRect.right;
      if (!equal(left, right)) add(`${name}: insets differ ${left} vs ${right}`);
    }
    if (labelRect && chartRect && (!equal(labelRect.left, chartRect.left) || !equal(labelRect.right, chartRect.right))) add(`${name}: chart slot does not match label width`);
    if (chartRect && meterRect && (!equal(meterRect.left, chartRect.left) || !equal(meterRect.right, chartRect.right))) add(`${name}: meter does not match chart width`);
    const svgRects = svgs.map((svg) => {
      const box = rect(svg);
      if (labelRect && (!equal(box.left, labelRect.left) || !equal(box.right, labelRect.right))) add(`${name}: SVG does not match label width`);
      if (meterRect && (!equal(box.left, meterRect.left) || !equal(box.right, meterRect.right))) add(`${name}: SVG does not match meter width`);
      for (const circle of svg.querySelectorAll("circle")) {
        const marker = rect(circle);
        if (marker.width <= EPS || marker.height <= EPS) {
          add(`${name}: marker has no rendered size ${JSON.stringify(marker)}`);
          continue;
        }
        if (marker.left < box.left - EPS || marker.right > box.right + EPS || marker.top < box.top - EPS || marker.bottom > box.bottom + EPS) add(`${name}: marker ${JSON.stringify(marker)} escapes SVG ${JSON.stringify(box)}`);
        if (["Queue", "Executing"].includes(name)) isolatedMarkers++;
      }
      return box;
    });
    return { name, tile: bounds, label: labelRect, value: rect(value), meter: meterSlotRect, actualMeter: meterRect, caption: captionRect, chart: chartRect, svgs: svgRects };
  });
  if (scenario === "isolated" && isolatedMarkers < 4) add(`isolated: expected at least four Queue/Executing markers, got ${isolatedMarkers}`);
  if (document.querySelector(".fleet__history, [data-series]")) add("Overview contains a fleet history diagram");
  if (scenario === "instances") {
    const executing = elements.find((element) => element.querySelector(".label")?.textContent.trim() === "Executing")?.querySelector(".readout__big")?.textContent.trim() ?? "";
    if (!/^120$/.test(executing)) add(`Executing: expected 120 without a denominator, got "${executing}"`);
    if (/\/\s*0(?:\D|$)/.test(document.body.innerText)) add("Overview contains a /0 denominator");
  }
  const reference = tiles.find((tile) => tile.label)?.label;
  const referenceTile = tiles.find((tile) => tile.label)?.tile;
  if (reference && referenceTile) {
    const left = reference.left - referenceTile.left;
    const right = referenceTile.right - reference.right;
    for (const tile of tiles) if (tile.label && (!equal(tile.label.left - tile.tile.left, left) || !equal(tile.tile.right - tile.label.right, right))) add(`${tile.name}: insets differ from other tiles`);
  }
  const rows = [];
  for (const tile of tiles) {
    let row = rows.find((items) => equal(items[0].tile.top, tile.tile.top));
    if (!row) rows.push(row = []);
    row.push(tile);
  }
  rows.sort((a, b) => a[0].tile.top - b[0].tile.top);
  for (let index = 1; index < rows.length; index++) {
    const previousBottom = Math.max(...rows[index - 1].map((tile) => tile.tile.bottom));
    const nextTop = Math.min(...rows[index].map((tile) => tile.tile.top));
    if (!equal(previousBottom, nextTop)) add(`tile rows do not touch: bottom ${previousBottom}, next top ${nextTop}`);
  }
  for (const row of rows) {
    for (const role of ["label", "value", "meter", "caption", "chart"]) {
      const present = row.filter((tile) => tile[role]);
      if (present.length && present.some((tile) => !equal(tile[role].top, present[0][role].top))) add(`row ${row.map((tile) => tile.name).join("/")}: ${role} tops differ: ${present.map((tile) => `${tile.name}=${tile[role].top}`).join(", ")}`);
    }
    const svgs = row.flatMap((tile) => tile.svgs.map((svg) => ({ name: tile.name, top: svg.top })));
    if (svgs.length && svgs.some((svg) => !equal(svg.top, svgs[0].top))) add(`row SVG tops differ: ${svgs.map((svg) => `${svg.name}=${svg.top}`).join(", ")}`);
  }
  const charts = ["Transferred per complete step", "Evicted per complete step"].map((label) => {
    const svg = document.querySelector(`svg[aria-label="${label}"]`);
    if (!svg) { add(`Cache: missing ${label} SVG`); return null; }
    const frame = svg.closest(".chart-frame");
    const plot = frame?.querySelector(".chart-frame__plot") ?? svg;
    const svgBox = rect(svg), plotBox = rect(plot);
    const ctm = svg.getScreenCTM();
    if (!ctm) { add(`Cache: ${label} has no SVG screen CTM`); return null; }
    const point = (x, y) => new DOMPoint(x, y).matrixTransform(ctm);
    const start = point(2, 2), end = point(298, 42);
    return { label, svg: svgBox, plot: plotBox, frame: rect(frame ?? svg.parentElement), baseline: end.y,
      padding: [(start.x - plotBox.left) / plotBox.width, (plotBox.right - end.x) / plotBox.width,
        (start.y - plotBox.top) / plotBox.height, (plotBox.bottom - end.y) / plotBox.height] };
  });
  if (charts.every(Boolean)) {
    const [a, b] = charts;
    const stacked = equal(a.svg.left, b.svg.left);
    if (!equal(a.plot.width, b.plot.width) || !equal(a.plot.height, b.plot.height) ||
        !equal(a.svg.width, b.svg.width) || !equal(a.svg.height, b.svg.height)) add(`Cache plot dimensions differ: ${JSON.stringify(charts)}`);
    if (a.padding.some((value, index) => Math.abs(value - b.padding[index]) > 0.001)) add(`Cache normalized inner padding differs: ${JSON.stringify(charts)}`);
    if (!stacked && !equal(a.baseline, b.baseline)) add(`Cache SVG baselines differ: ${a.baseline} vs ${b.baseline}`);
    const sections = ["pass-h", "recent-h"].map((id) => document.getElementById(id)?.closest("section"));
    if (sections.every(Boolean)) {
      for (let i = 0; i < 2; i++) {
        const edge = rect(sections[i]);
        if (!equal(charts[i].frame.left, edge.left) || !equal(charts[i].frame.right, edge.right)) add(`Cache ${charts[i].label} edges do not match ${sections[i].textContent.trim().slice(0, 20)} section`);
      }
    } else add("Cache: missing Control pass or Scaling section");
  }
  const pageGrid = document.querySelector(".page-grid");
  let referenceEdges;
  for (const group of document.querySelectorAll(".layout-columns")) {
    const children = [...group.children];
    if (!pageGrid || children.length !== 2) { add("columns require a page grid and two children"); continue; }
    const page = rect(pageGrid), outer = rect(group), boxes = children.map(rect);
    if (!equal(outer.left, page.left) || !equal(outer.right, page.right)) add("columns do not span page grid");
    if (equal(boxes[0].left, boxes[1].left)) {
      if (boxes.some((box) => !equal(box.left, page.left) || !equal(box.right, page.right))) add("stacked column edges differ from page grid");
    } else {
      if (!equal(boxes[0].width, boxes[1].width)) add(`column widths differ: ${boxes[0].width} vs ${boxes[1].width}`);
      const edges = [boxes[0].left, boxes[0].right, boxes[1].left, boxes[1].right];
      if (!equal(edges[0], page.left) || !equal(edges[3], page.right)) add("column outer edges differ from page grid");
      if (referenceEdges && edges.some((edge, i) => !equal(edge, referenceEdges[i]))) add(`column edges differ: ${edges} vs ${referenceEdges}`);
      referenceEdges ??= edges;
    }
  }
  // Clone the real readouts for CSS geometry; the browser bundle does not expose Tiles.
  // Explicit spans are independent test cases, not a duplicate of the primitive's calculation.
  for (const [columns, spans] of [[4, [4, 2, 4, 3, 2]], [5, [5, 3, 1, 5, 4]]]) {
    for (const [index, count] of [1, 3, 5, 6, 7].entries()) {
      const group = container.cloneNode(false);
      group.style.setProperty("--tile-columns", columns);
      group.style.setProperty("--tile-last-span", spans[index]);
      for (let i = 0; i < count; i++) group.append(elements[i % elements.length].cloneNode(true));
      container.parentElement.append(group);
      checkGrid(group, `synthetic ${columns} columns/${count} tiles`);
      group.remove();
    }
  }
  return { violations, tiles, clip: rect(container) };
};

test("overview tile geometry", { timeout: 120000 }, async () => {
  const server = previewServer({ dist: "dist", replay: "instant" });
  const profile = mkdtempSync(join(process.env.TEST_TMPDIR ?? tmpdir(), "overview-layout-chromium-"));
  let browser;
  try {
    await new Promise((resolve, reject) => {
      server.once("error", reject);
      server.listen(0, "127.0.0.1", resolve);
    });
    const origin = `http://127.0.0.1:${server.address().port}`;
    browser = await launch(join(process.env.JS_BINARY__RUNFILES, process.env.CHROMIUM), { profile });
    const page = await browser.newPage();
    await tracePage(page);
    await page.send("Page.enable");
    await page.send("Network.enable");
    await page.send("Runtime.enable");
    await page.send("Emulation.setEmulatedMedia", { features: [{ name: "prefers-reduced-motion", value: "reduce" }] });
    const fixtureNow = load("live").at(-1).at;
    await page.send("Page.addScriptToEvaluateOnNewDocument", { source: `{ const offset = ${fixtureNow} - Date.now(); const now = Date.now.bind(Date); Date.now = () => now() + offset; }` });
    const violations = [];
    for (const scenario of ["live", "empty", "isolated", "instances"]) {
      const frameCount = load(scenario).length;
      for (const width of [...FULL_WIDTHS, ...FOCUSED_WIDTHS]) {
        await page.send("Network.clearBrowserCookies");
        await page.send("Emulation.setDeviceMetricsOverride", { width, height: 1000, deviceScaleFactor: 1, mobile: false });
        const frames = new Promise((resolve) => {
          let count = 0;
          const listener = () => {
            if (++count === frameCount) {
              page.off("Network.eventSourceMessageReceived", listener);
              resolve();
            }
          };
          page.on("Network.eventSourceMessageReceived", listener);
        });
        const loaded = page.once("Page.loadEventFired");
        await page.send("Page.navigate", { url: `${origin}/ui/?scenario=${scenario}` });
        await Promise.race([loaded, browser.closed]);
        await Promise.race([frames, browser.closed]);
        const result = await Promise.race([page.send("Runtime.evaluate", { expression: `(${probe})(${JSON.stringify(scenario)})`, awaitPromise: true, returnByValue: true }), browser.closed]);
        if (result.exceptionDetails) {
          await traceFonts(page);
          throw new Error(result.exceptionDetails.exception?.description ?? result.exceptionDetails.text);
        }
        const { violations: found, tiles, clip } = result.result.value;
        for (const violation of found) violations.push(`${scenario}@${width}: ${violation}`);
        if (width === 1516) console.log(`overview ${scenario}@1516: ${JSON.stringify(tiles.map(({ name, tile, label, value, meter, caption, chart, svgs }) => ({ name, tileTop: tile.top, insets: label && [label.left - tile.left, tile.right - label.right], tops: [label?.top, value?.top, meter?.top, caption?.top, chart?.top, ...svgs.map((svg) => svg.top)], chartWidth: chart?.width })))}`);
        if (process.env.GANG_LAYOUT_SCREENSHOTS && process.env.TEST_UNDECLARED_OUTPUTS_DIR &&
            (!process.env.GANG_LAYOUT_SCREENSHOT_WIDTH || Number(process.env.GANG_LAYOUT_SCREENSHOT_WIDTH) === width)) {
          const screenshot = await page.send("Page.captureScreenshot", { format: "png" });
          writeFileSync(join(process.env.TEST_UNDECLARED_OUTPUTS_DIR, `overview-${scenario}-${width}.png`), Buffer.from(screenshot.data, "base64"));
          const shot = await page.send("Page.captureScreenshot", { format: "png", captureBeyondViewport: true, clip: { x: clip.left, y: clip.top, width: clip.width, height: clip.height, scale: 1 } });
          writeFileSync(join(process.env.TEST_UNDECLARED_OUTPUTS_DIR, `overview-${scenario}-${width}-tiles.png`), Buffer.from(shot.data, "base64"));
          if (scenario === "instances" && [390, 1516].includes(width)) {
            const full = await page.send("Runtime.evaluate", { expression: `({ x: 0, y: 0, width: document.documentElement.scrollWidth, height: document.documentElement.scrollHeight, scale: 1 })`, returnByValue: true });
            const pageShot = await page.send("Page.captureScreenshot", { format: "png", captureBeyondViewport: true, clip: full.result.value });
            writeFileSync(join(process.env.TEST_UNDECLARED_OUTPUTS_DIR, `overview-instances-${width}-full.png`), Buffer.from(pageShot.data, "base64"));
          }
        }
      }
    }
    assert.deepEqual(violations, []);
  } finally {
    if (browser) await browser.close();
    server.closeAllConnections();
    if (server.listening) await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
    rmSync(profile, { recursive: true, force: true });
  }
});

// Drive the real EventSource one frame at a time: no replay clock or synthetic DOM updates.
test("overview charts slide only completed counter steps", { timeout: 120000 }, async (t) => {
  const server = previewServer({ dist: "dist", replay: "instant" });
  const handler = server.listeners("request")[0];
  server.removeListener("request", handler);
  let acceptStream;
  server.on("request", (req, res) => {
    if (new URL(req.url, "http://preview").pathname !== "/v1/state:watch") return handler(req, res);
    res.writeHead(200, { "content-type": "text/event-stream", "cache-control": "no-store" });
    res.flushHeaders();
    acceptStream(res);
  });
  const profile = mkdtempSync(join(process.env.TEST_TMPDIR ?? tmpdir(), "overview-slide-chromium-"));
  let browser;
  try {
    await new Promise((resolve, reject) => {
      server.once("error", reject);
      server.listen(0, "127.0.0.1", resolve);
    });
    browser = await launch(join(process.env.JS_BINARY__RUNFILES, process.env.CHROMIUM), { profile });
    const page = await browser.newPage();
    await tracePage(page);
    const wait = async (operation) => {
      let onAbort;
      const aborted = new Promise((_, reject) => {
        onAbort = () => reject(t.signal.reason ?? new Error("slide test aborted"));
        if (t.signal.aborted) onAbort();
        else t.signal.addEventListener("abort", onAbort, { once: true });
      });
      try { return await Promise.race([operation, browser.closed, aborted]); }
      finally { t.signal.removeEventListener("abort", onAbort); }
    };
    const errors = [];
    page.on("Runtime.exceptionThrown", (event) => errors.push(event.exceptionDetails.text));
    page.on("Runtime.consoleAPICalled", (event) => {
      if (event.type === "error") errors.push(event.args.map((arg) => arg.value ?? arg.description).join(" "));
    });
    await page.send("Page.enable");
    await page.send("Network.enable");
    await page.send("Runtime.enable");
    await page.send("Emulation.setEmulatedMedia", { features: [{ name: "prefers-reduced-motion", value: "reduce" }] });
    const fixtureNow = load("live").at(-1).at;
    await page.send("Page.addScriptToEvaluateOnNewDocument", { source: `{ const offset = ${fixtureNow} - Date.now(); const now = Date.now.bind(Date); Date.now = () => now() + offset; }` });
    const snapshot = structuredClone(load("isolated")[0].event.data);
    snapshot.schedulerKnown = true;
    snapshot.queue.total = 7;
    snapshot.fleets[0].demand.running = 7;
    const fleet = snapshot.fleets[0];
    const baseTime = Date.parse(snapshot.recent.samples[0].start);
    const sample = (index, values = {}) => ({
      start: new Date(baseTime + index * 10000).toISOString(),
      completed: 0, running: 0, queued: 0, passes: 1, skipped: 0,
      lookups: 0, hits: 0, uploadedBytes: 0, downloadedBytes: 0, evictedBytes: 0,
      ...values,
    });
    const observedFleet = { name: fleet.name, instances: { pending: 1, inService: 2, terminating: 0, warm: 0 }, desired: 3, max: 24 };
    const first = sample(0, { completed: 2, running: 2, queued: 2, lookups: 10, hits: 5, uploadedBytes: 20, downloadedBytes: 30, evictedBytes: 10 });
    const zero = sample(1);
    const newZero = sample(2, { schedulerKnown: false });
    const filled = sample(2, { completed: 4, lookups: 12, hits: 6, uploadedBytes: 40, downloadedBytes: 60, evictedBytes: 20, skipped: 1, schedulerKnown: true, fleets: [observedFleet] });
    const next = sample(3);
    snapshot.recent = { window: "40s", step: "10s", samples: [first, zero] };
    const labels = ["Action-cache lookups as area and hits as line per complete step", "Transferred per complete step", "Evicted per complete step", "Done per minute"];
    const inspect = async (expected) => {
      const result = await wait(page.send("Runtime.evaluate", {
        expression: `(async () => {
          const expected = ${JSON.stringify(expected)};
          const ready = () => document.querySelector(".passbar")?.getAttribute("aria-label")?.includes(expected.pass) &&
            document.querySelector(".cache-rate__of")?.textContent.includes(expected.lookups);
          if (!ready()) await new Promise(resolve => {
            const observer = new MutationObserver(() => { if (ready()) { observer.disconnect(); resolve(); } });
            observer.observe(document.documentElement, { childList: true, subtree: true, characterData: true, attributes: true });
            if (ready()) { observer.disconnect(); resolve(); }
          });
          await new Promise(r => requestAnimationFrame(() => requestAnimationFrame(r)));
          const labels = ${JSON.stringify(labels)};
          const vertices = (path) => [...(path?.getAttribute("d") ?? "").matchAll(/[ML]\\s*(-?(?:\\d+\\.?\\d*|\\.\\d+))[\\s,]+(-?(?:\\d+\\.?\\d*|\\.\\d+))/g)].map(m => [Number(m[1]), Number(m[2])]);
          const charts = labels.map(label => {
            const svg = document.querySelector('svg[aria-label="' + label + '"]');
            if (!svg) throw new Error("missing chart " + label);
            return [...svg.querySelectorAll("path.spark__run, path.spark__area")].map(vertices);
          });
          const gauge = (label) => {
            const svg = document.querySelector('svg[aria-label="' + label + '"]');
            if (!svg) throw new Error("missing gauge " + label);
            return [...vertices(svg.querySelector("path.spark__run")), ...[...svg.querySelectorAll("circle.spark__point")].map(c => [Number(c.getAttribute("cx")), Number(c.getAttribute("cy"))])];
          };
          return { charts, queued: gauge("Queued"), executing: gauge("Executing"),
            partial: document.querySelector(".passbar > i:last-child")?.className,
            passLabel: document.querySelector(".passbar")?.getAttribute("aria-label"),
            overflow: document.documentElement.scrollWidth > innerWidth };
        })()`, awaitPromise: true, returnByValue: true,
      }));
      if (result.exceptionDetails) throw new Error(result.exceptionDetails.exception?.description ?? result.exceptionDetails.text);
      return result.result.value;
    };
    const inspectFleet = async (label) => {
      const result = await wait(page.send("Runtime.evaluate", {
        expression: `(async () => {
          const find = () => [...document.querySelectorAll("svg[aria-label^='Instance history for ']")].find(svg => svg.getAttribute("aria-label").includes(${JSON.stringify(fleet.name)}) && svg.getAttribute("aria-label").includes(${JSON.stringify(label)}));
          if (!find()) await new Promise(resolve => {
            const observer = new MutationObserver(() => { if (find()) { observer.disconnect(); resolve(); } });
            observer.observe(document.documentElement, { childList: true, subtree: true, attributes: true });
            if (find()) { observer.disconnect(); resolve(); }
          });
          const svg = find();
          const points = [...(svg.querySelector('[data-series="inService"]')?.getAttribute("d") ?? "").matchAll(/[ML]\\s*(-?(?:\\d+\\.?\\d*|\\.\\d+))[\\s,]+(-?(?:\\d+\\.?\\d*|\\.\\d+))/g)].map(m => [Number(m[1]), Number(m[2])]);
          return { label: svg.getAttribute("aria-label"), points, unknown: svg.querySelectorAll(".spark__unknown").length };
        })()`, awaitPromise: true, returnByValue: true,
      }));
      if (result.exceptionDetails) throw new Error(result.exceptionDetails.exception?.description ?? result.exceptionDetails.text);
      return result.result.value;
    };
    const assertCharts = (state, expectedMax) => {
      for (const [index, paths] of state.charts.entries()) {
        assert.ok(paths.length > 0, labels[index]);
        for (const vertices of paths) {
          assert.ok(vertices.length > 0, `${labels[index]} has vertices`);
          assert.ok(Math.max(...vertices.map(([x]) => x)) < 298, `${labels[index]} excludes current slot`);
          assert.ok(Math.abs(Math.max(...vertices.map(([x]) => x)) - expectedMax) < 0.1, `${labels[index]} keeps slot positions`);
        }
      }
      for (const [name, points] of [["Queued", state.queued], ["Executing", state.executing]]) {
        assert.ok(points.some(([x, y]) => x === 298 && y < 42), `${name} shows the nonzero live value`);
      }
      assert.equal(state.partial, "is-partial");
      assert.equal(state.overflow, false);
    };
    for (const width of [390, 1516]) {
      await page.send("Network.clearBrowserCookies");
      await page.send("Emulation.setDeviceMetricsOverride", { width, height: 1000, deviceScaleFactor: 1, mobile: false });
      const connected = new Promise((resolve) => { acceptStream = resolve; });
      const loaded = page.once("Page.loadEventFired");
      await wait(page.send("Page.navigate", { url: `http://127.0.0.1:${server.address().port}/ui/` }));
      await wait(loaded);
      const stream = await wait(connected);
      const send = async (event, data, expected) => {
        console.error(`Chromium chart ${width}: send ${event} ${data.seq}`);
        const received = page.once("Network.eventSourceMessageReceived", (message) => message.eventName === event && message.data === JSON.stringify(data));
        stream.write(`event: ${event}\nid: ${data.seq}\ndata: ${JSON.stringify(data)}\n\n`);
        await wait(received);
        console.error(`Chromium chart ${width}: received ${event} ${data.seq}`);
        const state = await inspect(expected);
        console.error(`Chromium chart ${width}: rendered ${event} ${data.seq}`);
        return state;
      };
      const delta = (seq, current) => ({ base: seq - 1, seq, updateTime: current.start, recent: { window: "40s", step: "10s", samples: [current] } });
      const initial = await send("snapshot", snapshot, { pass: "0 of 1 recorded complete steps", lookups: "10 lookups" });
      assertCharts(initial, 199.3);
      assert.match(initial.passLabel, /0 of 1 recorded complete steps/);
      const appended = await send("delta", delta(snapshot.seq + 1, newZero), { pass: "0 of 2 recorded complete steps", lookups: "10 lookups" });
      assertCharts(appended, 199.3);
      for (const paths of appended.charts) for (const points of paths) assert.ok(points.some(([x, y]) => Math.abs(x - 199.3) < 0.1 && y === 42), "completed zero is visible");
      const populated = await send("delta", delta(snapshot.seq + 2, filled), { pass: "0 of 2 recorded complete steps", lookups: "22 lookups" });
      assertCharts(populated, 199.3);
      assert.deepEqual(populated.charts, appended.charts, "partial counters do not change plots");
      assert.match(populated.passLabel, /0 of 2 recorded complete steps/);
      if (process.env.GANG_LAYOUT_SCREENSHOTS && process.env.TEST_UNDECLARED_OUTPUTS_DIR) {
        const size = await page.send("Runtime.evaluate", { expression: `({ x: 0, y: 0, width: document.documentElement.scrollWidth, height: document.documentElement.scrollHeight, scale: 1 })`, returnByValue: true });
        const shot = await page.send("Page.captureScreenshot", { format: "png", captureBeyondViewport: true, clip: size.result.value });
        writeFileSync(join(process.env.TEST_UNDECLARED_OUTPUTS_DIR, `overview-slide-${width}-before.png`), Buffer.from(shot.data, "base64"));
      }
      const completed = await send("delta", delta(snapshot.seq + 3, next), { pass: "1 of 3 recorded complete steps", lookups: "22 lookups" });
      assertCharts(completed, 199.3);
      assert.ok(completed.charts.every((paths) => paths.every((points) => points.some(([x, y]) => Math.abs(x - 199.3) < 0.1 && y < 42))), "filled bucket becomes visible when complete");
      assert.match(completed.passLabel, /1 of 3 recorded complete steps/);
      if (process.env.GANG_LAYOUT_SCREENSHOTS && process.env.TEST_UNDECLARED_OUTPUTS_DIR) {
        const size = await page.send("Runtime.evaluate", { expression: `({ x: 0, y: 0, width: document.documentElement.scrollWidth, height: document.documentElement.scrollHeight, scale: 1 })`, returnByValue: true });
        const shot = await page.send("Page.captureScreenshot", { format: "png", captureBeyondViewport: true, clip: size.result.value });
        writeFileSync(join(process.env.TEST_UNDECLARED_OUTPUTS_DIR, `overview-slide-${width}-after.png`), Buffer.from(shot.data, "base64"));
      }
      const unloaded = page.once("Page.loadEventFired");
      await wait(page.send("Page.navigate", { url: "about:blank" }));
      await wait(unloaded);
      stream.end();
      const workersConnected = new Promise((resolve) => { acceptStream = resolve; });
      const workersLoaded = page.once("Page.loadEventFired");
      await wait(page.send("Page.navigate", { url: `http://127.0.0.1:${server.address().port}/ui/workers` }));
      await wait(workersLoaded);
      const workersStream = await wait(workersConnected);
      const sendWorkers = async (event, data) => {
        const received = page.once("Network.eventSourceMessageReceived", (message) => message.eventName === event && message.data === JSON.stringify(data));
        workersStream.write(`event: ${event}\nid: ${data.seq}\ndata: ${JSON.stringify(data)}\n\n`);
        await wait(received);
      };
      await sendWorkers("snapshot", snapshot);
      await sendWorkers("delta", delta(snapshot.seq + 1, newZero));
      await sendWorkers("delta", delta(snapshot.seq + 2, filled));
      const populatedFleet = await inspectFleet("In service 2");
      assert.ok(populatedFleet.points.some(([x, y]) => x === 298 && y < 42), "independently observed current fleet is plotted");
      await sendWorkers("delta", delta(snapshot.seq + 3, next));
      const completedFleet = await inspectFleet("latest sample: not recorded");
      assert.ok(completedFleet.unknown > 0, "missing current fleet observation is a gap");
      assert.ok(!completedFleet.points.some(([x]) => x === 298), "missing fleet is not forward-filled");
      const workersUnloaded = page.once("Page.loadEventFired");
      await wait(page.send("Page.navigate", { url: "about:blank" }));
      await wait(workersUnloaded);
      workersStream.end();
    }
    assert.deepEqual(errors, []);
  } finally {
    server.closeAllConnections();
    if (browser) await browser.close();
    if (server.listening) await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
    rmSync(profile, { recursive: true, force: true });
  }
});
