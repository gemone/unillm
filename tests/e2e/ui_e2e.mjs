// Real headless Google Chrome E2E test for unillm Console (/ui) using Node's built-in
// fetch + WebSocket over Chrome DevTools Protocol (zero npm dependencies).
//
// Usage: node tests/e2e/ui_e2e.mjs <proxy_url> <admin_token> <data_key>

import { spawn } from "node:child_process";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import net from "node:net";

const [proxyUrl, adminToken, dataKey] = process.argv.slice(2);
if (!proxyUrl || !adminToken || !dataKey) {
  console.error("usage: node tests/e2e/ui_e2e.mjs <proxy_url> <admin_token> <data_key>");
  process.exit(1);
}

const chromeBin = process.env.CHROME_BIN || "/usr/bin/google-chrome-stable";

function getFreePort() {
  return new Promise((resolve, reject) => {
    const srv = net.createServer();
    srv.listen(0, "127.0.0.1", () => {
      const port = srv.address().port;
      srv.close(() => resolve(port));
    });
    srv.on("error", reject);
  });
}

async function waitForJson(url, timeoutMs = 15000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const r = await fetch(url);
      if (r.ok) return await r.json();
    } catch {
      // retry
    }
    await new Promise((r) => setTimeout(r, 100));
  }
  throw new Error(`Timed out waiting for ${url}`);
}

class CdpClient {
  constructor(wsUrl) {
    this.ws = new WebSocket(wsUrl);
    this.nextId = 1;
    this.pending = new Map();
    this.consoleErrors = [];
    this.pageErrors = [];
  }

  async open() {
    await new Promise((resolve, reject) => {
      this.ws.addEventListener("open", resolve, { once: true });
      this.ws.addEventListener("error", reject, { once: true });
    });
    this.ws.addEventListener("message", (ev) => {
      const msg = JSON.parse(ev.data);
      if (msg.id && this.pending.has(msg.id)) {
        const { resolve, reject } = this.pending.get(msg.id);
        this.pending.delete(msg.id);
        if (msg.error) reject(new Error(JSON.stringify(msg.error)));
        else resolve(msg.result);
      } else if (msg.method === "Runtime.consoleAPICalled" && msg.params.type === "error") {
        this.consoleErrors.push(msg.params.args.map((a) => a.value ?? a.description).join(" "));
      } else if (msg.method === "Runtime.exceptionThrown") {
        this.pageErrors.push(msg.params.exceptionDetails?.text || "exception");
      }
    });
  }

  send(method, params = {}) {
    const id = this.nextId++;
    return new Promise((resolve, reject) => {
      this.pending.set(id, { resolve, reject });
      this.ws.send(JSON.stringify({ id, method, params }));
    });
  }

  async eval(expression) {
    const res = await this.send("Runtime.evaluate", {
      expression,
      awaitPromise: true,
      returnByValue: true,
    });
    if (res.exceptionDetails) {
      throw new Error(`JS eval error: ${JSON.stringify(res.exceptionDetails)}`);
    }
    return res.result?.value;
  }

  async waitFor(predicateJs, label, timeoutMs = 10000) {
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
      const ok = await this.eval(`Boolean(${predicateJs})`);
      if (ok) return;
      await new Promise((r) => setTimeout(r, 80));
    }
    const diag = await this.eval("document.body.innerText.slice(0, 600)");
    throw new Error(`Timed out waiting for ${label}. Body snippet:\n${diag}`);
  }

  close() {
    this.ws.close();
  }
}

async function run() {
  const cdpPort = await getFreePort();
  const profileDir = mkdtempSync(join(tmpdir(), "unillm-chrome-"));
  const chrome = spawn(
    chromeBin,
    [
      "--headless=new",
      "--no-sandbox",
      "--disable-gpu",
      "--disable-dev-shm-usage",
      "--no-first-run",
      "--no-default-browser-check",
      `--user-data-dir=${profileDir}`,
      `--remote-debugging-port=${cdpPort}`,
      "about:blank",
    ],
    { stdio: ["ignore", "ignore", "pipe"] }
  );

  let chromeStderr = "";
  chrome.stderr.on("data", (d) => (chromeStderr += d.toString()));

  let cdp;
  try {
    const targets = await waitForJson(`http://127.0.0.1:${cdpPort}/json/list`);
    const pageTarget = targets.find((t) => t.type === "page") || targets[0];
    if (!pageTarget?.webSocketDebuggerUrl) {
      throw new Error("No CDP page target found");
    }

    cdp = new CdpClient(pageTarget.webSocketDebuggerUrl);
    await cdp.open();
    await cdp.send("Page.enable");
    await cdp.send("Runtime.enable");

    // 1) Navigate to /ui and verify auth overlay appears
    await cdp.send("Page.navigate", { url: `${proxyUrl}/ui` });
    await cdp.waitFor(`!document.querySelector('#auth-overlay').classList.contains('hidden')`, "auth overlay");

    // 2) Connect using admin token
    await cdp.eval(`
      document.querySelector('#auth-token-input').value = ${JSON.stringify(adminToken)};
      document.querySelector('#auth-form').dispatchEvent(new Event('submit', { bubbles: true, cancelable: true }));
    `);
    await cdp.waitFor(`document.querySelector('#auth-overlay').classList.contains('hidden')`, "auth overlay close");
    await cdp.waitFor(`document.querySelector('#token-btn').textContent.includes('Connected')`, "connected badge");
    await cdp.waitFor(`document.querySelector('#kpi-requests').textContent !== '—'`, "overview KPI loaded");

    // 3) Check Overview has live data
    const kpiReq = await cdp.eval(`document.querySelector('#kpi-requests').textContent`);
    if (Number(kpiReq.replaceAll(",", "")) < 1) {
      throw new Error(`Expected >=1 request on Overview KPI, got ${kpiReq}`);
    }

    // 4) Providers view (1 Provider -> N Keys): check weight bar + masked keys + backup badge
    await cdp.eval(`document.querySelector('[data-view="providers"]').click()`);
    await cdp.waitFor(`document.querySelector('#providers-container').innerText.includes('openai-primary')`, "providers loaded");
    const pkText = await cdp.eval(`document.querySelector('#providers-container').innerText`);
    if (pkText.includes("sk-openai-primary")) {
      throw new Error("UI leaked plaintext upstream key!");
    }
    if (!pkText.includes("backup")) {
      throw new Error("Expected zero-weight backup badge in Providers view");
    }

    // 5) Proto Plugins view: check live plugin pipeline strip
    await cdp.eval(`document.querySelector('[data-view="plugins"]').click()`);
    await cdp.waitFor(`document.querySelector('#plugin-pipeline').innerText.includes('unillm-example-plugin')`, "plugin pipeline strip");
    await cdp.waitFor(`document.querySelector('#plugins-body').innerText.includes('env/file')`, "runtime plugin row");

    // 6) Routes & Models view
    await cdp.eval(`document.querySelector('[data-view="routes"]').click()`);
    await cdp.waitFor(`document.querySelector('#routes-body').innerText.includes('gpt-4o')`, "routes table");
    await cdp.eval(`document.querySelector('[data-subtab="models"]').click()`);
    await cdp.waitFor(`document.querySelector('#models-body').innerText.includes('GPT-4o E2E')`, "models table");

    // 7) Virtual Keys view: verify existing hash-only key + minting shows session secret & actions
    await cdp.eval(`document.querySelector('[data-view="virtual-keys"]').click()`);
    await cdp.waitFor(`document.querySelector('#vkeys-body').innerText.includes('active')`, "virtual keys table");
    await cdp.eval(`document.querySelector('#add-vkey-btn').click()`);
    await cdp.waitFor(`!document.querySelector('#modal-backdrop').classList.contains('hidden')`, "mint virtual key modal");
    await cdp.eval(`document.querySelector('#modal-form').dispatchEvent(new Event('submit', { bubbles: true, cancelable: true }))`);
    await cdp.waitFor(`!document.querySelector('#minted-key-banner').classList.contains('hidden') && document.querySelector('#minted-key-value').textContent.startsWith('sk-unillm-')`, "minted key banner");
    await cdp.waitFor(`document.querySelector('#vkeys-body').innerText.includes('session secret') && document.querySelector('#vkeys-body').innerText.includes('Use in Playground')`, "session secret row actions");

    // 8) Logs, Usage & Cache view
    await cdp.eval(`document.querySelector('[data-view="logs"]').click()`);
    await cdp.waitFor(`document.querySelector('#logs-body').innerText.includes('openai')`, "logs table");
    await cdp.waitFor(`document.querySelector('#usage-body').innerText.includes('gpt-4o')`, "usage table");

    // 9) Toggle Dark/Light theme
    const themeBefore = await cdp.eval(`document.documentElement.getAttribute('data-theme')`);
    await cdp.eval(`document.querySelector('#theme-btn').click()`);
    const themeAfter = await cdp.eval(`document.documentElement.getAttribute('data-theme')`);
    if (themeBefore === themeAfter) {
      throw new Error(`Theme toggle did not change data-theme (${themeBefore})`);
    }

    // 10) Playground live call triggering unillm_example_plugin immediate short-circuit
    await cdp.eval(`document.querySelector('[data-view="playground"]').click()`);
    await cdp.eval(`
      document.querySelector('#pg-key').value = ${JSON.stringify(dataKey)};
      document.querySelector('#pg-stream').checked = false;
      document.querySelector('#pg-prompt').value = 'ping';
      document.querySelector('#pg-send-btn').click();
    `);
    await cdp.waitFor(`document.querySelector('#pg-output').textContent.includes('pong from unillm-example-plugin')`, "playground plugin response");

    if (cdp.consoleErrors.length > 0 || cdp.pageErrors.length > 0) {
      throw new Error(
        `Browser errors detected:\nconsole: ${JSON.stringify(cdp.consoleErrors)}\npage: ${JSON.stringify(cdp.pageErrors)}`
      );
    }

    console.log("  [UI] Chrome verified: auth, 7 views, theme toggle, secret masking, and live Playground call (0 console errors)");
  } catch (err) {
    if (chromeStderr.trim()) {
      console.error("Chrome stderr:\n" + chromeStderr.slice(-1000));
    }
    throw err;
  } finally {
    if (cdp) cdp.close();
    chrome.kill("SIGTERM");
    await new Promise((r) => setTimeout(r, 300));
    if (chrome.exitCode === null) chrome.kill("SIGKILL");
    rmSync(profileDir, { recursive: true, force: true });
  }
}

run().catch((err) => {
  console.error("UI E2E FAILED:", err);
  process.exit(1);
});
