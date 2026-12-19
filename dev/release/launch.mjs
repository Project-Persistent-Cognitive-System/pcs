// Bundled by build-web.mjs. The same Node process owns the live gateway and the PCS child.
import { spawn, spawnSync } from "node:child_process";
import { existsSync, readFileSync } from "node:fs";
import { createServer } from "node:net";
import { dirname, join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";
import { setTimeout as sleep } from "node:timers/promises";
import { once } from "node:events";
import { serve } from "@hono/node-server";
import { parse } from "smol-toml";
import { createApp, readAddress, readPort } from "../../webui/server/runtime.mjs";

const root = dirname(fileURLToPath(import.meta.url));
const binary = join(root, "pcs-app.exe");
const config = join(root, "instance", "config");
const runtime = join(config, "runtime.toml");
const host = "127.0.0.1";

function controlPort() {
  if (!existsSync(runtime)) return 8787;
  let control;
  try {
    control = parse(readFileSync(runtime, "utf8")).control_plane;
  } catch {
    throw new Error("无法读取 instance/config/runtime.toml，请检查配置。");
  }
  const match = /^127\.0\.0\.1:(\d+)$/.exec(control?.bind_addr);
  if (!match || !control.enabled || control.allow_unauthenticated_local_control !== false) {
    throw new Error("测试版启动器需要启用 127.0.0.1 回环控制面，且禁止免鉴权。");
  }
  return readPort(match[1]);
}

async function checkAvailable(port) {
  const probe = createServer();
  try {
    probe.listen(port, host);
    await once(probe, "listening");
    await new Promise((resolve) => probe.close(resolve));
  } catch {
    throw new Error("端口 " + port + " 不可用，请检查是否已有实例在运行。");
  }
}

async function ready(upstream, isRunning) {
  for (let i = 0; i < 180 && isRunning(); i++) {
    let status;
    try {
      const response = await fetch(new URL("/api/v1/auth/status", upstream), {
        redirect: "error", signal: AbortSignal.timeout(1000),
      });
      if (response.ok) status = await response.json();
    } catch {
      // The database and model routes are still starting.
    }
    if (status) {
      if (status.mode !== "totp" || status.authenticated !== false) {
        throw new Error("测试版启动器仅支持本地 TOTP 实例。旧版令牌实例请先备份并完成迁移。");
      }
      return status;
    }
    await sleep(150);
  }
  throw new Error("PCS 控制面未就绪，请查看上方启动信息。");
}

function showPairingCode() {
  // The local command holds the auth lock and rejects an already bound instance.
  // Keep stdout inherited so the credential never enters the gateway or a URL.
  console.log("请将下一行配对码复制到本机网页。5 分钟内有效，请勿分享。");
  const result = spawnSync(binary, ["--config", config, "auth", "pair"], {
    cwd: root, stdio: ["ignore", "inherit", "inherit"], windowsHide: true, timeout: 10000,
  });
  if (result.status !== 0) console.error("未能生成配对码。已绑定实例请直接使用动态码登录。");
}

async function main() {
  if (process.versions.node.split(".")[0] !== "26") throw new Error("请先安装 Node.js 26。");
  const { values } = parseArgs({
    options: { online: { type: "boolean" }, port: { type: "string" } },
  });
  const port = readPort(values.port ?? "8788");
  const api = controlPort();
  if (port === api) throw new Error("控制面和 WebUI 不能共用同一端口。");
  const upstream = readAddress("http://" + host + ":" + api);
  await checkAvailable(api);
  await checkAvailable(port);
  const args = ["--config", config];
  if (!values.online) args.push("--offline");
  const child = spawn(binary, args, {
    cwd: root, stdio: ["pipe", "inherit", "inherit"], windowsHide: true,
  });
  const exited = new Promise((resolve) => {
    child.once("error", () => resolve(1));
    child.once("exit", (code) => resolve(code ?? 1));
  });
  let stopping = false;
  let finished = false;
  let failed = false;
  let lines;
  let server;
  let timeout;
  const stop = () => {
    if (stopping) return;
    stopping = true;
    lines?.close();
    process.stdin.pause();
    if (server) {
      server.close();
      server.closeAllConnections();
    }
    timeout = setTimeout(() => {
      failed = true;
      console.error("退出超时，正在终止本次启动的 PCS 进程。");
      child.kill();
    }, 30000);
    if (!child.stdin.destroyed && !finished) child.stdin.end(":quit\n");
  };
  const problem = () => {
    failed = true;
    stop();
  };
  exited.then(() => { finished = true; });
  child.stdin.on("error", (error) => {
    if (error.code !== "EPIPE") problem();
  });
  process.on("SIGINT", stop);
  process.on("SIGTERM", stop);
  try {
    const status = await ready(upstream, () => !finished && !stopping);
    if (finished || stopping) return;
    const app = createApp({ port, upstream, mode: "live", dist: join(root, "dist") });
    server = serve({ fetch: app.fetch, hostname: host, port });
    await once(server, "listening");
    server.on("error", problem);
    if (status.bound === false) {
      // Never auto-issue to redirected output or noninteractive service logs.
      if (process.stdin.isTTY && process.stdout.isTTY) showPairingCode();
      console.log("首次绑定请使用验证器扫描网页二维码。需要新配对码时输入 :pair 并按回车。");
    }
    console.log("PCS WebUI http://" + host + ":" + port + "  " + (values.online ? "在线模式" : "离线模式"));
    console.log("输入 :quit 并按回车可保存并退出。");
    lines = createInterface({ input: process.stdin, crlfDelay: Infinity, terminal: false });
    lines.on("line", (line) => {
      if (finished || stopping) return;
      if (line.trim() === ":quit") return stop();
      if (line.trim() === ":pair") return showPairingCode();
      if (!child.stdin.write(line + "\n")) {
        lines.pause();
        child.stdin.once("drain", () => { if (!stopping) lines.resume(); });
      }
    });
    lines.on("close", stop);
    await exited;
  } catch (error) {
    if (!stopping) throw error;
  } finally {
    stop();
    const code = await exited;
    clearTimeout(timeout);
    process.exitCode = failed ? 1 : code;
  }
}

main().catch((error) => {
  console.error(error.message);
  process.exitCode = 1;
});
