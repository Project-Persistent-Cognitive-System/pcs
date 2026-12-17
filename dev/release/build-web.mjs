// Build from tracked UI entrypoints into a fresh packaging directory.
import { isBuiltin, createRequire } from "node:module";
import { readFileSync, copyFileSync } from "node:fs";
import { join, resolve } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

const stage = resolve(process.argv[2]);
const ui = fileURLToPath(new URL("../../webui/", import.meta.url));
const require = createRequire(join(ui, "package.json"));
const { build } = await import(pathToFileURL(require.resolve("vite")).href);
const { rolldown } = await import(pathToFileURL(require.resolve("rolldown")).href);
if (!process.versions.node.startsWith("26.")) throw new Error("Use Node.js 26");
process.chdir(ui);
const client = await build({
  root: ui, configLoader: "native", envDir: false, publicDir: false, logLevel: "warn",
  build: { outDir: join(stage, "dist"), emptyOutDir: false, sourcemap: false },
});

const bundle = await rolldown({
  input: fileURLToPath(new URL("./launch.mjs", import.meta.url)),
  platform: "node",
  plugins: [{
    name: "production-gateway",
    resolveId(source, importer) {
      if (source === "./mock.mjs" && importer?.endsWith("runtime.mjs")) return "\0no-mock";
      if (source === "@hono/node-server" || source === "smol-toml") {
        return this.resolve(source, join(ui, "server", "index.mjs"), { skipSelf: true });
      }
    },
    load(id) {
      if (id === "\0no-mock") return 'export function createMock(){throw new Error("Only live mode is available")}';
    },
  }],
});
let server;
try {
  server = await bundle.write({ file: join(stage, "launch.mjs"), format: "es" });
} finally {
  await bundle.close();
}
const [entry] = server.output;
if (server.output.length !== 1 || entry.type !== "chunk" ||
    !entry.imports.every(isBuiltin) || entry.dynamicImports.length ||
    entry.moduleIds.some((id) => /[\\/]mock[^\\/]*\.mjs$/i.test(id))) {
  throw new Error("Unexpected gateway dependency or fixture");
}

// Include the installed license files of dependencies used by emitted JS/CSS and icons.
const names = new Set(["@lobehub/icons-static-svg", "@heroui/styles", "tailwindcss"]);
for (const output of [client, server].flat()) {
  for (const chunk of output.output) {
    if (chunk.type !== "chunk") continue;
    for (const id of chunk.moduleIds) {
      const match = id.replaceAll("\\", "/").match(/\/node_modules\/((?:@[^/]+\/)?[^/]+)/);
      if (match && !match[1].startsWith(".")) names.add(match[1]);
    }
  }
}
// The UI inventory also covers copied marks, CSS and injected helpers.
const source = join(ui, "THIRD-PARTY.txt");
const labels = new Set(readFileSync(source, "utf8").split(/\r?\n/).map(line => line.split(" (")[0]));
for (const name of names) {
  const pkg = JSON.parse(readFileSync(join(ui, "node_modules", name, "package.json"), "utf8"));
  if (!labels.has(name + " " + pkg.version)) throw new Error("Missing WebUI notice for " + name);
}
copyFileSync(source, join(stage, "THIRD-PARTY.txt"));
