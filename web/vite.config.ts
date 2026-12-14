import { fileURLToPath } from "node:url";
import { defineConfig, loadEnv } from "vite";
import react from "@vitejs/plugin-react";

export default defineConfig(({ mode }) => {
  const envDir = fileURLToPath(new URL("../", import.meta.url));
  const port = Number(loadEnv(mode, envDir, "DASHBOARD_PORT").DASHBOARD_PORT || "8787");
  if (!Number.isInteger(port) || port < 1 || port > 65535) {
    throw new Error("DASHBOARD_PORT 必须是有效端口");
  }
  const target = `http://127.0.0.1:${port}`;
  return {
    plugins: [react()],
    server: {
      port: 5173,
      proxy: {
        "/api": {
          target,
          configure(proxy) {
            proxy.on("error", (err, _req, res) => {
              console.error("[vite /api proxy]", err.message);
              if (res && "writeHead" in res && !res.headersSent) {
                res.writeHead(502, { "Content-Type": "application/json; charset=utf-8" });
                res.end(JSON.stringify({ ok: false, error: `观测台 ${target} 没在跑` }));
              }
            });
          },
        },
      },
    },
    build: { outDir: "dist", emptyOutDir: true },
  };
});
