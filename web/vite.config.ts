import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

// Dev server proxies the gateway (uvicorn gateway.app:app --port 8000).
export default defineConfig({
  plugins: [react()],
  build: {
    // recharts alone is ~540 kB minified (154 kB gzip); acceptable for an internal console.
    chunkSizeWarningLimit: 600,
    rollupOptions: { output: { manualChunks: { charts: ["recharts"], react: ["react", "react-dom"] } } },
  },
  server: {
    port: 5173,
    proxy: {
      "/api": "http://localhost:8000",
      "/ws": { target: "ws://localhost:8000", ws: true },
    },
  },
});
