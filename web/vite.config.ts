import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

// In development, /api goes to the API on the VM through `make tunnel` (localhost:8090).
// In production the API container serves this app and /api from the same origin.
export default defineConfig({
  plugins: [react()],
  server: { port: 5173, proxy: { "/api": "http://localhost:8090" } },
  // MapLibre alone is ~800 kB; it is loaded lazily (LazyDelayMap), so only that chunk is this big.
  build: { outDir: "dist", sourcemap: false, chunkSizeWarningLimit: 900 },
});
