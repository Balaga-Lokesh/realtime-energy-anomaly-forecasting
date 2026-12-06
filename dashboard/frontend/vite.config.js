import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

// In development the API runs separately on :8000; in production FastAPI serves the built files itself.
export default defineConfig({
  plugins: [react()],
  server: {
    host: true,
    port: 5173,
    proxy: { "/api": { target: "http://localhost:8000", changeOrigin: true } },
    // The project sits on the Windows drive (/mnt/e); WSL gets no file-change events from it, so poll.
    watch: { usePolling: true, interval: 500 },
  },
  build: { chunkSizeWarningLimit: 900 },
});
