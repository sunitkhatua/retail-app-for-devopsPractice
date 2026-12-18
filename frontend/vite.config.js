import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

// Local developer proxy only. The production routing decision is left to DevOps.
export default defineConfig({
  plugins: [react()],
  server: {
    host: "127.0.0.1",
    proxy: {
      "/api": process.env.CORE_DEV_URL || "http://127.0.0.1:8000",
      "/health": process.env.CORE_DEV_URL || "http://127.0.0.1:8000",
      "/docs": process.env.CORE_DEV_URL || "http://127.0.0.1:8000",
      "/openapi.json": process.env.CORE_DEV_URL || "http://127.0.0.1:8000"
    }
  }
});
