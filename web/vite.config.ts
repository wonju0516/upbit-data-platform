import { defineConfig } from "vitest/config";
import react from "@vitejs/plugin-react";

// 개발 중에는 /api를 FastAPI(8000)로 넘긴다. 배포는 FastAPI가 dist를 함께 준다.
export default defineConfig({
  plugins: [react()],
  server: { proxy: { "/api": "http://127.0.0.1:8000" } },
  test: { environment: "node" },
});
