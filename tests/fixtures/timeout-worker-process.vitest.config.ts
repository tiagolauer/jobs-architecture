import { fileURLToPath } from "node:url";

export default {
  resolve: {
    alias: {
      "@jobs-architecture/protocol": fileURLToPath(
        new URL("../../packages/protocol/src/index.ts", import.meta.url),
      ),
    },
  },
  test: {
    include: ["tests/fixtures/timeout-worker-process.fixture.ts"],
  },
};
