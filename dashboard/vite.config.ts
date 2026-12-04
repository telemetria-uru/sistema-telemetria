import react from '@vitejs/plugin-react'
import { defineConfig } from 'vitest/config'

// En desarrollo redirige /api y /ws hacia api-consulta (puerto 8080).
export default defineConfig({
  plugins: [react()],
  server: {
    proxy: {
      '/api': 'http://localhost:8080',
      '/ws': {
        target: 'ws://localhost:8080',
        ws: true,
      },
    },
  },
  test: { environment: 'jsdom', testTimeout: 15_000 },
})
