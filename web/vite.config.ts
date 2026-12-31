import { defineConfig } from 'vite'
import vue from '@vitejs/plugin-vue'
import { fileURLToPath, URL } from 'node:url'

// The console is embedded into the binary and served under /ui/. It is a
// single page with no client-side router, so base is a fixed prefix.
export default defineConfig({
  base: '/ui/',
  plugins: [vue()],
  resolve: {
    alias: { '@': fileURLToPath(new URL('./src', import.meta.url)) },
  },
  build: {
    outDir: '../internal/admin/dist',
    emptyOutDir: true,
  },
})
