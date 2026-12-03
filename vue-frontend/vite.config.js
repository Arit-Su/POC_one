// vite.config.js configures the Vite dev server.
// The Vue plugin lets Vite understand .vue single-file components.
import { defineConfig } from 'vite'
import vue from '@vitejs/plugin-vue'

export default defineConfig({
  plugins: [vue()],
  server: {
    port: 5173, // the URL you'll open in the browser
  },
})