import { defineConfig } from 'vite'

// The built page is stored with the Rust code, so that running Foresight needs
// no web tools. File names stay fixed because the server lists them one by one.
export default defineConfig({
  build: {
    outDir: '../crates/live/ui',
    emptyOutDir: true,
    assetsInlineLimit: 0,
    modulePreload: { polyfill: false },
    rollupOptions: {
      output: { entryFileNames: 'app.js', assetFileNames: (f) => (f.names[0]?.endsWith('.css') ? 'app.css' : '[name][extname]') },
    },
  },
  server: { proxy: { '/api': { target: 'http://127.0.0.1:7070', headers: { host: '127.0.0.1:7070', origin: 'http://127.0.0.1:7070' } } } },
})
