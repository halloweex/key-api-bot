import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'

// https://vite.dev/config/
export default defineConfig(({ command }) => ({
  plugins: [react()],
  // Only use /static-v2/ base in production build, not in dev
  base: command === 'build' ? '/static-v2/' : '/',
  build: {
    outDir: '../static-v2',  // Separate output for safe testing
    emptyOutDir: true,
    rollupOptions: {
      output: {
        manualChunks: {
          // Split large vendor libraries into separate chunks
          'react-vendor': ['react', 'react-dom'],
          'query': ['@tanstack/react-query'],
          'charts': ['recharts'],
          'utils': ['date-fns', 'clsx', 'zustand'],
          'icons': ['lucide-react'],
          'lottie': ['lottie-react'],
        },
      },
    },
  },
  server: {
    port: 5173,
    proxy: {
      // The revenue chart: the Rust service's alone, the backend has no copy
      // (rust/README.md, "The chart on a laptop"). Ahead of '/api', because
      // the first entry that matches takes the request.
      '/api/revenue/trend': {
        target: 'http://localhost:8090',
        changeOrigin: true,
      },
      '/api': {
        target: 'http://localhost:8080',
        changeOrigin: true,
        // Required for SSE streaming
        configure: (proxy) => {
          proxy.on('proxyReq', (proxyReq) => {
            proxyReq.setHeader('Connection', 'keep-alive');
          });
          proxy.on('proxyRes', (proxyRes) => {
            proxyRes.headers['cache-control'] = 'no-cache';
            proxyRes.headers['connection'] = 'keep-alive';
          });
        },
      },
      '/ws': {
        target: 'http://localhost:8080',
        ws: true,  // Enable WebSocket proxy
        changeOrigin: true,
      },
      '/login': {
        target: 'http://localhost:8080',
        changeOrigin: true,
      },
      '/logout': {
        target: 'http://localhost:8080',
        changeOrigin: true,
      },
      '/auth': {
        target: 'http://localhost:8080',
        changeOrigin: true,
      },
    },
  },
}))
