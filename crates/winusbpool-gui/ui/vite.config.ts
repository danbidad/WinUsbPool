import { defineConfig } from 'vite';

const now = new Date();
const pad = (value: number) => String(value).padStart(2, '0');
const ymd = (date: Date) => [String(date.getFullYear()).padStart(4, '0'), pad(date.getMonth() + 1), pad(date.getDate())].join('-');
const date = ymd(now);
const time = [now.getHours(), now.getMinutes(), now.getSeconds()].map(pad).join(':');
const validUntil = new Date(now.getFullYear(), now.getMonth() + 7, 0);
validUntil.setDate(Math.min(now.getDate(), validUntil.getDate()));

export default defineConfig({
  clearScreen: false,
  server: { port: 1420, strictPort: true },
  define: {
    __BUILD_TIME__: JSON.stringify(date + ' ' + time),
    __VALID_UNTIL__: JSON.stringify(ymd(validUntil)),
  },
});
