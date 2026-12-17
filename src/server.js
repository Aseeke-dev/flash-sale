const cluster = require('node:cluster');
const http = require('node:http');
const os = require('node:os');

const WORKER_COUNT = Number(process.env.WORKER_COUNT) || Math.min(os.cpus().length, 3);

if (cluster.isPrimary) {
  // Let the Linux kernel distribute incoming connections across workers directly
  cluster.schedulingPolicy = cluster.SCHED_NONE;

  console.log(`[Primary ${process.pid}] Spawning ${WORKER_COUNT} workers across pinned cores...`);

  for (let i = 0; i < WORKER_COUNT; i++) {
    cluster.fork();
  }

  cluster.on('exit', (worker, code) => {
    console.warn(`[Primary ${process.pid}] Worker ${worker.process.pid} exited (${code}). Restarting...`);
    cluster.fork();
  });
} else {
  const { app } = require('./app');
  const port = Number(process.env.PORT) || 3000;

  const server = http.createServer(app);

  // Align HTTP keep-alive timers with Nginx upstream keepalive (65s)
  server.keepAliveTimeout = 65000;
  server.headersTimeout = 66000;

  server.listen(port, '0.0.0.0', () => {
    console.log(`[Worker ${process.pid}] Listening on port ${port} via Linux epoll`);
  });
}
