// server.js
const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const IORedis = require('ioredis');
const path = require('path');

const app = express();
const server = http.createServer(app);
const io = new Server(server);

const PORT = 3000;
const REDIS_URL = 'redis://127.0.0.1:6379';

// Segregated Client Connections to Avoid Socket Blocking Primitives
const redisProducer = new IORedis(REDIS_URL);
const redisSub = new IORedis(REDIS_URL);

app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

// Mathematical Matrix Multiplication Execution Subroutine: O(N^3) Complex Boundaries
function computeTrueMatrix(size) {
    const A = Array.from({ length: size }, () => Array.from({ length: size }, () => Math.random()));
    const B = Array.from({ length: size }, () => Array.from({ length: size }, () => Math.random()));
    const C = Array.from({ length: size }, () => Array.from({ length: size }, () => 0));
    
    for (let i = 0; i < size; i++) {
        for (let j = 0; j < size; j++) {
            for (let k = 0; k < size; k++) {
                C[i][j] += A[i][k] * B[k][j];
            }
        }
    }
    return C;
}

// ROUTE 1: Synchronous Blocking Execution Pipeline
app.post('/api/benchmarks/sync', (req, res) => {
    const start = Date.now();
    const size = req.body.size || 300; 
    
    computeTrueMatrix(size); 
    
    const duration = Date.now() - start;
    res.status(200).json({ mode: 'Synchronous', durationMs: duration });
});

// ROUTE 2: Asynchronous Enqueue Route (Redis Priority Sorted Set Insertion)
app.post('/api/jobs', async (req, res) => {
    const start = Date.now();
    const { size, triggerFailure, priority } = req.body;
    const jobId = Math.random().toString(36).substring(2, 9);

    // Enforce default mid-tier execution priority boundaries if unspecified
    const priorityWeight = parseInt(priority, 10) || 50; 

    const jobPayload = JSON.stringify({
        id: jobId,
        size: size || 300,
        triggerFailure: triggerFailure || false,
        priority: priorityWeight,
        timestamp: start
    });

    try {
        // ZADD inserts the elements inside the heap topology with O(log N) complexity bounds
        await redisProducer.zadd('queue:priority', priorityWeight, jobPayload);
        
        const overhead = Date.now() - start;
        res.status(202).json({ jobId, status: 'Accepted', overheadMs: overhead });
    } catch (err) {
        res.status(500).json({ error: 'Persistent database execution barrier crash' });
    }
});

// ROUTE 3: Dead-Letter Queue Operational Audit Endpoint
app.get('/api/dlq', async (req, res) => {
    try {
        const deadJobs = await redisProducer.lrange('queue:dead-letter', 0, -1);
        const parsedJobs = deadJobs.map(JSON.parse);
        res.status(200).json({ length: parsedJobs.length, payload: parsedJobs });
    } catch (err) {
        res.status(500).json({ error: 'Failed to access dead-letter collection indices' });
    }
});

// Clean Metrics Reset to Guard Against Indefinite Memory Leaks
app.post('/api/metrics/reset', async (req, res) => {
    await redisProducer.del('job:metrics');
    res.status(200).json({ status: 'Metrics storage loop cleared' });
});

// 1. UNIDIRECTIONAL DECOUPLING PATTERN: Subscribing Natively to Consumer Events Channel
redisSub.subscribe('job-events');
redisSub.on('message', (channel, message) => {
    if (channel === 'job-events') {
        io.emit('job-update', JSON.parse(message));
    }
});

// 2. STATISTICAL EVALUATION PIPELINE: Math Guarding for Tail Percentile Computations
setInterval(async () => {
    try {
        const dataLog = await redisProducer.hgetall('job:metrics');
        const processingMetrics = Object.values(dataLog).map(JSON.parse);
        
        if (processingMetrics.length < 10) {
            // Suppress unrepresentative sample data boundaries
            io.emit('metrics-disabled', { sampleCount: processingMetrics.length });
            return;
        }

        const runtimes = processingMetrics.map(m => m.duration).sort((a, b) => a - b);
        const N = runtimes.length;

        // Nearest-Rank Percentile Computation Methodology
        const getPercentile = (p) => {
            const index = Math.ceil((p / 100) * N) - 1;
            return runtimes[Math.max(0, Math.min(index, N - 1))];
        };

        io.emit('metrics-update', {
            p50: getPercentile(50),
            p95: getPercentile(95),
            p99: getPercentile(99),
            sampleCount: N
        });
    } catch (err) {
        console.error(`Metrics Engine Processing Interruption: ${err.message}`);
    }
}, 1000);

server.listen(PORT, () => console.log(`API Producer Engine routing on port ${PORT}`));