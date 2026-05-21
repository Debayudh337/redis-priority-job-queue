// worker.js
const IORedis = require('ioredis');

const REDIS_URL = 'redis://127.0.0.1:6379';
const redisBlock = new IORedis(REDIS_URL, { maxRetriesPerRequest: null });
const redisClient = new IORedis(REDIS_URL);

const CONSUMER_ID = `ComputeNode-Thread-PID[${process.pid}]`;
console.log(`[Lifecycle] Worker Node ${CONSUMER_ID} attached to backend execution layer...`);

function executeTrueMatrixCompute(size) {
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

async function startExecutionLoop() {
    while (true) {
        let taskResponse;
        try {
            /* 1. ATOMIC PRIORITY SELECTION BLOCK
               BZPOPMAX blocks until an element is populated in the sorted set.
               It pops the highest score element atomically, returning: [Key, Member, Score]
            */
            taskResponse = await redisBlock.bzpopmax('queue:priority', 0);
            if (!taskResponse) continue;

            const [key, jobPayload, priorityScore] = taskResponse;
            const jobData = JSON.parse(jobPayload);
            
            // Fault Tolerance Step: Drop immediately inside active processing registry cache
            await redisClient.hset('queue:processing', jobData.id, jobPayload);

            console.log(`[${CONSUMER_ID}] Extracted Job #${jobData.id} [Priority Weights: ${priorityScore}]`);
            
            // 2. PUB/SUB COMMUNICATION PATHWAY: Event push without circular socket mapping
            await redisClient.publish('job-events', JSON.stringify({
                id: jobData.id, status: 'processing', progress: 15, node: CONSUMER_ID, priority: priorityScore
            }));

            // Induced Hardware Exception Routine
            if (jobData.triggerFailure && !jobData.retryHistory) {
                jobData.retryHistory = 1;
                throw new Error('HardwareExecutionFault: Vector registers voltage drop instability');
            }

            // Execute true algorithmic computation workload loops
            executeTrueMatrixCompute(jobData.size);
            await redisClient.publish('job-events', JSON.stringify({
                id: jobData.id, status: 'processing', progress: 65, node: CONSUMER_ID, priority: priorityScore
            }));

            executeTrueMatrixCompute(jobData.size); 

            const completionMarker = Date.now();
            const executionDuration = completionMarker - jobData.timestamp;

            // Log quantitative duration states back into persistent data frames
            await redisClient.hset('job:metrics', jobData.id, JSON.stringify({ id: jobData.id, duration: executionDuration }));
            
            // Atomic transaction completion: Remove job record from active processing block cache
            await redisClient.hdel('queue:processing', jobData.id);
            
            await redisClient.publish('job-events', JSON.stringify({
                id: jobData.id, status: 'completed', progress: 100, node: CONSUMER_ID, priority: priorityScore
            }));

        } catch (error) {
            if (taskResponse) {
                const jobPayload = taskResponse[1];
                const failedJobData = JSON.parse(jobPayload);
                failedJobData.retryHistory = (failedJobData.retryHistory || 0) + 1;

                // Evict failing execution metadata tracking structures from normal tracking indexes
                await redisClient.hdel('queue:processing', failedJobData.id);

                if (failedJobData.retryHistory <= 3) {
                    // 3. FIXED BUG: True Exponential Backoff Formulation Delay Execution Paths
                    const backoffTime = 1000 * Math.pow(2, failedJobData.retryHistory - 1);
                    console.warn(`[Retry Engine] Operational fault on #${failedJobData.id}. Scheduling backoff delay: ${backoffTime}ms`);
                    
                    await redisClient.publish('job-events', JSON.stringify({
                        id: failedJobData.id, status: `retrying (Backoff Delay: ${backoffTime}ms)`, progress: 0, node: CONSUMER_ID
                    }));

                    await new Promise(resolve => setTimeout(resolve, backoffTime));
                    
                    // Re-inject payload array structures back to priority scheduling heap
                    await redisClient.zadd('queue:priority', failedJobData.priority, JSON.stringify(failedJobData));
                } else {
                    // 4. THE RETRY SINK ARCHITECTURE: Moving Dead Jobs to the Dead-Letter Queue
                    console.error(`[Fatal System Interruption] Job #${failedJobData.id} completely exhausted execution bounds.`);
                    await redisClient.lpush('queue:dead-letter', JSON.stringify({
                        ...failedJobData,
                        fatalTerminationReason: error.message,
                        terminatedAt: Date.now()
                    }));

                    await redisClient.publish('job-events', JSON.stringify({
                        id: failedJobData.id, status: 'failed (Logged to DLQ)', progress: 0, node: CONSUMER_ID
                    }));
                }
            }
        }
    }
}

startExecutionLoop();