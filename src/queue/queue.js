const { Queue } = require('bullmq');
const connection = require('../redisClient');

/**
 * The single queue used for the "Queue Pathway". Jobs are added with a
 * `priority` value (1 = highest priority, 10 = lowest) and the job's
 * BullMQ jobId is set to the corresponding `jobs.id` UUID in PostgreSQL so
 * that workers can correlate Redis jobs back to DB rows.
 */
const exportQueue = new Queue('export-queue', { connection });

module.exports = exportQueue;
