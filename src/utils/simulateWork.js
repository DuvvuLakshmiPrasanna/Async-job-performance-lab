/**
 * Returns a random integer duration (in ms) between min and max (inclusive),
 * used to simulate the "report generation" work for both the Cron and
 * Queue pathways.
 */
function randomWorkDuration(min, max) {
  return Math.floor(Math.random() * (max - min + 1)) + min;
}

/**
 * Promise-based sleep helper.
 */
function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

module.exports = { randomWorkDuration, sleep };
