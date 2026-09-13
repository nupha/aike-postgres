function rss() {
  return (process.memoryUsage().rss / 1e6).toFixed(1);
}
async function churn(n) {
  for (let i = 0; i < n; i++) await Promise.resolve();
}
console.log(`start rss=${rss()}MB`);
for (let r = 0; r < 8; r++) {
  await churn(10000);
  Aike.gc();
  console.log(`round ${r}: after 10k awaits + gc, rss=${rss()}MB`);
}
