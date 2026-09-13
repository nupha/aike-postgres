import { Database } from "postgres";

const db = new Database("postgres://test:test@192.168.0.5:5432/testing", {
  maxSize: 8,
});

for (let i = 0; i < 100; i++) await db.queryOne("SELECT 1 AS n");

for (let round = 0; round < 3; round++) {
  const SEQ = 2000;
  let t = Date.now();
  for (let i = 0; i < SEQ; i++) await db.queryOne("SELECT 1 AS n");
  let d = Date.now() - t;
  console.log(`seq  ${SEQ}: ${d}ms  ${((SEQ / d) * 1000).toFixed(0)} ops/s`);

  const CONC = 2000;
  t = Date.now();
  await Promise.all(
    Array.from({ length: CONC }, () => db.queryOne("SELECT 1 AS n")),
  );
  d = Date.now() - t;
  console.log(`conc ${CONC}: ${d}ms  ${((CONC / d) * 1000).toFixed(0)} ops/s`);
}

await db.close();
