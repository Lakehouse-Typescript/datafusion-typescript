import { SessionContext, f } from 'datafusion-typescript';

const ctx = new SessionContext();
const orders = ctx.fromRows([
  { id: 1, city: 'Paris', price: 20.5, day: new Date('2026-01-05') },
  { id: 2, city: 'Oslo', price: 12, day: new Date('2026-01-06') },
  { id: 3, city: 'Paris', price: 7.25, day: new Date('2026-02-01') },
]);

const sales = await orders
  .filter((o) => o.price.gt(10))
  .aggregate(['city'], (o) => ({ total: f.sum(o.price), orders: f.count() }))
  .sort((s) => s.total.desc())
  .toRows();
// sales: { city: string; total: number | null; orders: number }[]
console.log(sales);

// Query the original rows with a bound city parameter.
ctx.register('orders', orders);
const city = 'Paris';
await ctx.sql`SELECT day, sum(price) OVER (ORDER BY day) AS so_far FROM orders WHERE city = ${city}`.show();
