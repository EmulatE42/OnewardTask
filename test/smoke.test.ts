import request from 'supertest';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';
import { createPool, migrate, type Db } from '../src/db/index.js';

let db: Db;

beforeAll(async () => {
  db = createPool(process.env.DATABASE_URL!, { max: 5 });
  await migrate(db);
});

afterAll(async () => {
  await db.end();
});

describe('setup', () => {
  it('migrates and serves /health', async () => {
    const res = await request(createApp({ db })).get('/health');
    expect(res.status).toBe(200);
    expect(res.body).toEqual({ ok: true });
  });

  it('is idempotent to migrate twice', async () => {
    await expect(migrate(db)).resolves.toBeUndefined();
  });
});
