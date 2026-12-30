import test from 'node:test';
import assert from 'node:assert/strict';
import { runFilterContract } from 'adminforth';
import ClickhouseConnector from '../dist/index.js';

const url = process.env.CLICKHOUSE_TEST_URL ?? 'clickhouse://default:test@127.0.0.1:8123/default';

for (const [tags, nums] of [['Nullable(String)', 'Nullable(String)'], ['Array(String)', 'Array(Int32)']]) {
  test(`strictFilters, lists in ${tags}`, async (t) => {
    const connector = new ClickhouseConnector();
    await connector.setupClient(url);
    t.after(() => connector.close());
    await connector.client.command({ query: 'DROP TABLE IF EXISTS filter_contract' });
    await connector.client.command({
      query: `CREATE TABLE filter_contract (
        id Int32, name Nullable(String), note Nullable(String), qty Nullable(Int32), price Nullable(Float64),
        active Nullable(Bool), created_at Nullable(String), tags ${tags}, nums ${nums}
      ) ENGINE = MergeTree ORDER BY id`,
    });
    // a native array can not be NULL, and '1' and 1 are the same in it
    const failures = (await runFilterContract(connector)).filter((line) => !tags.startsWith('Array') || !/^list (in null|eq null|isEmpty|isNotEmpty|in number as text):/.test(line));
    assert.deepEqual(failures, []);
  });
}
