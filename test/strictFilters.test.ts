import test from 'node:test';
import assert from 'node:assert/strict';
import { Filters, runFilterContract } from 'adminforth';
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

test('a column can be named count, min or max', async (t) => {
  const connector = new ClickhouseConnector();
  await connector.setupClient(url);
  t.after(() => connector.close());
  await connector.client.command({ query: 'CREATE OR REPLACE TABLE column_names (id Int32, count Int32, min Int32, max Int32) ENGINE = MergeTree ORDER BY id' });
  await connector.client.command({ query: 'INSERT INTO column_names VALUES (1, 5, 10, 100), (2, 20, 30, 300)' });
  const resource = { resourceId: 'column_names', table: 'column_names', columns: [], dataSourceColumns: [] } as any;
  resource.columns = resource.dataSourceColumns = Object.entries(await connector.discoverFields(resource)).map(([name, column]) => ({ ...column, name }));
  for (const strictFilters of [false, true]) {
    connector.strictFilters = strictFilters;
    const { data, total } = await connector.getData({ resource, limit: 10, offset: 0, sort: [], getTotals: true, filters: Filters.AND(Filters.GT('count', 10)) as any });
    assert.deepEqual([data.map(({ id }) => id), total], [[2], 1]);
    const columns = resource.columns.filter(({ name }: any) => name !== 'id');
    assert.deepEqual(await connector.getMinMaxForColumns({ resource, columns }), { count: { min: 5, max: 20 }, min: { min: 10, max: 30 }, max: { min: 100, max: 300 } });
  }
});
