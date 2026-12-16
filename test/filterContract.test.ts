import test from 'node:test';
import assert from 'node:assert/strict';
import { AdminForthDataTypes, AdminForthFilterOperators, AdminForthSortDirections, buildFilterContractResource, filterContractCases, filterContractRows, Filters, matchesFilter, runFilterContract } from 'adminforth';
import ClickhouseConnector from '../dist/index.js';

const url = process.env.CLICKHOUSE_TEST_URL;

// cases which need a capability the connector does not declare
const expectedSkipped: string[] = [];

// ClickHouse has no Nullable(Array): a NULL array is stored as [], so these cases see [] where the kit has NULL
const nullArrayCases = [
  'isEmpty array is NULL only',
  'isNotEmpty array includes empty arrays',
  'eq null on array column',
  'ne null on array column',
  'array in null matches NULL arrays',
];

const arrayStorages = [
  { name: 'native arrays', tags: 'Array(String)', nums: 'Array(Int32)', expectedFailed: nullArrayCases },
  { name: 'arrays as JSON text', tags: 'Nullable(String)', nums: 'Nullable(String)', expectedFailed: [] },
];

async function waitFor(check: () => Promise<boolean>, message: string, timeoutMs = 60_000) {
  const deadline = Date.now() + timeoutMs;
  while (!(await check())) {
    assert.ok(Date.now() < deadline, message);
    await new Promise((resolve) => setTimeout(resolve, 500));
  }
}

async function connect(t: any) {
  assert.ok(url, 'Set CLICKHOUSE_TEST_URL to a test database, e.g. clickhouse://test:test@localhost:8123/test');
  const connector = new ClickhouseConnector();
  await connector.setupClient(url);
  t.after(() => connector.close());
  await waitFor(
    () => connector.client.command({ query: 'SELECT 1' }).then(() => true, () => false),
    'ClickHouse at CLICKHOUSE_TEST_URL did not accept connections in 60 s',
  );
  return connector;
}

async function setup(t: any, tags: string, nums: string) {
  const connector = await connect(t);
  await connector.client.command({ query: 'DROP TABLE IF EXISTS filter_contract' });
  await connector.client.command({
    query: `CREATE TABLE filter_contract (
      id Int32, name Nullable(String), note Nullable(String), qty Nullable(Int32), price Nullable(Float64),
      active Nullable(Bool), created_at Nullable(DateTime), tags ${tags}, nums ${nums}
    ) ENGINE = MergeTree ORDER BY id`,
  });
  return { connector, resource: await buildFilterContractResource(connector) };
}

for (const storage of arrayStorages) {
  test(`filter contract, ${storage.name}`, async (t) => {
    const { connector, resource } = await setup(t, storage.tags, storage.nums);
    for (const record of filterContractRows) {
      await connector.createRecord({ resource, record, adminUser: null });
    }

    const results = await runFilterContract({ connector, resource });

    const failed = results.filter((result) => 'ok' in result && !result.ok);
    assert.deepEqual(failed.map((result) => result.name), storage.expectedFailed, JSON.stringify(failed, null, 2));
    const storedRows = filterContractRows.map((row) => ({ ...row, tags: row.tags ?? [], nums: row.nums ?? [] }));
    for (const result of failed) {
      const { filter } = filterContractCases.find((contractCase) => contractCase.name === result.name)!;
      assert.deepEqual((result as any).actual, storedRows.filter((row) => matchesFilter(row, filter, resource)).map((row) => row.id), result.name);
    }
    assert.deepEqual(results.filter((result) => 'skipped' in result).map((result) => result.name), expectedSkipped);

    const groups = await connector.aggregate({
      resource,
      filters: Filters.AND(Filters.GTE('qty', 5), Filters.NEQ('name', 'Delta')),
      aggregations: { count: { operation: 'count' }, total: { operation: 'sum', field: 'qty' }, median: { operation: 'median', field: 'qty' } },
      groupBy: { type: 'field', field: 'active' },
    });
    assert.deepEqual(
      groups.map((row) => [row.group, Number(row.count), Number(row.total)]),
      [[false, 3, 29], [true, 2, 10], [null, 1, 20]],
    );
    assert.equal(groups[1].median, 5);
    assert.deepEqual(
      await connector.getMinMaxForColumns({ resource, columns: resource.dataSourceColumns.filter((column) => column.name === 'qty') }),
      { qty: { min: 0, max: 20 } },
    );
  });
}

test('decimal filters, and filters on columns named like a select alias, in data, count and aggregate', async (t) => {
  const connector = await connect(t);
  const big = '1'.padEnd(40, '0');
  await connector.client.command({ query: 'DROP TABLE IF EXISTS filter_decimal' });
  await connector.client.command({
    query: 'CREATE TABLE filter_decimal (id Int32, price Decimal(10, 2), cost Nullable(Decimal(10, 2)), big Decimal(40, 0), count Int32) ENGINE = MergeTree ORDER BY id',
  });
  await connector.client.command({ query: `INSERT INTO filter_decimal VALUES (1, 1.50, 1.50, 1, 0), (2, 2.50, NULL, ${big}, 5), (3, 10.00, 2.00, 3, 2)` });
  const columns = [
    { name: 'id', type: AdminForthDataTypes.INTEGER, primaryKey: true },
    ...['price', 'cost', 'big'].map((name) => ({ name, type: AdminForthDataTypes.DECIMAL })),
    { name: 'count', type: AdminForthDataTypes.INTEGER },
  ];
  const base = { resourceId: 'filter_decimal', table: 'filter_decimal', options: {}, columns, dataSourceColumns: columns } as any;
  const discovered = await connector.discoverFields(base);
  const dataSourceColumns = columns.map((column) => ({ ...discovered[column.name], ...column }));
  const resource = { ...base, columns: dataSourceColumns, dataSourceColumns };
  const list = (filters: any, sort = [{ field: 'id', direction: AdminForthSortDirections.asc }]) =>
    connector.getData({ resource, filters, limit: 10, offset: 0, sort, getTotals: true });

  const { data: rows } = await list(Filters.AND());
  assert.deepEqual(rows, [
    { id: 1, price: '1.5', cost: '1.5', big: '1', count: 0 },
    { id: 2, price: '2.5', cost: null, big, count: 5 },
    { id: 3, price: '10', cost: '2', big: '3', count: 2 },
  ]);

  const cases = [
    Filters.EQ('price', '2.50'), Filters.EQ('price', '1.509'), Filters.NEQ('cost', '1.5'), Filters.NEQ('price', '1.501'),
    Filters.GT('price', 2), Filters.GTE('price', '1.505'), Filters.LT('price', '1.509'), Filters.LTE('price', '1.5'),
    Filters.IN('price', ['1.50', 10]), Filters.IN('price', ['1.509']), Filters.NOT_IN('price', ['1.50']), Filters.NOT_IN('cost', ['2']),
    Filters.GT('big', 2), Filters.GTE('big', '1.5'), Filters.LT('big', big),
    Filters.GT_FIELD('price', 'cost'), Filters.LTE_FIELD('price', 'cost'),
    { field: 'price', operator: AdminForthFilterOperators.EQ, rightField: 'cost' },
    { field: 'price', operator: AdminForthFilterOperators.NE, rightField: 'cost' },
    Filters.GT('count', 1),
  ];
  const mismatches = [];
  for (const filter of cases) {
    const filters = connector.validateAndNormalizeInputFilters(filter);
    const ids = rows.filter((row) => matchesFilter(row, filters, resource)).map((row) => row.id);
    const expected = { ids, total: ids.length, count: ids.length };
    const actual = await Promise.all([list(filters), connector.aggregate({ resource, filters, aggregations: { count: { operation: 'count' } } })]).then(
      ([{ data, total }, [{ count }]]) => ({ ids: data.map((row) => row.id), total, count: Number(count) }),
      (error) => String(error).split('\n')[0],
    );
    if (JSON.stringify(actual) !== JSON.stringify(expected)) {
      mismatches.push({ filter, expected, actual });
    }
  }
  assert.deepEqual(mismatches, []);
  assert.deepEqual((await list(Filters.AND(), [{ field: 'price', direction: AdminForthSortDirections.desc }])).data.map((row) => row.id), [3, 2, 1]);
  const groups = await connector.aggregate({
    resource,
    filters: Filters.AND(Filters.GT('id', 1), Filters.GT('price', 2)),
    aggregations: { price: { operation: 'sum', field: 'price' } },
    groupBy: { type: 'field', field: 'cost', as: 'id' },
  });
  assert.deepEqual(groups.map((row) => [row.id, Number(row.price)]), [[2, 10], [null, 2.5]]);
});

test('decimal array items are not cut to the column scale', async (t) => {
  const connector = await connect(t);
  await connector.client.command({ query: 'DROP TABLE IF EXISTS filter_decimal_items' });
  await connector.client.command({ query: 'CREATE TABLE filter_decimal_items (id Int32, prices Array(Decimal(10, 2))) ENGINE = MergeTree ORDER BY id' });
  await connector.client.command({ query: 'INSERT INTO filter_decimal_items VALUES (1, [1.51]), (2, [2.50, 3.00]), (3, [])' });
  const columns = [
    { name: 'id', type: AdminForthDataTypes.INTEGER, primaryKey: true },
    { name: 'prices', type: AdminForthDataTypes.JSON, isArray: { enabled: true, itemType: AdminForthDataTypes.DECIMAL } },
  ];
  const base = { resourceId: 'filter_decimal_items', table: 'filter_decimal_items', options: {}, columns, dataSourceColumns: columns } as any;
  const discovered = await connector.discoverFields(base);
  const dataSourceColumns = columns.map((column) => ({ ...discovered[column.name], ...column }));
  const resource = { ...base, columns: dataSourceColumns, dataSourceColumns };
  const ids = async (filter: any) => (await connector.getData({
    resource, filters: connector.validateAndNormalizeInputFilters(filter), limit: 10, offset: 0, sort: [{ field: 'id', direction: AdminForthSortDirections.asc }], getTotals: false,
  })).data.map((row) => row.id);

  assert.deepEqual(await ids(Filters.IN('prices', ['1.519'])), []);
  assert.deepEqual(await ids(Filters.IN('prices', ['1.51', 3])), [1, 2]);
  assert.deepEqual(await ids(Filters.NOT_IN('prices', ['1.519'])), [1, 2, 3]);
  assert.deepEqual(await ids(Filters.NOT_IN('prices', ['2.5'])), [1, 3]);
});

test('null array items match no in/nin value', async (t) => {
  const connector = await connect(t);
  const rows = [
    { id: 1, tags: [null, 'red'], nums: [null, 5], flags: [null, true] },
    { id: 2, tags: [''], nums: [0], flags: [false] },
    { id: 3, tags: [], nums: [], flags: [] },
    { id: 4, tags: [null], nums: [1, null], flags: [null] },
  ];
  const storages = [
    { name: 'native arrays', tags: 'Array(Nullable(String))', nums: 'Array(Nullable(Int32))', flags: 'Array(Nullable(Bool))' },
    { name: 'arrays as JSON text', tags: 'Nullable(String)', nums: 'Nullable(String)', flags: 'Nullable(String)' },
  ];
  const cases = [
    Filters.IN('tags', ['']), Filters.NOT_IN('tags', ['']), Filters.IN('tags', ['red']), Filters.NOT_IN('tags', ['red']),
    Filters.IN('nums', [0]), Filters.NOT_IN('nums', [0]), Filters.IN('nums', [5, 1]), Filters.NOT_IN('nums', [1]),
    Filters.IN('flags', [false]), Filters.NOT_IN('flags', [false]), Filters.IN('flags', [true]), Filters.NOT_IN('flags', [true]),
    Filters.IN('nums', [null]), Filters.IN('tags', [null, '']), Filters.NOT_IN('flags', [null, false]),
  ];
  const mismatches = [];
  for (const storage of storages) {
    await connector.client.command({ query: 'DROP TABLE IF EXISTS filter_null_items' });
    await connector.client.command({
      query: `CREATE TABLE filter_null_items (id Int32, tags ${storage.tags}, nums ${storage.nums}, flags ${storage.flags}) ENGINE = MergeTree ORDER BY id`,
    });
    const columns = [
      { name: 'id', type: AdminForthDataTypes.INTEGER, primaryKey: true },
      ...[['tags', AdminForthDataTypes.STRING], ['nums', AdminForthDataTypes.INTEGER], ['flags', AdminForthDataTypes.BOOLEAN]]
        .map(([name, itemType]) => ({ name, type: AdminForthDataTypes.JSON, isArray: { enabled: true, itemType } })),
    ];
    const base = { resourceId: 'filter_null_items', table: 'filter_null_items', options: {}, columns, dataSourceColumns: columns } as any;
    const discovered = await connector.discoverFields(base);
    const dataSourceColumns = columns.map((column) => ({ ...discovered[column.name], ...column }));
    const resource = { ...base, columns: dataSourceColumns, dataSourceColumns };
    for (const record of rows) {
      await connector.createRecord({ resource, record, adminUser: null });
    }
    const list = (filters: any) =>
      connector.getData({ resource, filters, limit: 10, offset: 0, sort: [{ field: 'id', direction: AdminForthSortDirections.asc }], getTotals: true });
    assert.deepEqual((await list(Filters.AND())).data, rows, storage.name);

    for (const filter of cases) {
      const filters = connector.validateAndNormalizeInputFilters(filter);
      const ids = rows.filter((row) => matchesFilter(row, filters, resource)).map((row) => row.id);
      const actual = await list(filters).then(({ data, total }) => ({ ids: data.map((row) => row.id), total }), (error) => String(error).split('\n')[0]);
      if (JSON.stringify(actual) !== JSON.stringify({ ids, total: ids.length })) {
        mismatches.push({ storage: storage.name, filter, expected: ids, actual });
      }
    }
  }
  assert.deepEqual(mismatches, []);
});

test('create, read, update and delete a record', async (t) => {
  const { connector, resource } = await setup(t, 'Array(String)', 'Array(Int32)');
  const record = { id: 100, name: 'Crud', note: 'n', qty: 1, price: 1.5, active: true, created_at: null, tags: ['a', 'b'], nums: [1] };

  const { ok, createdRecord } = await connector.createRecord({ resource, record, adminUser: null });
  assert.equal(ok, true);
  assert.deepEqual(createdRecord, record);
  assert.deepEqual(await connector.getRecordByPrimaryKey(resource, '100'), record);

  // ClickHouse runs ALTER TABLE UPDATE and DELETE as asynchronous mutations
  const updated = { ...record, name: 'Crud 2', qty: 2, tags: ['c'] };
  await connector.updateRecordOriginalValues({ resource, recordId: '100', newValues: { name: 'Crud 2', qty: 2, tags: ['c'] } });
  await waitFor(async () => (await connector.getRecordByPrimaryKey(resource, '100')).name === 'Crud 2', 'update was not applied in 30 s', 30_000);
  assert.deepEqual(await connector.getRecordByPrimaryKey(resource, '100'), updated);

  await connector.deleteRecord({ resource, recordId: '100' });
  await waitFor(async () => (await connector.getRecordByPrimaryKey(resource, '100')) === null, 'delete was not applied in 30 s', 30_000);
});
