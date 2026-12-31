import { IAdminForthDataSourceConnector, IAdminForthSingleFilter, IAdminForthAndOrFilter, AdminForthResource, AdminForthResourceColumn, IAggregationRule, IGroupByRule, IGroupByDateTrunc, IGroupByField, AdminForthBaseConnector } from 'adminforth';
import dayjs from 'dayjs';
import utc from 'dayjs/plugin/utc.js';
import { createClient } from '@clickhouse/client'

import { AdminForthDataTypes, AdminForthFilterOperators, AdminForthSortDirections } from 'adminforth';
import { afLogger, checkIfFieldIsInsideResourceColumns } from 'adminforth';
import type { SqlDialect } from 'adminforth';

dayjs.extend(utc);

const PLACEHOLDER_RE = /\$\?/g;

const quote = (name: string) => '`' + name.replace(/[\\`]/g, '\\$&') + '`';

// a value typed as Decimal(P, S) of the column would be cut to S digits, so the rest of the 76 digits goes to decimals
const strictValueType = (type: string) => {
  const decimal = type.match(/^(?:Nullable\()?Decimal\((\d+), *(\d+)\)\)?$/);
  return decimal ? `Decimal(76, ${Math.max(+decimal[2], 76 - Math.max(+decimal[1] - +decimal[2], 38))})` : type;
};

// LIKE of ClickHouse has no ESCAPE clause, a backslash always escapes
const strictLike = (operator: string) => (field: string, pattern: () => string, _text: () => string, column: any) =>
  column._underlineType.startsWith('Array(')
    ? `arrayExists(item -> toString(item) ${operator} ${pattern()}, ${field})`
    : `toString(${field}) ${operator} ${pattern()}`;

const strictDialect: SqlDialect = {
  placeholder: (index, column: any, role) => `{p${index}:${{ value: strictValueType(column._underlineType), text: 'String', items: 'Array(String)' }[role]}}`,
  quoteIdentifier: quote,
  like: strictLike('LIKE'),
  ilike: strictLike('ILIKE'),
  containsAny: (field, items, column: any, bind) => column._underlineType.startsWith('Array(')
    ? `hasAny(${field}, CAST(${bind(items.map(String))} AS ${column._underlineType}))`
    : `hasAny(JSONExtractArrayRaw(ifNull(${field}, '')), ${bind(items.map((item) => JSON.stringify(item)))})`,
  savesNullAsText: (column: any) => /^(Nullable\()?(Fixed)?String/.test(column._underlineType),
};

class ClickhouseConnector extends AdminForthBaseConnector implements IAdminForthDataSourceConnector {
  supportsStrictFilters = true;

  dbName: string = '';
  url: string = '';
  client: any;
  
  async setupClient(url: string): Promise<void> {
    this.dbName = new URL(url).pathname.replace('/', '');
    this.url = url;
    // create connection here
    this.client = createClient({
      url: url.replace('clickhouse://', 'http://'),
      clickhouse_settings: {
        // Allows to insert serialized JS Dates (such as '2023-12-06T10:54:48.000Z')
        date_time_input_format: 'best_effort',

        // Recommended for cluster usage to avoid situations where a query processing error occurred after the response code, 
        // and HTTP headers were already sent to the client.
        // See https://clickhouse.com/docs/en/interfaces/http/#response-buffering
        wait_end_of_query: 1,
      },
      // log:{
      //   level: ClickHouseLogLevel.TRACE,
      // }
    });
  }

  // Quoted names of the configured tables, filled in discoverFields. The configured name may have a database: 'otherdb.items'
  private quotedTables: Record<string, string> = {};

  private quoteTable(table: string): string {
    return this.quotedTables[table] ?? `${quote(this.dbName)}.${quote(table)}`;
  }

  async getAllTables(): Promise<Array<string>> {
    const res = await this.client.query({
        query: `
            SELECT name
            FROM system.tables
            WHERE database = '${this.dbName}'
        `,
        format: 'JSON',
    });
    const jsonResult = await res.json();
    return jsonResult.data.map((row: any) => row.name);
  }
  
  async getAllColumnsInTable(tableName: string): Promise<Array<{ name: string; sampleValue?: any }>> {
    const res = await this.client.query({
      query: `
        SELECT name
        FROM system.columns
        WHERE database = '${this.dbName}' AND table = {table:String}
      `,
      format: 'JSON',
      query_params: {
        table: tableName,
      },
    });
  
    const jsonResult = await res.json() as any;
    const orderByField = ['updated_at', 'created_at', 'id'].find(f =>
      jsonResult.data.some((col: any) => col.name === f)
    );
  
    let sampleRow: any = {};
    if (orderByField) {
      const sampleRes = await this.client.query({
        query: `SELECT * FROM ${this.quoteTable(tableName)} ORDER BY ${orderByField} DESC LIMIT 1`,
        format: 'JSON',
      });
      const sampleJson = await sampleRes.json();
      sampleRow = sampleJson.data?.[0] ?? {};
    } else {
      const sampleRes = await this.client.query({
        query: `SELECT * FROM ${this.quoteTable(tableName)} LIMIT 1`,
        format: 'JSON',
      });
      const sampleJson = await sampleRes.json();
      sampleRow = sampleJson.data?.[0] ?? {};
    }
  
    return jsonResult.data.map((col: any) => ({
      name: col.name,
      sampleValue: (sampleRow as any)[col.name],
    }));
  }

  async isDatabaseEmpty(): Promise<boolean> {
    const res = await this.client.query({
      query: `
        SELECT database, name, engine
        FROM system.tables
        WHERE database = {database:String}
          AND database NOT IN ('system', 'information_schema', 'INFORMATION_SCHEMA')
          AND is_temporary = 0
        LIMIT 1
      `,
      format: 'JSONEachRow',
      query_params: {
        database: this.dbName,
      },
    });
    const rows = await res.json();
    return rows.length === 0;
  }

    async discoverFields(resource: AdminForthResource): Promise<{[key: string]: AdminForthResourceColumn}> {
        const tableName = resource.table;

        let rows: any;
        try {
          const q = await this.client.query({
            query: `SELECT * FROM system.columns WHERE (database = {database:String} AND table = {table:String}) OR concat(database, '.', table) = {table:String}`,
            query_params: { database: this.dbName, table: tableName },
            format: 'JSONEachRow',
          });
          rows = await q.json();
          // a table of the own database can have a dot in its name too
          const { database, table } = rows.find((row: any) => row.table === tableName) ?? rows[0] ?? {};
          rows = rows.filter((row: any) => row.database === database && row.table === table);
          if (rows.length) {
            this.quotedTables[tableName] = `${quote(database)}.${quote(table)}`;
          }
        } catch (e) {
          afLogger.error(` 🛑Error connecting to ClickHouse data source '${resource.dataSource}': ${e}`);
          //@ts-ignore
          return null;
        }

        const fieldTypes: {[key: string]: any} = {};
        rows.forEach((row: any) => {
          const field: any = {};
          const baseType = row.type;
          if (baseType.startsWith('Int') || baseType.startsWith('UInt')) {
            field.type = AdminForthDataTypes.INTEGER;
          } else if (baseType === 'FixedString' || baseType === 'String') {
            field.type = AdminForthDataTypes.STRING;
            // TODO
            // const length = baseType.match(/\d+/g);
            // field.maxLength = length ? parseInt(length[0]) : null;
          } else if (baseType == 'UUID') {
            field.type = AdminForthDataTypes.STRING;
          } else if (baseType.startsWith('Decimal')) {
            field.type = AdminForthDataTypes.DECIMAL;
            const [precision, scale] = baseType.match(/\d+/g);
            field.precision = parseInt(precision);
            field.scale = parseInt(scale);
          } else if (baseType.startsWith('Float')) {
            field.type = AdminForthDataTypes.FLOAT;
          } else if (baseType == 'DateTime64' || baseType == 'DateTime' || baseType.startsWith('DateTime64(')) {
            field.type = AdminForthDataTypes.DATETIME;
          } else if (baseType == 'Date' || baseType == 'Date64') {
            field.type = AdminForthDataTypes.DATE;
          } else if (baseType == 'Boolean' || baseType == 'Bool') {
            field.type = AdminForthDataTypes.BOOLEAN;
            field._underlineType = 'boolean';
          } else {
            field.type = 'unknown'
          }
          field._underlineType = baseType;
          field._baseTypeDebug = baseType;
          field.required = row.notnull == 1;
          // no field.primaryKey: values of a ClickHouse primary key repeat, the resource config must name a unique column
          field.default = row.dflt_value;
          (fieldTypes as any)[row.name] = field
        });
        return fieldTypes;
    }

    getFieldValue(field: AdminForthResourceColumn, value: any): any {
      if (field.type == AdminForthDataTypes.DATETIME) {
        if (!value) {
          return null;
        }
        if ((field._underlineType as string).startsWith('Int') || (field._underlineType as string).startsWith('UInt')) {
          return dayjs.unix(+value).toISOString();
        } else if ((field._underlineType as string).startsWith('DateTime') 
            || (field._underlineType as string).startsWith('String') 
            || (field._underlineType as string).startsWith('FixedString')
            || (field._underlineType as string).startsWith('Nullable(String)')
            || (field._underlineType as string).startsWith('Nullable(FixedString)')) {
          const v = dayjs(value).toISOString();
          return v;
        } else {
          throw new Error(`AdminForth does not support row type: ${field._underlineType} for timestamps, use VARCHAR (with iso strings) or TIMESTAMP/INT (with unix timestamps). Issue in field "${field.name}"`);
        }
      } else if (field.type == AdminForthDataTypes.DATE) {
        if (!value) {
          return null;
        }
        return dayjs.utc(value).format('YYYY-MM-DD');
      } else if (field.type == AdminForthDataTypes.BOOLEAN) {
        return value === null ? null : !!value;
      } else if (field.type == AdminForthDataTypes.JSON) {
        if ((field._underlineType as string).startsWith('String') 
            || (field._underlineType as string).startsWith('FixedString') 
            || (field._underlineType as string).startsWith('Nullable(String)')
            || (field._underlineType as string).startsWith('Nullable(FixedString)')) {
          try {
            return JSON.parse(value);
          } catch (e) {
              return {'error': `Failed to parse JSON: ${(e as any).message}`}
          }
        } else {
          afLogger.warn(`AdminForth: JSON field is not a string but ${field._underlineType}, this is not supported yet`);
        }
      }
      return value;
    }

    setFieldValue(field: AdminForthResourceColumn, value: any): any {
      if (field.type == AdminForthDataTypes.DATETIME) {
        if (!value) {
          return null;
        }
        if ((field._underlineType as string).startsWith('Int') || (field._underlineType as string).startsWith('UInt')) {
          // value is iso string now, convert to unix timestamp
          return dayjs(value).unix();
        } else if ((field._underlineType as string).startsWith('DateTime') 
          || (field._underlineType as string).startsWith('String') 
          || (field._underlineType as string).startsWith('FixedString')
          || (field._underlineType as string).startsWith('Nullable(String)')
          || (field._underlineType as string).startsWith('Nullable(FixedString)')) {
          // ClickHouse DateTime has no offset in the literal, so keep ISO instants in UTC.
          const iso = dayjs.utc(value).format('YYYY-MM-DDTHH:mm:ss');
          return iso;
        }
      } else if (field.type == AdminForthDataTypes.BOOLEAN) {
        return  value === null ? null : (value ? true : false);
      } else if (field.type == AdminForthDataTypes.JSON) {
        // check underline type is text or string
        if ((field._underlineType as string).startsWith('String') 
            || (field._underlineType as string).startsWith('FixedString') 
            || (field._underlineType as string).startsWith('Nullable(String)')
            || (field._underlineType as string).startsWith('Nullable(FixedString)')) {
          return JSON.stringify(value);
        } else {
          afLogger.warn(`AdminForth: JSON field is not a string/text but ${field._underlineType}, this is not supported yet`);
        }
      }

      return value;
    }

    OperatorsMap = {
      [AdminForthFilterOperators.EQ]: '=',
      [AdminForthFilterOperators.NE]: '!=',
      [AdminForthFilterOperators.GT]: '>',
      [AdminForthFilterOperators.LT]: '<',
      [AdminForthFilterOperators.GTE]: '>=',
      [AdminForthFilterOperators.LTE]: '<=',
      [AdminForthFilterOperators.LIKE]: 'LIKE',
      [AdminForthFilterOperators.ILIKE]: 'ILIKE',
      [AdminForthFilterOperators.IN]: 'IN',
      [AdminForthFilterOperators.NIN]: 'NOT IN',
      [AdminForthFilterOperators.AND]: 'AND',
      [AdminForthFilterOperators.OR]: 'OR',
      [AdminForthFilterOperators.IS_EMPTY]: 'IS NULL',
      [AdminForthFilterOperators.IS_NOT_EMPTY]: 'IS NOT NULL',
    };

    SortDirectionsMap = {
      [AdminForthSortDirections.asc]: 'ASC',
      [AdminForthSortDirections.desc]: 'DESC',
    };

    isArrayType(underlineType: string): boolean {
      return underlineType.startsWith('Array(') || underlineType.startsWith('Nullable(Array(');
    }

    isNullableType(underlineType: string): boolean {
      return underlineType.startsWith('Nullable(');
    }

    isStringLikeType(underlineType: string): boolean {
      return underlineType.startsWith('String')
        || underlineType.startsWith('FixedString')
        || underlineType.startsWith('Nullable(String)')
        || underlineType.startsWith('Nullable(FixedString)');
    }
  
    getFilterString(resource: AdminForthResource, filter: IAdminForthSingleFilter | IAdminForthAndOrFilter): string {
      if ((filter as IAdminForthSingleFilter).field) {
        // Field-to-field comparison support
        if ((filter as IAdminForthSingleFilter).rightField) {
          const left = (filter as IAdminForthSingleFilter).field;
          const right = (filter as IAdminForthSingleFilter).rightField;
          const operator = this.OperatorsMap[(filter.operator as any) as keyof typeof this.OperatorsMap];
          return `${quote(left!)} ${operator} ${quote(right!)}`;
        }
        // filter is a Single filter
        const column = resource.dataSourceColumns.find((col) => col.name == (filter as IAdminForthSingleFilter).field);
        let field = quote((filter as IAdminForthSingleFilter).field!);
        let placeholder = `{f$?:${(column as any)?._underlineType}}`;
        let operator = this.OperatorsMap[(filter.operator as any) as keyof typeof this.OperatorsMap];

        // Handle IS_EMPTY and IS_NOT_EMPTY operators
        if (filter.operator == AdminForthFilterOperators.IS_EMPTY || filter.operator == AdminForthFilterOperators.IS_NOT_EMPTY) {
          return `${field} ${operator}`;
        }

        if ((filter.operator == AdminForthFilterOperators.LIKE || filter.operator == AdminForthFilterOperators.ILIKE)
            && (column as any)?.isArray?.enabled) {
          placeholder = '{f$?:String}';

          if (this.isArrayType((column as any)?._underlineType)) {
            const arrayField = this.isNullableType((column as any)?._underlineType) ? `assumeNotNull(${field})` : field;
            const arrayMatch = `arrayExists(item -> toString(item) ${operator} ${placeholder}, ${arrayField})`;
            return this.isNullableType((column as any)?._underlineType)
              ? `${field} IS NOT NULL AND ${arrayMatch}`
              : arrayMatch;
          }

          if (this.isStringLikeType((column as any)?._underlineType)) {
            return `${field} ${operator} ${placeholder}`;
          }
        }

        if ((filter.operator == AdminForthFilterOperators.IN || filter.operator == AdminForthFilterOperators.NIN)
            && (column as any)?.isArray?.enabled
            && this.isArrayType((column as any)?._underlineType)) {
          const itemType = (column as any)?._underlineType
            .replace(/^Nullable\(/, '')
            .match(/^Array\((.*)\)$/)?.[1];

          if (!itemType) {
            throw new Error(`Unable to determine item type for array field '${(column as any)?.name}' with type '${(column as any)?._underlineType}'`);
          }

          placeholder = `{f$?:Array(${itemType})}`;
          const arrayField = this.isNullableType((column as any)?._underlineType) ? `assumeNotNull(${field})` : field;
          const hasAnyExpression = `hasAny(${arrayField}, ${placeholder})`;

          if (filter.operator == AdminForthFilterOperators.NIN) {
            return this.isNullableType((column as any)?._underlineType)
              ? `(${field} IS NULL OR NOT ${hasAnyExpression})`
              : `NOT ${hasAnyExpression}`;
          }

          return this.isNullableType((column as any)?._underlineType)
            ? `${field} IS NOT NULL AND ${hasAnyExpression}`
            : hasAnyExpression;
        }

        if ((column as any)?._underlineType?.startsWith('Decimal')) {
          field = `toDecimal64(${field}, 8)`;
          placeholder = `toDecimal64({f$?:String}, 8)`;
        }

        if ((filter.operator == AdminForthFilterOperators.LIKE || filter.operator == AdminForthFilterOperators.ILIKE) && (column as any)?._underlineType == 'UUID') {
          placeholder = '{f$?:String}';
          field = `toString(${field})`;
        }
        if (filter.operator == AdminForthFilterOperators.IN || filter.operator == AdminForthFilterOperators.NIN) {
          placeholder = `(${((filter as IAdminForthSingleFilter).value as any[]).map((_,  j) => `{p$?:${(column as any)?._underlineType}}`).join(', ')})`;
        } else if (filter.operator == AdminForthFilterOperators.EQ && filter.value === null) {
          operator = 'IS';
          placeholder = 'NULL';
        } else if (filter.operator == AdminForthFilterOperators.NE) {
          if (filter.value === null) {
            operator = 'IS NOT';
            placeholder = 'NULL';
          } else {
            // for not equal, we need to add a null check
            // because nullish field will not match != value
            placeholder = `${placeholder} OR ${field} IS NULL)`;
            field = `(${field}`;
          }
        }

        return `${field} ${operator} ${placeholder}`;
      }

      // filter is a single insecure raw sql
      if ((filter as IAdminForthSingleFilter).insecureRawSQL) {
        return (filter as IAdminForthSingleFilter).insecureRawSQL as string;
      }

      // filter is a AndOr filter
      return (filter as IAdminForthAndOrFilter).subFilters.map((f) => {
        if ((f as IAdminForthSingleFilter).field || (f as IAdminForthSingleFilter).insecureRawSQL) {
          // subFilter is a Single filter
          return this.getFilterString(resource, f);
        }

        // subFilter is a AndOr filter - add parentheses
        return `(${this.getFilterString(resource, f)})`;
      }).join(` ${this.OperatorsMap[(filter.operator as any) as keyof typeof this.OperatorsMap]} `);
    }
    
    getFilterParams(resource: AdminForthResource, filter: IAdminForthSingleFilter | IAdminForthAndOrFilter): any[] {
      if ((filter as IAdminForthSingleFilter).field) {
        if ((filter as IAdminForthSingleFilter).rightField) {
          // No params for field-to-field comparisons
          return [];
        }
        // filter is a Single filter
        const column = resource.dataSourceColumns.find((col) => col.name == (filter as IAdminForthSingleFilter).field);
        
        // Handle IS_EMPTY and IS_NOT_EMPTY operators - no params needed
        if (filter.operator == AdminForthFilterOperators.IS_EMPTY || filter.operator == AdminForthFilterOperators.IS_NOT_EMPTY) {
          return [];
        } else if (filter.operator == AdminForthFilterOperators.LIKE || filter.operator == AdminForthFilterOperators.ILIKE) {
          return [{ 'f': `%${filter.value}%` }];
        } else if (filter.operator == AdminForthFilterOperators.IN || filter.operator == AdminForthFilterOperators.NIN) {
          if (column?.isArray?.enabled && this.isArrayType((column as any)?._underlineType)) {
            return [{ 'f': filter.value }];
          }
          return [{ 'p': filter.value }];
        } else if (filter.operator == AdminForthFilterOperators.EQ && filter.value === null) {
          // there is no param for IS NULL filter
          return [];
        } else if (filter.operator == AdminForthFilterOperators.NE && filter.value === null) {
          // there is no param for IS NOT NULL filter
          return [];
        } else {
          return [{ 'f': (filter as IAdminForthSingleFilter).value }];
        }
      }

      // filter is a Single insecure raw sql
      if ((filter as IAdminForthSingleFilter).insecureRawSQL) {
        return [];
      }

      // filter is a AndOrFilter
      // flatMap, not reduce with concat: concat copies the whole accumulator per subfilter, quadratic for an OR of many ids
      return (filter as IAdminForthAndOrFilter).subFilters.flatMap((f) => this.getFilterParams(resource, f));
    }

    whereParams(resource: AdminForthResource, filters: IAdminForthAndOrFilter): any {
      if (filters.subFilters.length === 0) {
        return {};
      }
      const paramsArray = this.getFilterParams(resource, filters);
      const params = paramsArray.reduce((acc, param, paramIndex) => {
        if (param.f !== undefined) {
          acc[`f${paramIndex}`] = param.f;
        }
        else if (param.p !== undefined) {
          param.p.forEach((paramValue: any, paramValueIndex: number) => acc[`p${paramIndex}_${paramValueIndex}`] = paramValue);
        }

        return acc;
      }, {});

      return params;
  }

    whereClause(
      resource: AdminForthResource,
      filters: IAdminForthAndOrFilter
    ): {
      where: string,
      params: any,
    } {
      if (this.strictFilters) {
        const { sql, params } = this.compileSqlFilter(filters, resource, strictDialect);
        return { where: `WHERE ${sql}`, params: Object.fromEntries(params.map((value, index) => [`p${index}`, value])) };
      }
      if (filters.subFilters.length === 0) {
        return {
          where: '',
          params: {},
        }
      }
      const params = this.whereParams(resource, filters);
      // remove first char of key (will be "f" or "p") to leave only index
      const keyIndexes = Object.keys(params).map((paramKey) => paramKey.substring(1));
      // one pass: a replace per value rescans the whole SQL, quadratic for a large IN list
      let paramIndex = 0;
      const where = `WHERE ${this.getFilterString(resource, filters)}`
        .replace(PLACEHOLDER_RE, () => keyIndexes[paramIndex++]);

      return { where, params };
    }

    async getAggregateWithOriginalTypes({ resource, filters, aggregations, groupBy }: {
      resource: AdminForthResource;
      filters: IAdminForthAndOrFilter;
      aggregations: { [alias: string]: IAggregationRule };
      groupBy?: IGroupByRule | IGroupByRule[];
    }): Promise <Array<{ group?: string, [key: string]: any }>> {

      const tableName = this.quoteTable(resource.table);

      const selectParts: string[] = [];
      const groupExprs: string[] = [];
      const groupByRules = this.normalizeGroupByRules(groupBy);
      let settings = '';

      for (const [index, groupByRule] of groupByRules.entries()) {
        let groupExpr: string;
        if (groupByRule.type === 'date_trunc') {
        const g = groupByRule as IGroupByDateTrunc;
        const tz = g.timezone ?? 'UTC';

        const type = resource.dataSourceColumns.find((c) => c.name === g.field)?._underlineType as string;
        const field = /\bDate(32)?\b/.test(type) ? quote(g.field) : `toTimeZone(${quote(g.field)}, '${tz}')`;
        if (/\bDate32\b/.test(type)) {
          // without it dates before 1970 wrap around to 2114
          settings = 'SETTINGS enable_extended_results_for_datetime_functions = 1';
        }

        switch (g.truncation) {
          case 'day': groupExpr = `toDate32(toStartOfDay(${field}))`; break;
          case 'month': groupExpr = `toDate32(toStartOfMonth(${field}))`; break;
          case 'week': groupExpr = `toDate32(toStartOfWeek(${field}))`; break;
          case 'year': groupExpr = `toDate32(toStartOfYear(${field}))`; break;
        }
      } else {
        const g = groupByRule as IGroupByField;
        groupExpr = quote(g.field);
      }
        groupExprs.push(groupExpr);
        selectParts.push(`${groupExpr} AS \`${this.getGroupByResultAlias(groupByRule, index, groupByRules.length)}\``);
      }

      for (const [alias, rule] of Object.entries(aggregations)) {
        switch (rule.operation) {
          case 'count': selectParts.push(`toFloat64(count()) AS \`${alias}\``); break;
          case 'count_distinct': selectParts.push(`toFloat64(uniqExact(${quote(rule.field!)})) AS \`${alias}\``); break;
          case 'sum': selectParts.push(`sum(${quote(rule.field!)}) AS \`${alias}\``); break;
          case 'avg': selectParts.push(`avg(${quote(rule.field!)}) AS \`${alias}\``); break;
          case 'min': selectParts.push(`min(${quote(rule.field!)}) AS \`${alias}\``); break;
          case 'max': selectParts.push(`max(${quote(rule.field!)}) AS \`${alias}\``); break;
          case 'median': selectParts.push(`quantile(0.5)(${quote(rule.field!)}) AS \`${alias}\``); break;
        }
      }

      const { where, params } = this.whereClause(resource, filters);

      let query = `SELECT ${selectParts.join(', ')} FROM ${tableName} ${where}`;

      if (groupExprs.length) {
        query += ` GROUP BY ${groupExprs.join(', ')} ORDER BY ${groupExprs.join(', ')} ASC ${settings}`;
      }

      const result = await this.client.query({
        query,
        format: 'JSONEachRow',
        query_params: params,
        // an alias can have the name of a column, conditions need the column
        clickhouse_settings: this.strictFilters ? { prefer_column_name_to_alias: 1 } : {},
      });

      const rows = await result.json();

      return rows.map((r: any) => ({
        group: r.group,
        ...r,
      }));
    }

    async getDataWithOriginalTypes({ resource, limit, offset, sort, filters, columns }: { 
        resource: AdminForthResource, 
        limit: number, 
        offset: number, 
        sort: { field: string, direction: AdminForthSortDirections }[], 
        filters: IAdminForthAndOrFilter,
        columns?: AdminForthResourceColumn[],
    }): Promise<Array<{ group?: string, [key: string]: any }>> {
      const selectedColumns = (columns ?? resource.dataSourceColumns).map((col) => {
        // for decimal cast to string
        if (col.type == AdminForthDataTypes.DECIMAL) {
          return `toString(${quote(col.name)}) as ${quote(col.name)}`
        }
        return quote(col.name);
      }).join(', ');
      const tableName = resource.table;

      const { where, params } = this.whereClause(resource, filters);

      if (sort.some(s => !checkIfFieldIsInsideResourceColumns(s.field, resource))) {
        throw new Error(`Invalid sort field: ${sort.find(s => !checkIfFieldIsInsideResourceColumns(s.field, resource))?.field}`);
      }

      const orderBy = sort.length ? `ORDER BY ${sort.map((s) => `${quote(s.field)} ${this.SortDirectionsMap[s.direction]}`).join(', ')}` : '';
      

      const q = `SELECT ${selectedColumns} FROM ${this.quoteTable(tableName)} ${where} ${orderBy} LIMIT {limit:Int} OFFSET {offset:Int}`;
      const d = {
        ...params,
        limit,
        offset,
      };

      const stmt = await this.client.query({
        query: q,
        format: 'JSONEachRow',
        query_params: d,
        // the list selects `toString(price) as price` for decimals, conditions need the column
        clickhouse_settings: this.strictFilters ? { prefer_column_name_to_alias: 1 } : {},
      });

      const rows = await stmt.json();

      return rows.map((row: any) => {
        const newRow: any = {};
        for (const [key, value] of Object.entries(row)) {
          (newRow as any)[key] = value;
        }
        return newRow;
      });
    }

    async getCount({
      resource,
      filters,
    }: {
      resource: AdminForthResource;
      filters: IAdminForthAndOrFilter;
    }): Promise<number> {
      const tableName = resource.table;
      let normalizedFilters = filters;

      // validate and normalize in case this method is called from dataAPI
      if (filters) {
        const filterValidation = this.validateAndNormalizeFilters(filters, resource);
        if (!filterValidation.ok) {
          throw new Error(filterValidation.error);
        }
        normalizedFilters = filterValidation.normalizedFilters as IAdminForthAndOrFilter;
      }
      const { where, params } = this.whereClause(resource, normalizedFilters);

      const countQ = await this.client.query({
        // no alias: a column can have its name, and conditions would find the alias
        query: `SELECT COUNT(*) FROM ${this.quoteTable(tableName)} ${where}`,
        format: 'JSONCompactEachRow',
        query_params: params,
      });
      const countResp = await countQ.json()
      return +countResp[0][0];
    }

    async getMinMaxForColumnsWithOriginalTypes({ resource, columns }: { resource: AdminForthResource, columns: AdminForthResourceColumn[] }): Promise<{ [key: string]: { min: any, max: any } }> {
      const tableName = resource.table;
      const result: any = {};
      await Promise.all(columns.map(async (col) => {
        const stmt = await this.client.query({
          query: `SELECT MIN(${quote(col.name)}), MAX(${quote(col.name)}) FROM ${this.quoteTable(tableName)}`,
          format: 'JSONCompactEachRow',
        });
        const rows = await stmt.json();
        (result as any)[col.name] = {
          min: rows[0][0],
          max: rows[0][1],
        };

      }))
      return result;
    }
    async createRecordOriginalValues({ resource, record }: { resource: AdminForthResource, record: any }): Promise<string> {
      const tableName = resource.table;
      const columns = Object.keys(record);

      const knownColumns = new Set(resource.dataSourceColumns.map((col: AdminForthResourceColumn) => col.name));
      const unknownColumn = columns.find((colName) => !knownColumns.has(colName));
      if (unknownColumn) {
          throw new Error(`Invalid column name: ${unknownColumn}`);
      }

      await this.client.insert({
        database: this.dbName,
        table: this.quoteTable(tableName),
        columns: columns.map(quote),
        values: [Object.values(record)],
      });
      return '';
    }

    async updateRecordOriginalValues({ resource, recordId, newValues }: { resource: AdminForthResource, recordId: any, newValues: any }) {
      const columnsWithPlaceholders = Object.keys(newValues).map((col, i) => {
        //@ts-ignore
        return `${quote(col)} = {v${i}:${resource.dataSourceColumns.find((c) => c.name == col)._underlineType}}`
      });

      await this.client.command(
        { 
          query: `ALTER TABLE ${this.quoteTable(resource.table)} UPDATE ${columnsWithPlaceholders.join(', ')} WHERE ${quote(this.getPrimaryKey(resource))} = {recordId:${(resource.dataSourceColumns.find((c) => c.primaryKey) as any)?._underlineType}}`, 
          query_params: { ...Object.fromEntries(Object.values(newValues).map((value, i) => [`v${i}`, value])), recordId },
      }
      );
    }

    async deleteRecord({ resource, recordId }: { resource: AdminForthResource, recordId: any }): Promise<boolean> {
      const pkColumn = resource.dataSourceColumns.find((col) => col.primaryKey);
      const res = await this.client.command(
        { 
          query: `ALTER TABLE ${this.quoteTable(resource.table)} DELETE WHERE ${
            //@ts-ignore
            quote(pkColumn.name)
            //@ts-ignore
          } = {recordId:${pkColumn._underlineType}}`, 
          query_params: { recordId },
        }
      );
      // todo test what is in res
      return res;
    }

    async deleteMany({ resource, recordIds }: { resource: AdminForthResource; recordIds: string[] }): Promise<number> {
        this.assertCompositePrimaryKeySupported(resource);
      const pkColumn = resource.dataSourceColumns.find((col) => col.primaryKey);
      if (!pkColumn || !recordIds || recordIds.length === 0) {
         return 0;
       }
      // each id is a field of the request, ClickHouse takes at most 1000 of them (http_max_fields)
      if (recordIds.length > 900) {
        return await this.deleteMany({ resource, recordIds: recordIds.slice(0, 900) }) + await this.deleteMany({ resource, recordIds: recordIds.slice(900) });
      }
      const paramNames = recordIds.map((_, idx) => `id${idx}`);
      const conditions = paramNames.map((name) => `${quote(pkColumn.name)} = {${name}:${pkColumn._underlineType}}`).join(' OR ');
      const queryParams = paramNames.reduce((acc, name, idx) => {acc[name] = recordIds[idx]; return acc;}, {} as Record<string, any>);
      await this.client.command({
        query: `ALTER TABLE ${this.quoteTable(resource.table)} DELETE WHERE ${conditions}`,
        query_params: queryParams,
      });
      return recordIds.length;
    }

    async close() {
      await this.client.close();
    }
}

export default ClickhouseConnector;

