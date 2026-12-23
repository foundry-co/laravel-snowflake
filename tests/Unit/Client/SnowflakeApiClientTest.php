<?php

declare(strict_types=1);

use FoundryCo\Snowflake\Client\SnowflakeApiClient;
use Illuminate\Http\Client\Request;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Http;

function snowflakeClient(array $overrides = []): SnowflakeApiClient
{
    return new SnowflakeApiClient(array_merge([
        'account' => 'test-account',
        'warehouse' => 'TEST_WH',
        'database' => 'TEST_DB',
        'schema' => 'PUBLIC',
        'role' => 'SYSADMIN',
        'auth' => ['jwt' => [
            'user' => 'TEST_USER',
            'private_key_path' => __DIR__ . '/../../Fixtures/test_rsa_key.pem',
        ]],
    ], $overrides));
}

function fakeSnowflake(): void
{
    Http::fake([
        '*' => Http::response([
            'statementHandle' => 'handle',
            'resultSetMetaData' => ['numRows' => 0, 'rowType' => []],
            'data' => [],
        ]),
    ]);
}

function sentPayload(): array
{
    return Http::recorded()->first()[0]->data();
}

describe('interpolated bindings (the default)', function () {
    it('writes values into the statement and sends no bindings', function () {
        fakeSnowflake();

        snowflakeClient()->execute('SELECT * FROM t WHERE a = ? AND b = ?', ['x', 5]);

        expect(sentPayload())
            ->statement->toBe("SELECT * FROM t WHERE a = 'x' AND b = 5")
            ->not->toHaveKey('bindings')
            ->not->toHaveKey('parameters');
    });
});

describe('native bindings', function () {
    it('sends each value as a typed, positional binding', function () {
        fakeSnowflake();

        snowflakeClient(['native_bindings' => true])
            ->execute('SELECT ? , ?, ?, ?', ['abc', 42, 1.5, true]);

        expect(sentPayload())
            ->statement->toBe('SELECT ? , ?, ?, ?')
            ->bindings->toBe([
                '1' => ['type' => 'TEXT', 'value' => 'abc'],
                '2' => ['type' => 'FIXED', 'value' => '42'],
                '3' => ['type' => 'REAL', 'value' => '1.5'],
                '4' => ['type' => 'BOOLEAN', 'value' => 'true'],
            ]);
    });

    it('never writes a value into the statement', function () {
        fakeSnowflake();

        snowflakeClient(['native_bindings' => true])
            ->execute('SELECT * FROM t WHERE a = ?', ["x'; DROP TABLE t; --"]);

        expect(sentPayload())
            ->statement->toBe('SELECT * FROM t WHERE a = ?')
            ->bindings->toBe(['1' => ['type' => 'TEXT', 'value' => "x'; DROP TABLE t; --"]]);
    });

    it('sends an array as one JSON text binding inside PARSE_JSON', function () {
        fakeSnowflake();

        snowflakeClient(['native_bindings' => true])
            ->execute('INSERT INTO t (payload) VALUES (?)', [['a' => 1]]);

        expect(sentPayload())
            ->statement->toBe('INSERT INTO t (payload) VALUES (PARSE_JSON(?))')
            ->bindings->toBe(['1' => ['type' => 'TEXT', 'value' => '{"a":1}']]);
    });

    it('passes JSON text the caller wraps itself as text', function () {
        fakeSnowflake();

        snowflakeClient(['native_bindings' => true])
            ->execute('CALL p(P_KEYS => PARSE_JSON(?), P_MODE => ?)', ['["k1","k2"]', 'fast']);

        expect(sentPayload())
            ->statement->toBe('CALL p(P_KEYS => PARSE_JSON(?), P_MODE => ?)')
            ->bindings->toBe([
                '1' => ['type' => 'TEXT', 'value' => '["k1","k2"]'],
                '2' => ['type' => 'TEXT', 'value' => 'fast'],
            ]);
    });

    it('writes NULL into the statement and renumbers the bindings after it', function () {
        fakeSnowflake();

        snowflakeClient(['native_bindings' => true])
            ->execute('SELECT ?, ?, ?', ['a', null, 'c']);

        expect(sentPayload())
            ->statement->toBe('SELECT ?, NULL, ?')
            ->bindings->toBe([
                '1' => ['type' => 'TEXT', 'value' => 'a'],
                '2' => ['type' => 'TEXT', 'value' => 'c'],
            ]);
    });

    it('sends no bindings key for a statement without values', function () {
        fakeSnowflake();

        snowflakeClient(['native_bindings' => true])->execute('SELECT 1');

        expect(sentPayload())->not->toHaveKey('bindings');
    });
});

describe('statement parameters', function () {
    it('sends parameters from the context', function () {
        fakeSnowflake();

        snowflakeClient()->execute('SELECT 1', [], ['parameters' => ['QUERY_TAG' => 'page:x']]);

        expect(sentPayload()['parameters'])->toBe(['QUERY_TAG' => 'page:x']);
    });

    it('lets the context override configured parameters', function () {
        fakeSnowflake();

        snowflakeClient(['parameters' => ['QUERY_TAG' => 'default', 'TIMEZONE' => 'UTC']])
            ->execute('SELECT 1', [], ['parameters' => ['QUERY_TAG' => 'page:x']]);

        expect(sentPayload()['parameters'])->toBe(['QUERY_TAG' => 'page:x', 'TIMEZONE' => 'UTC']);
    });
});

describe('query tag on the connection', function () {
    it('tags every statement until cleared', function () {
        fakeSnowflake();

        $connection = DB::connection('snowflake');
        $connection->useQueryTag(['page' => 'reports/index', 'user' => '42']);
        $connection->select('SELECT 1');

        expect(sentPayload()['parameters']['QUERY_TAG'])
            ->toBe('{"page":"reports\/index","user":"42"}');

        Http::fake(['*' => Http::response(['statementHandle' => 'h', 'resultSetMetaData' => ['numRows' => 0, 'rowType' => []], 'data' => []])]);
        $connection->useQueryTag(null);
        $connection->select('SELECT 2');

        $sent = Http::recorded()->last()[0];
        expect($sent)->toBeInstanceOf(Request::class)
            ->and($sent->data())->not->toHaveKey('parameters');
    });
});
