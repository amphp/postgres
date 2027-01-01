<?php declare(strict_types=1);

namespace Amp\Postgres\Test;

use Amp\Postgres\PgSqlConnection;
use Amp\Postgres\PostgresConfig;
use Amp\Postgres\PostgresLink;
use Revolt\EventLoop;

/**
 * @requires extension pgsql
 */
class PgSqlConnectionTest extends AbstractConnectionTest
{
    protected ?\PgSql\Connection $handle = null;

    public function createLink(string $connectionString): PostgresLink
    {
        if (EventLoop::getDriver()->getHandle() instanceof \EvLoop) {
            $this->markTestSkipped("ext-pgsql is not compatible with pecl-ev");
        }

        $this->handle = \pg_connect($connectionString);
        $socket = \pg_socket($this->handle);

        \pg_query($this->handle, self::DROP_QUERY);

        $result = \pg_query($this->handle, self::CREATE_QUERY);

        if (!$result) {
            $this->fail('Could not create test table.');
        }

        $connection = $this->newConnection(
            PgSqlConnection::class,
            $this->handle,
            $socket,
            'mock-connection',
            PostgresConfig::fromString($connectionString),
        );

        foreach ($this->getParams() as $row) {
            $result = \pg_query_params(
                $this->handle,
                self::INSERT_QUERY,
                \array_map(fn ($data) => $this->encodeParam($connection, $data), $row),
            );

            if (!$result) {
                $this->fail('Could not insert test data.');
            }
        }

        return $connection;
    }

    public function testDuplicateColumnNamesUseLastTypedValue(): void
    {
        $result = $this->executor->query(
            'SELECT i AS id, i AS value, (i % 2 = 0) AS value, NULL::int AS missing FROM generate_series(1, 2) AS i'
        );

        self::assertSame(['id' => 1, 'value' => false, 'missing' => null], $result->fetchRow());
        self::assertSame(['id' => 2, 'value' => true, 'missing' => null], $result->fetchRow());
        self::assertNull($result->fetchRow());
    }

    public function tearDown(): void
    {
        \pg_cancel_query($this->handle); // Cancel any outstanding query.
        \pg_get_result($this->handle); // Consume any leftover results from test.
        \pg_query($this->handle, "ROLLBACK");
        \pg_query($this->handle, self::DROP_QUERY);
        \pg_close($this->handle);

        $this->handle = null;

        parent::tearDown();
    }
}
