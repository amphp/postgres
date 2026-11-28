<?php declare(strict_types=1);

namespace Amp\Postgres\Test;

use Amp\Postgres\PgSqlConnection;
use Amp\Postgres\PostgresConfig;
use Amp\Postgres\PostgresLink;
use Amp\Postgres\PostgresQueryError;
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

    public function testErrorFollowingResultIsThrown(): void
    {
        // The notice makes the server send the result before the deferred trigger fails the statement's commit.
        $this->executor->query(<<<'SQL'
            CREATE OR REPLACE FUNCTION refuse_commit() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                RAISE NOTICE 'flush';
                PERFORM pg_sleep(0.1);
                RAISE EXCEPTION 'refused at commit';
            END
            $$
            SQL);
        $this->executor->query(
            'CREATE CONSTRAINT TRIGGER refuse_commit AFTER INSERT ON test DEFERRABLE INITIALLY DEFERRED ' .
            'FOR EACH ROW EXECUTE PROCEDURE refuse_commit()',
        );

        try {
            $this->executor->execute(
                "INSERT INTO test VALUES (?, ?, '{1}', true, 1) RETURNING domain",
                ['canon', 'jp'],
            );
            $this->fail('The insert was reported as successful');
        } catch (PostgresQueryError $exception) {
            $this->assertStringContainsString('refused at commit', $exception->getMessage());
        } finally {
            $this->executor->query('DROP FUNCTION refuse_commit() CASCADE');
        }

        $this->assertSame(4, $this->executor->query('SELECT COUNT(*) AS count FROM test')->fetchRow()['count']);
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
