<?php declare(strict_types=1);

namespace Amp\Postgres\Internal;

use pq;

/**
 * Reads float4 and float8 values, as ext-pq converts "NaN", "Infinity" and "-Infinity" to 0.0.
 *
 * @internal
 */
final class PqFloatConverter implements pq\Converter
{
    private const FLOAT4_OID = 700;
    private const FLOAT8_OID = 701;

    /**
     * @return list<int>
     */
    #[\Override]
    public function convertTypes(): array
    {
        return [self::FLOAT4_OID, self::FLOAT8_OID];
    }

    /**
     * @param string $data
     * @param int $type
     */
    #[\Override]
    public function convertFromString($data, $type): float
    {
        return match ($data) {
            'NaN' => \fdiv(0, 0), // The NAN constant crashes Psalm on PHP 8.5.
            'Infinity' => \INF,
            '-Infinity' => -\INF,
            default => (float) $data,
        };
    }

    /**
     * @param int $type
     */
    #[\Override]
    public function convertToString(mixed $data, $type): string
    {
        return (string) $data;
    }
}
