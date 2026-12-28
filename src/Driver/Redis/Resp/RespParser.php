<?php

declare(strict_types=1);

namespace Erikwang2013\Messaging\Driver\Redis\Resp;

use Erikwang2013\Messaging\Exception\ProtocolException;

/**
 * Parses RESP2 replies from a line reader and a fixed-length byte reader.
 */
final class RespParser
{
    private const MAX_BULK_BYTES = 64 * 1024 * 1024;
    private const MAX_ARRAY_ITEMS = 100_000;
    private const MAX_VALUES = 100_000;
    private const MAX_DEPTH = 128;

    /**
     * @param \Closure(): string $readLine
     * @param \Closure(int): string $readBytes
     */
    public function __construct(
        private \Closure $readLine,
        private \Closure $readBytes,
    ) {
    }

    public function parse(): mixed
    {
        $values = 0;

        return $this->parseValue(0, $values);
    }

    private function parseValue(int $depth, int &$values): mixed
    {
        if (++$values > self::MAX_VALUES) {
            throw new ProtocolException(sprintf('RESP reply exceeds the %d-value limit.', self::MAX_VALUES));
        }

        $line = $this->line();
        if ($line === '') {
            throw new ProtocolException('Empty RESP reply.');
        }

        $type = $line[0];
        $payload = substr($line, 1);

        return match ($type) {
            '+' => $payload,
            '-' => throw new ProtocolException($payload),
            ':' => $this->integer($payload),
            '$' => $this->bulkString($payload),
            '*' => $this->array($payload, $depth, $values),
            default => throw new ProtocolException(sprintf('Unexpected RESP type byte [%s].', $type)),
        };
    }

    private function line(): string
    {
        $line = ($this->readLine)();
        if (!str_ends_with($line, "\r\n")) {
            throw new ProtocolException('Malformed RESP line: missing CRLF terminator.');
        }

        return substr($line, 0, -2);
    }

    private function integer(string $payload): int
    {
        if (preg_match('/^-?\d+$/', $payload) !== 1) {
            throw new ProtocolException(sprintf('Malformed RESP integer [%s].', $payload));
        }

        return (int) $payload;
    }

    private function bulkString(string $payload): ?string
    {
        $length = $this->integer($payload);
        if ($length === -1) {
            return null;
        }

        if ($length < 0) {
            throw new ProtocolException(sprintf('Malformed RESP bulk length [%d].', $length));
        }

        if ($length > self::MAX_BULK_BYTES) {
            throw new ProtocolException(sprintf(
                'RESP bulk string of %d bytes exceeds the %d-byte limit.',
                $length,
                self::MAX_BULK_BYTES,
            ));
        }

        $value = ($this->readBytes)($length);
        if (strlen($value) !== $length || ($this->readBytes)(2) !== "\r\n") {
            throw new ProtocolException('Malformed RESP bulk string.');
        }

        return $value;
    }

    /**
     * @return list<mixed>|null
     */
    private function array(string $payload, int $depth, int &$values): ?array
    {
        $count = $this->integer($payload);
        if ($count === -1) {
            return null;
        }

        if ($count < 0) {
            throw new ProtocolException(sprintf('Malformed RESP array length [%d].', $count));
        }

        if ($count > self::MAX_ARRAY_ITEMS) {
            throw new ProtocolException(sprintf(
                'RESP array of %d items exceeds the %d-item limit.',
                $count,
                self::MAX_ARRAY_ITEMS,
            ));
        }

        if ($depth >= self::MAX_DEPTH) {
            throw new ProtocolException(sprintf('RESP nesting exceeds the %d-level limit.', self::MAX_DEPTH));
        }

        $items = [];
        for ($i = 0; $i < $count; $i++) {
            $items[] = $this->parseValue($depth + 1, $values);
        }

        return $items;
    }
}
