<?php

declare(strict_types=1);

namespace Erikwang2013\Messaging\Tests\Unit\Driver\ZeroMq;

use Erikwang2013\Messaging\Driver\ZeroMq\ZmtpConnection;
use Erikwang2013\Messaging\Exception\ProtocolException;
use PHPUnit\Framework\TestCase;

final class ZmtpConnectionTest extends TestCase
{
    public function test_multipart_message_size_limit_is_enforced_before_reading_the_next_frame(): void
    {
        $connection = (new \ReflectionClass(ZmtpConnection::class))->newInstanceWithoutConstructor();
        foreach ([
            'readBuffer' => "\x00\x01",
            'pendingFrames' => ['x'],
            'pendingBytes' => 64 * 1024 * 1024,
        ] as $name => $value) {
            $property = new \ReflectionProperty(ZmtpConnection::class, $name);
            if (PHP_VERSION_ID < 80100) {
                $property->setAccessible(true);
            }
            $property->setValue($connection, $value);
        }

        $this->expectException(ProtocolException::class);
        $this->expectExceptionMessage('exceeds the 67108864-byte limit');

        $connection->receiveMessage();
    }
}
