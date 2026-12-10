<?php

declare(strict_types=1);

$tests = [
    __DIR__ . '/../tests/Unit/JobDescriptorContractTest.php',
    __DIR__ . '/../tests/Unit/QueueRuntimeFailsClosedTest.php',
    __DIR__ . '/../tests/Integration/DurableQueueLifecycleTest.php',
    __DIR__ . '/../tests/Unit/QueueWorkCommandTest.php',
    __DIR__ . '/../tests/Unit/QueueMetricsTest.php',
    __DIR__ . '/../tests/Integration/QueueDeferralTest.php',
    __DIR__ . '/../tests/Integration/QueueJobMarkTest.php',
];

foreach ($tests as $test) {
    require $test;
}

echo "Larena Queue contract tests passed.\n";
