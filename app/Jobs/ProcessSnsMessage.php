<?php

namespace App\Jobs;

use Illuminate\Bus\Queueable;
use Illuminate\Contracts\Queue\ShouldQueue;
use Illuminate\Foundation\Bus\Dispatchable;
use Illuminate\Queue\InteractsWithQueue;
use Illuminate\Queue\SerializesModels;
use Illuminate\Support\Facades\Log;

class ProcessSnsMessage implements ShouldQueue
{
    use Dispatchable, InteractsWithQueue, Queueable, SerializesModels;

    public int $tries = 3;

    public int $backoff = 30;

    public function __construct(
        protected array $snsMessage
    ) {
    }

    /**
     * Get the tags that should be assigned to the job for Horizon.
     *
     * @return array<string>
     */
    public function tags(): array
    {
        $actualMessage = json_decode($this->snsMessage['Message'] ?? '{}', true);
        $eventType = $actualMessage['event'] ?? 'unknown';

        return [
            'sns',
            "event:{$eventType}",
        ];
    }

    public function handle(): void
    {
        $actualMessage = json_decode($this->snsMessage['Message'], true);

        Log::info('Processing SNS message via Horizon', [
            'message_id' => $this->snsMessage['MessageId'] ?? 'unknown',
            'event' => $actualMessage['event'] ?? 'unknown',
        ]);

        // Route to appropriate handler based on event type
        match ($actualMessage['event'] ?? null) {
            'order.created' => $this->handleOrderCreated($actualMessage['data']),
            default => Log::warning('Unknown event type', ['event' => $actualMessage['event'] ?? 'null']),
        };
    }

    private function handleOrderCreated(array $orderData): void
    {
        Log::info('Generating report for order', ['order_id' => $orderData['id']]);

        echo "📊 Report generated for Order: {$orderData['id']}\n";
        echo "   Customer: {$orderData['customer']}\n";
        echo "   Total: \${$orderData['total']}\n";
    }

    public function failed(\Throwable $exception): void
    {
        Log::error('ProcessSnsMessage job failed', [
            'message_id' => $this->snsMessage['MessageId'] ?? 'unknown',
            'exception' => $exception->getMessage(),
        ]);
    }
}
