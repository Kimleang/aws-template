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

    protected $snsMessage;

    public function __construct($snsMessage)
    {
        $this->snsMessage = $snsMessage;
    }

    public function handle()
    {
        // Unwrap SNS message
        $actualMessage = json_decode($this->snsMessage['Message'], true);

        Log::info('Received SNS message', ['message' => $actualMessage]);

        // Route to appropriate handler based on event type
        if ($actualMessage['event'] === 'order.created') {
            $this->handleOrderCreated($actualMessage['data']);
        }
    }

    private function handleOrderCreated($orderData)
    {
        Log::info('Generating report for order', ['order_id' => $orderData['id']]);

        echo "📊 Report generated for Order: {$orderData['id']}\n";
        echo "   Customer: {$orderData['customer']}\n";
        echo "   Total: \${$orderData['total']}\n";
    }
}
