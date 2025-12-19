<?php

namespace App\Services;

use Aws\Sqs\SqsClient;
use Illuminate\Support\Facades\Log;

class ReportService
{
    private SqsClient $sqsClient;
    private string $queueUrl;

    public function __construct()
    {
        $this->sqsClient = new SqsClient([
            'region' => config('services.aws.region'),
            'version' => 'latest',
            'credentials' => [
                'key' => config('services.aws.key'),
                'secret' => config('services.aws.secret'),
            ],
        ]);

        $this->queueUrl = config('services.aws.sqs_report_queue');
    }

    public function processMessages(): void
    {
        $result = $this->sqsClient->receiveMessage([
            'QueueUrl' => $this->queueUrl,
            'MaxNumberOfMessages' => 10,
            'WaitTimeSeconds' => 20, // Long polling
        ]);

        ray($result);

        if (empty($result['Messages'])) {
            Log::info('No messages in queue');
            return;
        }

        foreach ($result['Messages'] as $message) {
            $this->handleMessage($message);
            $this->deleteMessage($message['ReceiptHandle']);
        }
    }

    private function handleMessage(array $message): void
    {
        // SNS wraps the message, so we need to unwrap it
        $body = json_decode($message['Body'], true);
        $actualMessage = json_decode($body['Message'], true);

        Log::info('Processing message', ['message' => $actualMessage]);

        if ($actualMessage['event'] === 'order.created') {
            $this->generateOrderReport($actualMessage['data']);
        }
    }

    private function generateOrderReport(array $orderData): void
    {
        ray('order data', $orderData);
        // Your report generation logic
        Log::info('Generating report for order', ['order_id' => $orderData['id']]);

        // Example: Save to reports table, generate PDF, etc.
        echo "📊 Report generated for Order: {$orderData['id']}\n";
        echo "   Customer: {$orderData['customer']}\n";
        echo "   Total: \${$orderData['total']}\n";
    }

    private function deleteMessage(string $receiptHandle): void
    {
        $this->sqsClient->deleteMessage([
            'QueueUrl' => $this->queueUrl,
            'ReceiptHandle' => $receiptHandle,
        ]);
    }
}
