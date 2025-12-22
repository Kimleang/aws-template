<?php

namespace App\Console\Commands;

use App\Jobs\ProcessSnsMessage;
use Aws\Sqs\SqsClient;
use Illuminate\Console\Command;
use Illuminate\Support\Facades\Log;

class SqsBridgeWorker extends Command
{
    protected $signature = 'sqs:bridge
                            {--queue= : The SQS queue URL to poll}
                            {--max-messages=10 : Maximum messages to fetch per poll}
                            {--wait-time=20 : Long polling wait time in seconds}
                            {--sleep=1 : Sleep time between polls when queue is empty}';

    protected $description = 'Bridge worker that polls SQS and dispatches jobs to Redis for Horizon processing';

    private SqsClient $sqsClient;

    public function handle(): int
    {
        $queueUrl = $this->option('queue') ?: config('services.aws.sqs_report_queue');
        $maxMessages = (int) $this->option('max-messages');
        $waitTime = (int) $this->option('wait-time');
        $sleepTime = (int) $this->option('sleep');

        $this->sqsClient = new SqsClient([
            'region' => config('services.aws.region'),
            'version' => 'latest',
            'credentials' => [
                'key' => config('services.aws.key'),
                'secret' => config('services.aws.secret'),
            ],
        ]);

        $this->info('Starting SQS Bridge Worker...');
        $this->info("Queue: {$queueUrl}");
        $this->info('Press Ctrl+C to stop.');
        $this->newLine();

        while (true) {
            try {
                $messagesProcessed = $this->pollAndDispatch($queueUrl, $maxMessages, $waitTime);

                if ($messagesProcessed === 0) {
                    sleep($sleepTime);
                }
            } catch (\Exception $e) {
                $this->error("Error polling SQS: {$e->getMessage()}");
                Log::error('SQS Bridge Worker error', ['exception' => $e->getMessage()]);
                sleep($sleepTime * 5);
            }
        }

        return Command::SUCCESS;
    }

    private function pollAndDispatch(string $queueUrl, int $maxMessages, int $waitTime): int
    {
        $result = $this->sqsClient->receiveMessage([
            'QueueUrl' => $queueUrl,
            'MaxNumberOfMessages' => $maxMessages,
            'WaitTimeSeconds' => $waitTime,
            'AttributeNames' => ['ApproximateReceiveCount'],
        ]);

        if (empty($result['Messages'])) {
            return 0;
        }

        $count = 0;
        foreach ($result['Messages'] as $message) {
            if ($this->processMessage($message, $queueUrl)) {
                $count++;
            }
        }

        $this->line("<info>Dispatched {$count} job(s) to Redis</info>");

        return $count;
    }

    private function processMessage(array $message, string $queueUrl): bool
    {
        try {
            $body = json_decode($message['Body'], true);

            // Check if this is an SNS notification
            if (isset($body['Type']) && $body['Type'] === 'Notification') {
                // Dispatch to Redis queue for Horizon to process
                ProcessSnsMessage::dispatch($body)
                    ->onConnection('redis')
                    ->onQueue('default');

                $this->line("  → Dispatched SNS message: {$body['MessageId']}");
            } else {
                // Not an SNS message, log and skip
                Log::warning('Received non-SNS message from SQS', ['body' => $body]);
                $this->warn('  → Skipped non-SNS message');
            }

            // Delete message from SQS after successful dispatch
            $this->deleteMessage($queueUrl, $message['ReceiptHandle']);

            return true;
        } catch (\Exception $e) {
            $this->error("  → Failed to process message: {$e->getMessage()}");
            Log::error('Failed to process SQS message', [
                'message_id' => $message['MessageId'] ?? 'unknown',
                'exception' => $e->getMessage(),
            ]);

            return false;
        }
    }

    private function deleteMessage(string $queueUrl, string $receiptHandle): void
    {
        $this->sqsClient->deleteMessage([
            'QueueUrl' => $queueUrl,
            'ReceiptHandle' => $receiptHandle,
        ]);
    }
}
