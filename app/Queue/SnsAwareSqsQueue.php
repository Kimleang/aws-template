<?php

namespace App\Queue;

use App\Jobs\ProcessSnsMessage;
use Illuminate\Queue\SqsQueue;

class SnsAwareSqsQueue extends SqsQueue
{
    /**
     * Get the number of jobs ready to be processed (for Horizon auto-scaling).
     */
    public function readyNow($queue = null): int
    {
        return $this->size($queue);
    }

    public function pop($queue = null)
    {
        $response = $this->sqs->receiveMessage([
            'QueueUrl' => $this->getQueue($queue),
            'AttributeNames' => ['ApproximateReceiveCount'],
            'MaxNumberOfMessages' => 1,
            'WaitTimeSeconds' => 20,
        ]);

        if (! is_null($response['Messages']) && count($response['Messages']) > 0) {
            return $this->createSnsAwareJob($response['Messages'][0], $queue);
        }

        return null;
    }

    protected function createSnsAwareJob($message, $queue)
    {
        $body = json_decode($message['Body'], true);

        // Check if this is an SNS message
        if (isset($body['Type']) && $body['Type'] === 'Notification') {
            try {
                \Log::info('Creating SNS-aware job', [
                    'message_id' => $message['MessageId'],
                    'sns_type' => $body['Type'],
                ]);

                // Create the job instance
                $jobInstance = new ProcessSnsMessage($body);

                // Wrap SNS message in Laravel job format
                $payload = [
                    'uuid' => \Illuminate\Support\Str::uuid()->toString(),
                    'displayName' => ProcessSnsMessage::class,
                    'job' => 'Illuminate\\Queue\\CallQueuedHandler@call',
                    'maxTries' => 3,
                    'maxExceptions' => null,
                    'failOnTimeout' => false,
                    'backoff' => 30,
                    'timeout' => 60,
                    'retryUntil' => null,
                    'data' => [
                        'commandName' => ProcessSnsMessage::class,
                        'command' => serialize($jobInstance),
                    ],
                ];

                $message['Body'] = json_encode($payload);

                \Log::info('SNS job wrapped successfully', [
                    'payload_uuid' => $payload['uuid'],
                    'display_name' => $payload['displayName'],
                ]);

            } catch (\Exception $e) {
                \Log::error('Failed to create SNS-aware job', [
                    'error' => $e->getMessage(),
                    'trace' => $e->getTraceAsString(),
                ]);
                throw $e;
            }
        }

        return new \Illuminate\Queue\Jobs\SqsJob(
            $this->container,
            $this->sqs,
            $message,
            $this->connectionName,
            $queue ?: $this->default
        );
    }
    public function size($queue = null)
    {
        $response = $this->sqs->getQueueAttributes([
            'QueueUrl' => $this->getQueue($queue),
            'AttributeNames' => ['ApproximateNumberOfMessages'],
        ]);

        $attributes = $response->get('Attributes');

        return (int) ($attributes['ApproximateNumberOfMessages'] ?? 0);
    }
}
