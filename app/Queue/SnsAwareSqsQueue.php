<?php

namespace App\Queue;

use App\Jobs\ProcessSnsMessage;
use Illuminate\Queue\SqsQueue;

class SnsAwareSqsQueue extends SqsQueue
{
    public function pop($queue = null)
    {
        $response = $this->sqs->receiveMessage([
            'QueueUrl' => $this->getQueue($queue),
            'AttributeNames' => ['ApproximateReceiveCount'],
            'MaxNumberOfMessages' => 1,
            'WaitTimeSeconds' => 20,
        ]);

        if (!is_null($response['Messages']) && count($response['Messages']) > 0) {
            return $this->createSnsAwareJob($response['Messages'][0], $queue);
        }

        return null;
    }

    protected function createSnsAwareJob($message, $queue)
    {
        $body = json_decode($message['Body'], true);

        // Check if this is an SNS message
        if (isset($body['Type']) && $body['Type'] === 'Notification') {
            // Wrap SNS message in our custom job
            $payload = [
                'uuid' => $message['MessageId'],
                'displayName' => ProcessSnsMessage::class,
                'job' => 'Illuminate\\Queue\\CallQueuedHandler@call',
                'maxTries' => null,
                'timeout' => null,
                'data' => [
                    'commandName' => ProcessSnsMessage::class,
                    'command' => serialize(new ProcessSnsMessage($body)),
                ],
            ];

            $message['Body'] = json_encode($payload);
        }

        return new \Illuminate\Queue\Jobs\SqsJob(
            $this->container,
            $this->sqs,
            $message,
            $this->connectionName,
            $queue ?: $this->default
        );
    }

}
