<?php

namespace App\Queue\Connectors;

use App\Queue\SnsAwareSqsQueue;
use Aws\Sqs\SqsClient;
use Illuminate\Queue\Connectors\SqsConnector;

class SnsAwareSqsConnector extends SqsConnector
{
    public function connect(array $config)
    {
        $config = $this->getDefaultConfiguration($config);

        if (!empty($config['key']) && !empty($config['secret'])) {
            $config['credentials'] = [
                'key' => $config['key'],
                'secret' => $config['secret'],
            ];
        }

        return new SnsAwareSqsQueue(
            new SqsClient($config),
            $config['queue'],
            $config['prefix'] ?? '',
            $config['suffix'] ?? '',
            $config['after_commit'] ?? null
        );
    }
}
