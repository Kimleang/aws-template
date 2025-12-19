<?php

namespace App\Services;

use App\Models\Order;
use Aws\Sns\SnsClient;
use Illuminate\Support\Facades\Log;

class OrderService
{
    private SnsClient $snsClient;
    private string $topicArn;


    public function __construct()
    {
        $this->snsClient = new SnsClient([
            'region' => config('services.aws.region'),
            'version' => 'latest',
            'credentials' => [
                'key' => config('services.aws.key'),
                'secret' => config('services.aws.secret'),
            ],
        ]);

        $this->topicArn = config('services.aws.sns_order_topic');
    }

    public function createOrder(array $orderData)
    {
        $order = Order::create($orderData);

        // 2. Publish event to SNS
        $this->publishOrderCreated($order->toArray());

        return $order;
    }

    private function publishOrderCreated(array $order): void
    {
        $message = [
            'event' => 'order.created',
            'data' => $order,
        ];

        try {
            $result = $this->snsClient->publish([
                'TopicArn' => $this->topicArn,
                'Message' => json_encode($message),
                'MessageAttributes' => [
                    'event_type' => [
                        'DataType' => 'String',
                        'StringValue' => 'order.created'
                    ]
                ]
            ]);

            Log::info('Order event published to SNS', [
                'message_id' => $result['MessageId']
            ]);
        } catch (\Exception $e) {
            Log::error('Failed to publish to SNS: ' . $e->getMessage());
        }
    }
}
