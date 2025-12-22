<?php

namespace App\Console\Commands;

use Illuminate\Console\Command;
use Illuminate\Support\Facades\Redis;
use Illuminate\Support\Facades\Queue;

class HorizonMetricsDiagnostic extends Command
{
    protected $signature = 'horizon:check-metrics';
    protected $description = 'Comprehensive diagnostic for Horizon metrics issues';

    public function handle()
    {
        $this->info('=== HORIZON METRICS DIAGNOSTIC FOR aws-template ===');
        $this->newLine();

        // 1. Check Environment
        $this->checkEnvironment();

        // 2. Check Redis Connection
        $this->checkRedis();

        // 3. Check Horizon Configuration
        $this->checkHorizonConfig();

        // 4. Check Queue Configuration
        $this->checkQueueConfig();

        // 5. Check Horizon Process
        $this->checkHorizonProcess();

        // 6. Check Redis Keys
        $this->checkRedisKeys();

        // 7. Check Queue Connection
        $this->checkQueueConnection();

        // 8. Test Job Dispatch
        $this->offerTestJob();

        $this->newLine();
        $this->info('=== DIAGNOSTIC COMPLETE ===');

        return 0;
    }

    private function checkEnvironment()
    {
        $this->info('1️⃣  ENVIRONMENT CHECK');
        $this->line('   App Name: ' . config('app.name'));
        $this->line('   Environment: ' . app()->environment());
        $this->line('   Debug Mode: ' . (config('app.debug') ? 'ON' : 'OFF'));
        $this->line('   Laravel Version: ' . app()->version());

        $horizonInstalled = class_exists('Laravel\Horizon\Horizon');
        if ($horizonInstalled) {
            $this->info('   ✅ Horizon Package: Installed');
        } else {
            $this->error('   ❌ Horizon Package: NOT INSTALLED');
            $this->warn('   Run: composer require laravel/horizon');
        }

        $this->newLine();
    }

    private function checkRedis()
    {
        $this->info('2️⃣  REDIS CONNECTION CHECK');

        try {
            $redis = Redis::connection();
            $pong = $redis->ping();

            if ($pong) {
                $this->info('   ✅ Redis: Connected');

                // Check Redis info
                $info = $redis->info();
                $this->line('   Redis Version: ' . ($info['redis_version'] ?? 'unknown'));
                $this->line('   Connected Clients: ' . ($info['connected_clients'] ?? 'unknown'));

                // Check if Redis is using the correct database
                $database = config('database.redis.default.database', 0);
                $this->line('   Database: ' . $database);
            } else {
                $this->error('   ❌ Redis ping failed');
            }
        } catch (\Exception $e) {
            $this->error('   ❌ Redis Connection Failed');
            $this->error('   Error: ' . $e->getMessage());
            $this->warn('   Check your .env: REDIS_HOST, REDIS_PASSWORD, REDIS_PORT');
        }

        $this->newLine();
    }

    private function checkHorizonConfig()
    {
        $this->info('3️⃣  HORIZON CONFIGURATION CHECK');

        $prefix = config('horizon.prefix');
        $this->line('   Horizon Prefix: ' . $prefix);

        $use = config('horizon.use');
        $this->line('   Redis Connection: ' . $use);

        $env = app()->environment();
        $environments = config('horizon.environments', []);

        if (isset($environments[$env])) {
            $this->info('   ✅ Environment Config: Found for "' . $env . '"');

            foreach ($environments[$env] as $supervisor => $config) {
                $this->line('   Supervisor: ' . $supervisor);
                $this->line('     - Connection: ' . ($config['connection'] ?? 'NOT SET ❌'));
                $this->line('     - Queue(s): ' . implode(', ', $config['queue'] ?? []));
                $this->line('     - Processes: ' . ($config['processes'] ?? $config['maxProcesses'] ?? 'auto'));
                $this->line('     - Tries: ' . ($config['tries'] ?? 'default'));
            }
        } else {
            $this->error('   ❌ No Horizon config for environment: "' . $env . '"');
            $this->warn('   Available environments: ' . implode(', ', array_keys($environments)));
            $this->warn('   Check config/horizon.php and add a "' . $env . '" section');
        }

        $this->newLine();
    }

    private function checkQueueConfig()
    {
        $this->info('4️⃣  QUEUE CONFIGURATION CHECK');

        $defaultConnection = config('queue.default');
        $this->line('   Default Connection: ' . $defaultConnection);

        $sqsConfig = config('queue.connections.sqs');

        if ($sqsConfig) {
            $this->info('   ✅ SQS Connection: Configured');
            $this->line('   Driver: ' . ($sqsConfig['driver'] ?? 'not set'));
            $this->line('   Queue: ' . ($sqsConfig['queue'] ?? 'not set'));
            $this->line('   Region: ' . ($sqsConfig['region'] ?? 'not set'));
            $this->line('   Prefix: ' . ($sqsConfig['prefix'] ?? 'not set'));

            // Check custom driver
            if (($sqsConfig['driver'] ?? null) === 'sns-sqs') {
                $this->info('   ✅ Custom SNS-SQS Driver: Configured');

                // Check if connector exists
                $connectorExists = class_exists('App\Queue\Connectors\SnsAwareSqsConnector');
                if ($connectorExists) {
                    $this->info('   ✅ SnsAwareSqsConnector: Found');
                } else {
                    $this->error('   ❌ SnsAwareSqsConnector: NOT FOUND');
                }

                // Check if queue class exists
                $queueExists = class_exists('App\Queue\SnsAwareSqsQueue');
                if ($queueExists) {
                    $this->info('   ✅ SnsAwareSqsQueue: Found');
                } else {
                    $this->error('   ❌ SnsAwareSqsQueue: NOT FOUND');
                }
            }

            // Check AWS credentials
            $hasKey = !empty($sqsConfig['key']);
            $hasSecret = !empty($sqsConfig['secret']);

            if ($hasKey && $hasSecret) {
                $this->info('   ✅ AWS Credentials: Configured');
            } else {
                $this->error('   ❌ AWS Credentials: Missing');
                $this->warn('   Check .env: AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY');
            }
        } else {
            $this->error('   ❌ SQS Connection: NOT CONFIGURED');
        }

        $this->newLine();
    }

    private function checkHorizonProcess()
    {
        $this->info('5️⃣  HORIZON PROCESS CHECK');

        try {
            $prefix = config('horizon.prefix');
            $masters = Redis::smembers($prefix . 'masters');

            if (count($masters) > 0) {
                $this->info('   ✅ Horizon Masters Running: ' . count($masters));
                foreach ($masters as $master) {
                    $this->line('     - ' . $master);
                }
            } else {
                $this->error('   ❌ No Horizon Masters Found');
                $this->warn('   Horizon is NOT running!');
                $this->warn('   Start with: php artisan horizon');
            }

            // Check supervisors
            $supervisors = Redis::smembers($prefix . 'supervisors');
            if (count($supervisors) > 0) {
                $this->info('   ✅ Supervisors Running: ' . count($supervisors));
            } else {
                $this->warn('   ⚠️  No Supervisors Found');
            }

        } catch (\Exception $e) {
            $this->error('   ❌ Failed to check Horizon process');
            $this->error('   Error: ' . $e->getMessage());
        }

        $this->newLine();
    }

    private function checkRedisKeys()
    {
        $this->info('6️⃣  HORIZON REDIS KEYS CHECK');

        try {
            $prefix = config('horizon.prefix');
            $keys = Redis::keys($prefix . '*');

            $this->line('   Total Horizon Keys: ' . count($keys));

            if (count($keys) > 0) {
                // Group keys by type
                $keyTypes = [
                    'recent_jobs' => 0,
                    'failed_jobs' => 0,
                    'metrics' => 0,
                    'masters' => 0,
                    'supervisors' => 0,
                    'processes' => 0,
                    'other' => 0,
                ];

                foreach ($keys as $key) {
                    $keyName = str_replace($prefix, '', $key);

                    if (str_contains($keyName, 'recent')) {
                        $keyTypes['recent_jobs']++;
                    } elseif (str_contains($keyName, 'failed')) {
                        $keyTypes['failed_jobs']++;
                    } elseif (str_contains($keyName, 'metrics')) {
                        $keyTypes['metrics']++;
                    } elseif (str_contains($keyName, 'masters')) {
                        $keyTypes['masters']++;
                    } elseif (str_contains($keyName, 'supervisors')) {
                        $keyTypes['supervisors']++;
                    } elseif (str_contains($keyName, 'processes')) {
                        $keyTypes['processes']++;
                    } else {
                        $keyTypes['other']++;
                    }
                }

                $this->line('   Key Types:');
                foreach ($keyTypes as $type => $count) {
                    if ($count > 0) {
                        $this->line('     - ' . $type . ': ' . $count);
                    }
                }

                // Check recent jobs
                $recentKey = $prefix . 'recent_jobs';
                $recentCount = Redis::llen($recentKey);
                $this->line('   Recent Jobs Count: ' . $recentCount);

                if ($recentCount > 0) {
                    $this->info('   ✅ Recent jobs found in Redis');

                    // Show sample
                    $sample = Redis::lrange($recentKey, 0, 2);
                    $this->line('   Sample Recent Jobs:');
                    foreach ($sample as $job) {
                        $decoded = json_decode($job, true);
                        $this->line('     - ' . ($decoded['name'] ?? 'unknown') . ' at ' . ($decoded['completed_at'] ?? 'pending'));
                    }
                } else {
                    $this->warn('   ⚠️  No recent jobs in Redis');
                    $this->warn('   This means jobs are not being tracked!');
                }

                // Show sample keys
                $this->line('   Sample Keys (first 5):');
                foreach (array_slice($keys, 0, 5) as $key) {
                    $this->line('     - ' . $key);
                }

            } else {
                $this->error('   ❌ No Horizon keys found in Redis');
                $this->warn('   This indicates Horizon is not writing to Redis');
                $this->warn('   Possible causes:');
                $this->warn('     1. Horizon is not running');
                $this->warn('     2. Wrong Redis connection configured');
                $this->warn('     3. Redis permissions issue');
            }

        } catch (\Exception $e) {
            $this->error('   ❌ Failed to check Redis keys');
            $this->error('   Error: ' . $e->getMessage());
        }

        $this->newLine();
    }

    private function checkQueueConnection()
    {
        $this->info('7️⃣  QUEUE CONNECTION TEST');

        try {
            $queue = Queue::connection('sqs');
            $size = $queue->size('report-service-queue');

            $this->info('   ✅ Queue Connection: Working');
            $this->line('   Queue Size: ' . $size . ' messages');

            if ($size > 0) {
                $this->warn('   ⚠️  Queue has pending messages');
                $this->warn('   Make sure workers are processing them');
            }

        } catch (\Exception $e) {
            $this->error('   ❌ Queue Connection Failed');
            $this->error('   Error: ' . $e->getMessage());
            $this->warn('   Check AWS credentials and queue configuration');
        }

        $this->newLine();
    }

    private function offerTestJob()
    {
        $this->info('8️⃣  TEST JOB DISPATCH');

        if ($this->confirm('Do you want to dispatch a test job to verify tracking?', false)) {
            try {
                // Dispatch test job
                \App\Jobs\ProcessSnsMessage::dispatch([
                    'Type' => 'Notification',
                    'MessageId' => 'test-' . uniqid(),
                    'Message' => json_encode([
                        'event' => 'order.created',
                        'data' => [
                            'id' => 'test-order-' . uniqid(),
                            'customer' => 'Test Customer',
                            'total' => 99.99,
                        ],
                    ]),
                ])->onQueue('report-service-queue')->onConnection('sqs');

                $this->info('   ✅ Test job dispatched!');
                $this->line('   Check Horizon dashboard: /horizon');
                $this->line('   Or check logs: tail -f storage/logs/laravel.log');

            } catch (\Exception $e) {
                $this->error('   ❌ Failed to dispatch test job');
                $this->error('   Error: ' . $e->getMessage());
            }
        }

        $this->newLine();
    }
}
