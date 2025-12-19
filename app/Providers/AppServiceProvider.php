<?php

namespace App\Providers;

use App\Queue\Connectors\SnsAwareSqsConnector;
use Illuminate\Support\ServiceProvider;

class AppServiceProvider extends ServiceProvider
{
    /**
     * Register any application services.
     */
    public function register(): void
    {
        //
    }

    /**
     * Bootstrap any application services.
     */
    public function boot(): void
    {
        $this->app['queue']->addConnector('sns-sqs', function () {
            return new SnsAwareSqsConnector;
        });
    }
}
