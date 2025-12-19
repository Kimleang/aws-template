<?php

namespace App\Console\Commands;

use App\Services\ReportService;
use Illuminate\Console\Command;

class ProcessReportQueue extends Command
{
    protected $signature = 'queue:process-reports';
    protected $description = 'Process messages from report service queue';

    public function handle(ReportService $reportService)
    {
        $this->info('Starting report queue processor...');

        while (true) {
            $reportService->processMessages();
            sleep(1);
        }
    }
}
