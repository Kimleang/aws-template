<?php

use Illuminate\Http\Request;
use Illuminate\Support\Facades\Route;

use App\Services\OrderService;

Route::post('/orders', function (Request $request, OrderService $orderService) {
    $order = $orderService->createOrder([
        'customer' => $request->input('customer'),
        'total' => $request->input('total'),
    ]);

    return response()->json(['order' => $order]);
});
