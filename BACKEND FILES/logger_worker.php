#!/usr/bin/php
<?php
require_once __DIR__ . '/vendor/autoload.php';
use PhpAmqpLib\Connection\AMQPStreamConnection;

$host = '100.114.135.58'; 
$port = 5672;
$user = 'test';
$pass = 'test';
$vhost = 'testHost';
$queue = 'logQueue';

$connection = new AMQPStreamConnection($host, $port, $user, $pass, $vhost);
$channel = $connection->channel();
$channel->queue_declare($queue, false, true, false, false);

echo "Logger Service Active. Waiting for logs...\n";

$callback = function ($msg) {
    $logData = json_decode($msg->body, true);
    $source = $logData['source'] ?? 'System';
    $message = $logData['message'] ?? 'Unknown error';
    $level = $logData['level'] ?? 'INFO';
    
    $logEntry = "[" . date('Y-m-d H:i:s') . "] [$source] [$level] $message" . PHP_EOL;
    
    file_put_contents('/var/log/project_central.log', $logEntry, FILE_APPEND);
    
    echo "Logged: $message\n";
    $msg->ack();
};

$channel->basic_consume($queue, '', false, false, false, false, $callback);

while ($channel->is_consuming()) {
    $channel->wait();
}
?>

