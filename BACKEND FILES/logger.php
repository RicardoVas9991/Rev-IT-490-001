<?php
require_once __DIR__ . '/vendor/autoload.php';

if (!defined('RABBIT_HOST')) {
    require_once('config.php');
}

use PhpAmqpLib\Connection\AMQPStreamConnection;
use PhpAmqpLib\Message\AMQPMessage;

if (!function_exists('sendLog')) {
    function sendLog($source, $message, $level = 'INFO') {
        try {
            // Create a connection just for logging
            $connection = new AMQPStreamConnection(RABBIT_HOST, RABBIT_PORT, RABBIT_USER, RABBIT_PASS, RABBIT_VHOST);
            $channel = $connection->channel();
            $channel->queue_declare('logQueue', false, true, false, false);

            $payload = json_encode([
                'source' => $source,
                'message' => $message,
                'level' => $level
            ]);

            $msg = new AMQPMessage($payload);
            $channel->basic_publish($msg, '', 'logQueue');

            $channel->close();
            $connection->close();
        } catch (Exception $e) {
        }
    }
}
?>
